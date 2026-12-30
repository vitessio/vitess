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

package throttle

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/patrickmn/go-cache"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/protoutil"
	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/vt/dbconfigs"
	"vitess.io/vitess/go/vt/srvtopo"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/grpctmclient"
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

var (
	selfMetrics = base.ThrottleMetrics{
		base.LagMetricName: &base.ThrottleMetric{
			Scope: base.SelfScope,
			Alias: "",
			Value: 0.3,
			Err:   nil,
		},
		base.ThreadsRunningMetricName: &base.ThrottleMetric{
			Scope: base.SelfScope,
			Alias: "",
			Value: 26,
			Err:   nil,
		},
		base.CustomMetricName: &base.ThrottleMetric{
			Scope: base.SelfScope,
			Alias: "",
			Value: 17,
			Err:   nil,
		},
		base.LoadAvgMetricName: &base.ThrottleMetric{
			Scope: base.SelfScope,
			Alias: "",
			Value: 2.718,
			Err:   nil,
		},
		base.HistoryListLengthMetricName: &base.ThrottleMetric{
			Scope: base.SelfScope,
			Alias: "",
			Value: 5,
			Err:   nil,
		},
		base.MysqldLoadAvgMetricName: &base.ThrottleMetric{
			Scope: base.SelfScope,
			Alias: "",
			Value: 0.3311,
			Err:   nil,
		},
		base.MysqldDatadirUsedRatioMetricName: &base.ThrottleMetric{
			Scope: base.SelfScope,
			Alias: "",
			Value: 0.85,
			Err:   nil,
		},
	}
	replicaMetrics = map[string]*MetricResult{
		base.LagMetricName.String(): {
			ResponseCode: tabletmanagerdatapb.CheckThrottlerResponseCode_OK,
			Value:        0.9,
		},
		base.ThreadsRunningMetricName.String(): {
			ResponseCode: tabletmanagerdatapb.CheckThrottlerResponseCode_OK,
			Value:        13,
		},
		base.CustomMetricName.String(): {
			ResponseCode: tabletmanagerdatapb.CheckThrottlerResponseCode_OK,
			Value:        14,
		},
		base.LoadAvgMetricName.String(): {
			ResponseCode: tabletmanagerdatapb.CheckThrottlerResponseCode_OK,
			Value:        5.1,
		},
		base.HistoryListLengthMetricName.String(): {
			ResponseCode: tabletmanagerdatapb.CheckThrottlerResponseCode_OK,
			Value:        6,
		},
		base.MysqldLoadAvgMetricName.String(): {
			ResponseCode: tabletmanagerdatapb.CheckThrottlerResponseCode_OK,
			Value:        0.2211,
		},
		base.MysqldDatadirUsedRatioMetricName.String(): {
			ResponseCode: tabletmanagerdatapb.CheckThrottlerResponseCode_OK,
			Value:        0.87,
		},
	}
	nonPrimaryTabletType atomic.Int32
)

const (
	waitForProbesTimeout = 30 * time.Second
	testAppName          = throttlerapp.TestingName
)

type fakeTMClient struct {
	tmclient.TabletManagerClient
	appNames []string

	mu sync.Mutex
}

func (c *fakeTMClient) Close() {
}

func (c *fakeTMClient) CheckThrottler(ctx context.Context, tablet *topodatapb.Tablet, request *tabletmanagerdatapb.CheckThrottlerRequest) (*tabletmanagerdatapb.CheckThrottlerResponse, error) {
	resp := &tabletmanagerdatapb.CheckThrottlerResponse{
		ResponseCode:    tabletmanagerdatapb.CheckThrottlerResponseCode_OK,
		Value:           0.339,
		Threshold:       1,
		RecentlyChecked: false,
	}
	{
		resp.Metrics = make(map[string]*tabletmanagerdatapb.CheckThrottlerResponse_Metric)
		for name, metric := range replicaMetrics {
			resp.Metrics[name] = &tabletmanagerdatapb.CheckThrottlerResponse_Metric{
				Name:         name,
				ResponseCode: metric.ResponseCode,
				Value:        metric.Value,
				Threshold:    metric.Threshold,
				Message:      metric.Message,
			}
		}
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	c.appNames = append(c.appNames, request.AppName)
	return resp, nil
}

func (c *fakeTMClient) AppNames() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.appNames
}

type FakeTopoServer struct{}

func (ts *FakeTopoServer) GetTablet(ctx context.Context, alias *topodatapb.TabletAlias) (*topo.TabletInfo, error) {
	tabletType := topodatapb.TabletType_PRIMARY
	if alias.Uid != 100 {
		val := topodatapb.TabletType(nonPrimaryTabletType.Load())
		if val == topodatapb.TabletType_UNKNOWN {
			val = topodatapb.TabletType_REPLICA
		}
		tabletType = val
	}
	tablet := &topo.TabletInfo{
		Tablet: &topodatapb.Tablet{
			Alias:         alias,
			Hostname:      "127.0.0.1",
			MysqlHostname: "127.0.0.1",
			MysqlPort:     3306,
			PortMap:       map[string]int32{"vt": 5000},
			Type:          tabletType,
		},
	}
	return tablet, nil
}

func (ts *FakeTopoServer) GetShard(ctx context.Context, keyspace, shard string) (*topo.ShardInfo, error) {
	return topo.NewShardInfo(keyspace, shard, &topodatapb.Shard{
		PrimaryAlias: &topodatapb.TabletAlias{Cell: "fakezone0", Uid: 100},
	}, nil), nil
}

func (ts *FakeTopoServer) GetTabletsByShard(ctx context.Context, keyspace, shard string) ([]*topo.TabletInfo, error) {
	aliases := []*topodatapb.TabletAlias{
		{Cell: "fakezone0", Uid: 100},
		{Cell: "fakezone1", Uid: 101},
		{Cell: "fakezone2", Uid: 102},
	}
	tablets := make([]*topo.TabletInfo, 0, len(aliases))
	for _, alias := range aliases {
		tablet, err := ts.GetTablet(ctx, alias)
		if err != nil {
			return nil, err
		}
		tablets = append(tablets, tablet)
	}
	return tablets, nil
}

func (ts *FakeTopoServer) GetSrvKeyspace(ctx context.Context, cell, keyspace string) (*topodatapb.SrvKeyspace, error) {
	ks := &topodatapb.SrvKeyspace{}
	return ks, nil
}

type FakeHeartbeatWriter struct {
	requests atomic.Int64
}

func (w *FakeHeartbeatWriter) RequestHeartbeats() {
	w.requests.Add(1)
}

func (w *FakeHeartbeatWriter) Requests() int64 {
	return w.requests.Load()
}

func init() {
	for metricName, metric := range selfMetrics {
		metric.Name = metricName
	}
}

func waitForMetricsToBeCollected(t *testing.T, ctx context.Context, throttler *Throttler) {
	ticker := time.NewTicker(100 * time.Millisecond)
	for {
		foundAll := true
		aggr := throttler.aggregatedMetricsSnapshot()
		for _, metric := range base.KnownMetricNames {
			if _, ok := aggr[metric.AggregatedName(base.SelfScope)]; !ok {
				foundAll = false
				break
			}
			if _, ok := aggr[metric.AggregatedName(base.ShardScope)]; !ok {
				foundAll = false
				break
			}
		}
		if foundAll {
			return
		}
		select {
		case <-ctx.Done():
			assert.Fail(t, "timed out waiting for metrics to be collected")
			return
		case <-ticker.C:
		}
	}
}

func sleepTillThresholdApplies() {
	time.Sleep(time.Second)
}

func TestGetAggregatedMetricName(t *testing.T) {
	assert.Equal(t, "self", base.DefaultMetricName.AggregatedName(base.SelfScope))
	assert.Equal(t, "self/lag", base.LagMetricName.AggregatedName(base.SelfScope))
	assert.Equal(t, "shard/loadavg", base.LoadAvgMetricName.AggregatedName(base.ShardScope))
}

func newTestThrottler() *Throttler {
	metricsQuery := "select 1"

	env := tabletenv.NewEnv(vtenv.NewTestEnv(), nil, "TabletServerTest")
	throttler := &Throttler{
		clusterProbesChan: make(chan *base.ClusterProbes),
		heartbeatWriter:   &FakeHeartbeatWriter{},
		ts:                &FakeTopoServer{},
		inventory:         base.NewInventory(),
		pool:              connpool.NewPool(env, "ThrottlerPool", tabletenv.ConnPoolConfig{}),
		tabletTypeFunc:    func() topodatapb.TabletType { return topodatapb.TabletType_PRIMARY },
		overrideTmClient:  &fakeTMClient{},
	}
	lagSelfMetric := base.RegisteredSelfMetrics[base.LagMetricName].(*base.LagSelfMetric)
	lagSelfMetric.SetQuery(metricsQuery)
	throttler.MetricsThreshold.Store(math.Float64bits(0.75))
	throttler.configSettings = config.NewConfigurationSettings()
	throttler.initConfig()
	throttler.throttleMetricChan = make(chan base.ThrottleMetrics)
	throttler.clusterProbesChan = make(chan *base.ClusterProbes)
	throttler.throttlerConfigChan = make(chan throttlerConfigChange)
	throttler.serialFuncChan = make(chan func())
	throttler.inventory = base.NewInventory()

	throttler.throttledApps = cache.New(cache.NoExpiration, 0)
	throttler.metricThresholds = cache.New(cache.NoExpiration, 0)
	throttler.aggregatedMetrics = cache.New(10*aggregatedMetricsExpiration, 0)
	throttler.recentApps = cache.New(recentAppsExpiration, 0)
	throttler.metricsHealth = cache.New(cache.NoExpiration, 0)
	throttler.appCheckedMetrics = cache.New(cache.NoExpiration, 0)
	throttler.initThrottleTabletTypes()
	throttler.check = NewThrottlerCheck(throttler)

	// High contention & racy intervals:
	throttler.leaderCheckInterval = 10 * time.Millisecond
	throttler.activeCollectInterval = 10 * time.Millisecond
	throttler.dormantCollectInterval = 10 * time.Millisecond
	throttler.inventoryRefreshInterval = 10 * time.Millisecond
	throttler.dormantInventoryRefreshInterval = 10 * time.Millisecond // same as active: existing tests expect the fast pace while dormant
	throttler.metricsAggregateInterval = 10 * time.Millisecond
	throttler.throttledAppsSnapshotInterval = 10 * time.Millisecond
	throttler.dormantPeriod = 5 * time.Second
	throttler.recentCheckDormantDiff = int64(throttler.dormantPeriod / recentCheckRateLimiterInterval)
	throttler.recentCheckDiff = int64(3 * time.Second / recentCheckRateLimiterInterval)

	throttler.readSelfThrottleMetrics = func(ctx context.Context, tmClient tmclient.TabletManagerClient) base.ThrottleMetrics {
		// One message per metric, as the real reader sends the tablet's own metrics.
		for name, metric := range selfMetrics {
			go func() {
				select {
				case <-ctx.Done():
				case throttler.throttleMetricChan <- base.ThrottleMetrics{name: metric}:
				}
			}()
		}
		return selfMetrics
	}
	throttler.ThrottleApp(throttlerapp.TestingAlwaysThrottledName.String(), time.Now().Add(time.Hour*24*365*10), DefaultThrottleRatio, false)

	return throttler
}

// runSerialFunction runs the given function inside the throttler's serial and goroutine-safe main `select` loop.
// This function returns a channel that is populated when the input function is completed. Callers of this
// function should read from the channel if they want to block until the function is completed, or that could
// ignore the channel if they just want to fire-and-forget the function.
func runSerialFunction(t *testing.T, ctx context.Context, throttler *Throttler, f func(context.Context)) (done chan any) {
	done = make(chan any, 1)
	select {
	case throttler.serialFuncChan <- func() {
		f(ctx)
		done <- true
	}:
	case <-ctx.Done():
		assert.FailNow(t, ctx.Err().Error(), "waiting in runSerialFunction")
	}
	return done
}

func TestInitThrottler(t *testing.T) {
	throttler := newTestThrottler()
	assert.Equal(t, 5*time.Second, throttler.dormantPeriod)
	assert.EqualValues(t, 5, throttler.recentCheckDormantDiff)
	assert.EqualValues(t, 3, throttler.recentCheckDiff)
}

func TestApplyThrottlerConfig(t *testing.T) {
	ctx := t.Context() // for development, replace with	ctx := utils.LeakCheckContext(t)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	timeNow := time.Now()
	throttler := newTestThrottler()
	throttlerConfig := &topodatapb.ThrottlerConfig{
		Enabled:   false,
		Threshold: 14,
		ThrottledApps: map[string]*topodatapb.ThrottledAppRule{
			throttlerapp.OnlineDDLName.String(): {
				Name:      throttlerapp.OnlineDDLName.String(),
				Ratio:     0.5,
				ExpiresAt: protoutil.TimeToProto(timeNow.Add(time.Hour)),
				Exempt:    false,
			},
			throttlerapp.TableGCName.String(): {
				Name:      throttlerapp.TableGCName.String(),
				ExpiresAt: protoutil.TimeToProto(timeNow.Add(time.Hour)),
				Exempt:    true,
			},
			throttlerapp.VPlayerName.String(): {
				Name:      throttlerapp.VPlayerName.String(),
				Ratio:     DefaultThrottleRatio,
				ExpiresAt: protoutil.TimeToProto(timeNow), // instantly expires
				Exempt:    false,
			},
		},
		AppCheckedMetrics: map[string]*topodatapb.ThrottlerConfig_MetricNames{
			"app1":                              {Names: []string{"lag", "threads_running"}},
			throttlerapp.OnlineDDLName.String(): {Names: []string{"loadavg"}},
		},
		MetricThresholds: map[string]float64{
			"threads_running": 3.0,
		},
	}
	assert.Equal(t, 0.75, throttler.GetMetricsThreshold())
	throttler.appCheckedMetrics.Set("app1", base.MetricNames{base.ThreadsRunningMetricName}, cache.DefaultExpiration)
	throttler.appCheckedMetrics.Set("app2", base.MetricNames{base.ThreadsRunningMetricName}, cache.DefaultExpiration)
	throttler.appCheckedMetrics.Set("app3", base.MetricNames{base.ThreadsRunningMetricName}, cache.DefaultExpiration)
	runThrottler(t, ctx, throttler, 10*time.Second, func(t *testing.T, ctx context.Context) {
		defer cancel() // early termination
		assert.True(t, throttler.IsEnabled())
		assert.Equal(t, 1, throttler.throttledApps.ItemCount(), "expecting always-throttled-app: %v", slices.Collect(maps.Keys(throttler.throttledApps.Items())))
		throttler.applyThrottlerConfig(ctx, throttlerConfig)
	})

	sleepTillThresholdApplies()
	assert.Equal(t, 3, throttler.throttledApps.ItemCount(), "expecting online-ddl, tablegc, and always-throttled-app: %v", slices.Collect(maps.Keys(throttler.throttledApps.Items())))
	assert.False(t, throttler.IsEnabled())
	assert.Equal(t, float64(14), throttler.GetMetricsThreshold())
	assert.Equal(t, 2, throttler.appCheckedMetrics.ItemCount())
	t.Run("checked metrics", func(t *testing.T) {
		{
			value, ok := throttler.appCheckedMetrics.Get("app1")
			assert.True(t, ok)
			names := value.(base.MetricNames)
			assert.Equal(t, base.MetricNames{base.LagMetricName, base.ThreadsRunningMetricName}, names)
		}
		{
			value, ok := throttler.appCheckedMetrics.Get(throttlerapp.OnlineDDLName.String())
			assert.True(t, ok)
			names := value.(base.MetricNames)
			assert.Equal(t, base.MetricNames{base.LoadAvgMetricName}, names)
		}
	})
	t.Run("metric thresholds", func(t *testing.T) {
		{
			// The legacy threshold applies to the default metric as soon as the config is applied, without
			// waiting for an inventory refresh (the throttler was disabled by this config, so none ran).
			val, ok := throttler.metricThresholds.Get("lag")
			require.True(t, ok)
			assert.Equal(t, float64(14), val)
		}
		{
			val, ok := throttler.metricThresholds.Get("threads_running")
			require.True(t, ok)
			assert.Equal(t, float64(3.0), val)
		}
		{
			val, ok := throttler.metricThresholds.Get("loadavg")
			require.True(t, ok)
			assert.Equal(t, float64(1.0), val)
		}
	})
}

// TestApplyThrottlerConfigMetricThresholds applies a specific 'lag' metric threshold,
// and validates that it overrides the default threshold.
func TestApplyThrottlerConfigMetricThresholds(t *testing.T) {
	ctx := t.Context() // for development, replace with	ctx := utils.LeakCheckContext(t)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	throttler := newTestThrottler()
	runThrottler(t, ctx, throttler, 10*time.Second, func(t *testing.T, ctx context.Context) {
		defer cancel() // early termination
		assert.True(t, throttler.IsEnabled())

		flags := &CheckFlags{
			Scope:                 base.SelfScope,
			SkipRequestHeartbeats: true,
		}
		t.Run("check before apply", func(t *testing.T) {
			checkResult := throttler.Check(ctx, testAppName.String(), nil, flags)
			require.NotNil(t, checkResult)
			assert.Equal(t, 0.3, checkResult.Value) // self lag value
			assert.Equal(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, checkResult.ResponseCode)
			assert.Len(t, checkResult.Metrics, 1)
			assert.Contains(t, checkResult.Summary(), testAppName.String()+" is granted access")
		})
		t.Run("apply low threshold", func(t *testing.T) {
			assert.Equal(t, 0.75, throttler.GetMetricsThreshold())
			throttlerConfig := &topodatapb.ThrottlerConfig{
				Enabled:   true,
				Threshold: 0.0033,
			}
			throttler.applyThrottlerConfig(ctx, throttlerConfig)
			assert.Equal(t, 0.0033, throttler.GetMetricsThreshold())
		})
		t.Run("check low threshold", func(t *testing.T) {
			sleepTillThresholdApplies()
			{
				_, ok := throttler.metricThresholds.Get("config/lag")
				assert.False(t, ok)
			}
			assert.Equal(t, float64(0.0033), throttler.GetMetricsThreshold())
			checkResult := throttler.Check(ctx, testAppName.String(), nil, flags)
			require.NotNil(t, checkResult)
			assert.Equal(t, 0.3, checkResult.Value, "unexpected result: %+v", checkResult) // self lag value
			assert.NotEqual(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, checkResult.ResponseCode, "unexpected result: %+v", checkResult)
			assert.Len(t, checkResult.Metrics, 1)
			assert.Contains(t, checkResult.Summary(), testAppName.String()+" is denied access due to self/lag metric value")
		})
		t.Run("apply low threshold but high 'lag' override", func(t *testing.T) {
			throttlerConfig := &topodatapb.ThrottlerConfig{
				Enabled:   true,
				Threshold: 0.0033,
				MetricThresholds: map[string]float64{
					"lag": 4444.0,
				},
			}
			throttler.applyThrottlerConfig(ctx, throttlerConfig)
		})
		t.Run("check with high 'lag' threshold", func(t *testing.T) {
			sleepTillThresholdApplies()
			{
				val, ok := throttler.metricThresholds.Get("config/lag")
				require.True(t, ok)
				assert.Equal(t, float64(4444), val)
			}
			checkResult := throttler.Check(ctx, testAppName.String(), nil, flags)
			require.NotNil(t, checkResult)
			assert.Equal(t, 0.3, checkResult.Value, "unexpected result: %+v", checkResult) // self lag value
			assert.Equal(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, checkResult.ResponseCode, "unexpected result: %+v", checkResult)
			assert.Len(t, checkResult.Metrics, 1)
			assert.Contains(t, checkResult.Summary(), testAppName.String()+" is granted access")
		})
	})

	assert.False(t, throttler.IsEnabled())
	assert.Equal(t, float64(0.0033), throttler.GetMetricsThreshold())
	t.Run("metric thresholds", func(t *testing.T) {
		{
			val, ok := throttler.metricThresholds.Get("config/lag")
			require.True(t, ok)
			assert.Equal(t, float64(4444), val)
		}
		{
			val, ok := throttler.metricThresholds.Get("inventory/lag")
			require.True(t, ok)
			assert.Equal(t, float64(0.0033), val)
		}
		{
			val, ok := throttler.metricThresholds.Get("lag")
			require.True(t, ok)
			assert.Equal(t, float64(4444), val)
		}
	})
}

// TestApplyThrottlerConfigAppCheckedMetrics applies different metrics to the "test" app and checks the result
func TestApplyThrottlerConfigAppCheckedMetrics(t *testing.T) {
	ctx := t.Context() // for development, replace with	ctx := utils.LeakCheckContext(t)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	throttler := newTestThrottler()
	runThrottler(t, ctx, throttler, 10*time.Second, func(t *testing.T, ctx context.Context) {
		defer cancel() // early termination

		assert.True(t, throttler.IsEnabled())
		aggr := throttler.aggregatedMetricsSnapshot()
		assert.Lenf(t, aggr, 2*len(base.KnownMetricNames), "aggregated: %+v", aggr)            // "self" and "shard", per known metric
		assert.Equal(t, 2*len(base.KnownMetricNames), throttler.aggregatedMetrics.ItemCount()) // flushed upon Disable()
		for _, metric := range []string{"self", "shard", "self/lag", "shard/lag", "self/loadavg", "shard/loadavg"} {
			_, ok := aggr[metric]
			assert.True(t, ok, "missing metric: %s", metric)
		}
		flags := &CheckFlags{
			SkipRequestHeartbeats: true,
		}
		throttlerConfig := &topodatapb.ThrottlerConfig{
			Enabled:           true,
			MetricThresholds:  map[string]float64{},
			AppCheckedMetrics: map[string]*topodatapb.ThrottlerConfig_MetricNames{},
		}

		t.Run("check before apply", func(t *testing.T) {
			checkResult := throttler.Check(ctx, testAppName.String(), nil, flags)
			require.NotNil(t, checkResult)
			assert.Equal(t, 0.9, checkResult.Value) // shard lag value
			assert.NotEqual(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, checkResult.ResponseCode)
			assert.Len(t, checkResult.Metrics, 1)
			assert.Contains(t, checkResult.Summary(), testAppName.String()+" is denied access due to shard/lag metric value")
		})
		t.Run("apply high lag threshold", func(t *testing.T) {
			throttlerConfig.Threshold = 4444.0
			throttlerConfig.MetricThresholds["lag"] = 4444.0
			throttler.applyThrottlerConfig(ctx, throttlerConfig)

			t.Run("check after apply, no impact", func(t *testing.T) {
				sleepTillThresholdApplies()
				// "test" not supposed to check "loadavg"
				checkResult := throttler.Check(ctx, testAppName.String(), nil, flags)
				require.NotNil(t, checkResult)
				assert.Equal(t, 0.9, checkResult.Value) // self lag value
				assert.Equal(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, checkResult.ResponseCode)
				assert.Len(t, checkResult.Metrics, 1)
				assert.Contains(t, checkResult.Summary(), testAppName.String()+" is granted access")
			})
		})
		t.Run("apply low 'loadavg' threshold", func(t *testing.T) {
			throttlerConfig.MetricThresholds["loadavg"] = 0.0077
			throttler.applyThrottlerConfig(ctx, throttlerConfig)

			t.Run("check after apply, no impact", func(t *testing.T) {
				sleepTillThresholdApplies()
				// "test" not supposed to check "loadavg"
				checkResult := throttler.Check(ctx, testAppName.String(), nil, flags)
				require.NotNil(t, checkResult)
				assert.Equal(t, 0.9, checkResult.Value) // shard lag value
				assert.Equal(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, checkResult.ResponseCode)
				assert.Len(t, checkResult.Metrics, 1)
				assert.Contains(t, checkResult.Summary(), testAppName.String()+" is granted access")
			})
		})
		t.Run("assign 'loadavg' to test app", func(t *testing.T) {
			throttlerConfig.AppCheckedMetrics[testAppName.String()] = &topodatapb.ThrottlerConfig_MetricNames{Names: []string{"loadavg"}}
			throttler.applyThrottlerConfig(ctx, throttlerConfig)

			t.Run("check after assignment", func(t *testing.T) {
				// "test" now checks "loadavg"
				appCheckedMetrics := throttler.appCheckedMetricsSnapshot()
				metrics, ok := appCheckedMetrics[testAppName.String()]
				require.True(t, ok)
				assert.Equal(t, "loadavg", metrics)

				checkResult := throttler.Check(ctx, testAppName.String(), nil, flags)
				require.NotNil(t, checkResult)
				assert.Equal(t, 2.718, checkResult.Value) // self loadavg value
				assert.NotEqual(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, checkResult.ResponseCode, "unexpected result: %+v", checkResult)
				assert.Len(t, checkResult.Metrics, 1)
				assert.Contains(t, checkResult.Summary(), testAppName.String()+" is denied access due to self/loadavg metric value")
			})
		})
		t.Run("assign 'shard/loadavg' to test app", func(t *testing.T) {
			throttlerConfig.AppCheckedMetrics[testAppName.String()] = &topodatapb.ThrottlerConfig_MetricNames{Names: []string{"shard/loadavg"}}
			throttler.applyThrottlerConfig(ctx, throttlerConfig)

			t.Run("check after assignment", func(t *testing.T) {
				// "test" now checks "loadavg"
				appCheckedMetrics := throttler.appCheckedMetricsSnapshot()
				metrics, ok := appCheckedMetrics[testAppName.String()]
				require.True(t, ok)
				assert.Equal(t, "shard/loadavg", metrics)

				checkResult := throttler.Check(ctx, testAppName.String(), nil, flags)
				require.NotNil(t, checkResult)
				assert.Equal(t, 5.1, checkResult.Value) // shard loadavg value
				assert.NotEqual(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, checkResult.ResponseCode, "unexpected result: %+v", checkResult)
				assert.Len(t, checkResult.Metrics, 1)
				assert.Contains(t, checkResult.Summary(), testAppName.String()+" is denied access due to shard/loadavg metric value")
			})
		})
		t.Run("assign 'lag,loadavg' to test app", func(t *testing.T) {
			throttlerConfig.AppCheckedMetrics[testAppName.String()] = &topodatapb.ThrottlerConfig_MetricNames{Names: []string{"lag", "loadavg"}}
			throttler.applyThrottlerConfig(ctx, throttlerConfig)
			t.Run("check after assignment", func(t *testing.T) {
				// "test" now checks both lag and loadavg
				appCheckedMetrics := throttler.appCheckedMetricsSnapshot()
				metrics, ok := appCheckedMetrics[testAppName.String()]
				require.True(t, ok)
				assert.Equal(t, "lag,loadavg", metrics)

				checkResult := throttler.Check(ctx, testAppName.String(), nil, flags)
				require.NotNil(t, checkResult)
				assert.Equal(t, 2.718, checkResult.Value) // self loadavg value
				assert.NotEqual(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, checkResult.ResponseCode, "unexpected result: %+v", checkResult)
				assert.Len(t, checkResult.Metrics, 2)
				assert.Contains(t, checkResult.Summary(), testAppName.String()+" is denied access due to self/loadavg metric value")
			})
		})
		t.Run("assign 'lag,shard/loadavg' to test app", func(t *testing.T) {
			throttlerConfig.AppCheckedMetrics[testAppName.String()] = &topodatapb.ThrottlerConfig_MetricNames{Names: []string{"lag", "shard/loadavg"}}
			throttler.applyThrottlerConfig(ctx, throttlerConfig)
			t.Run("check after assignment", func(t *testing.T) {
				// "test" now checks both lag and loadavg
				appCheckedMetrics := throttler.appCheckedMetricsSnapshot()
				metrics, ok := appCheckedMetrics[testAppName.String()]
				require.True(t, ok)
				assert.Equal(t, "lag,shard/loadavg", metrics)

				checkResult := throttler.Check(ctx, testAppName.String(), nil, flags)
				require.NotNil(t, checkResult)
				assert.Equal(t, 5.1, checkResult.Value) // shard loadavg value
				assert.NotEqual(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, checkResult.ResponseCode, "unexpected result: %+v", checkResult)
				assert.Len(t, checkResult.Metrics, 2)
				assert.Contains(t, checkResult.Summary(), testAppName.String()+" is denied access due to shard/loadavg metric value")
			})
		})
		t.Run("clear 'loadavg' threshold", func(t *testing.T) {
			throttlerConfig.AppCheckedMetrics[testAppName.String()] = &topodatapb.ThrottlerConfig_MetricNames{Names: []string{"lag"}}
			throttler.applyThrottlerConfig(ctx, throttlerConfig)
			t.Run("check after apply, clear", func(t *testing.T) {
				sleepTillThresholdApplies()

				checkResult := throttler.Check(ctx, testAppName.String(), nil, flags)
				require.NotNil(t, checkResult)
				assert.Equal(t, 0.9, checkResult.Value) // shard lag value
				assert.Equal(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, checkResult.ResponseCode, "unexpected result: %+v", checkResult)
				assert.Len(t, checkResult.Metrics, 1, "unexpected metrics: %+v", checkResult.Metrics)
				assert.Contains(t, checkResult.Summary(), testAppName.String()+" is granted access")
			})
		})
		t.Run("assign 'lag,threads_running' to test app", func(t *testing.T) {
			throttlerConfig.AppCheckedMetrics[testAppName.String()] = &topodatapb.ThrottlerConfig_MetricNames{Names: []string{"lag", "threads_running"}}
			throttler.applyThrottlerConfig(ctx, throttlerConfig)
			t.Run("check after assignment", func(t *testing.T) {
				// "test" now checks both lag and loadavg
				appCheckedMetrics := throttler.appCheckedMetricsSnapshot()
				metrics, ok := appCheckedMetrics[testAppName.String()]
				require.True(t, ok)
				assert.Equal(t, "lag,threads_running", metrics)

				checkResult := throttler.Check(ctx, testAppName.String(), nil, flags)
				require.NotNil(t, checkResult)
				assert.Equal(t, 0.9, checkResult.Value) // shard lag value
				assert.Equal(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, checkResult.ResponseCode, "unexpected result: %+v", checkResult)
				assert.Len(t, checkResult.Metrics, 2)
				assert.Contains(t, checkResult.Summary(), testAppName.String()+" is granted access")
			})
		})
		t.Run("assign 'custom,loadavg' to 'all' app", func(t *testing.T) {
			throttlerConfig.AppCheckedMetrics[testAppName.String()] = &topodatapb.ThrottlerConfig_MetricNames{Names: []string{"lag", "threads_running"}}
			throttlerConfig.AppCheckedMetrics[throttlerapp.AllName.String()] = &topodatapb.ThrottlerConfig_MetricNames{Names: []string{"custom", "loadavg"}}
			throttler.applyThrottlerConfig(ctx, throttlerConfig)
			t.Run("check 'all' after assignment", func(t *testing.T) {
				appCheckedMetrics := throttler.appCheckedMetricsSnapshot()
				metrics, ok := appCheckedMetrics[throttlerapp.AllName.String()]
				require.True(t, ok)
				assert.Equal(t, "custom,loadavg", metrics)

				checkResult := throttler.Check(ctx, throttlerapp.AllName.String(), nil, flags)
				require.NotNil(t, checkResult)
				assert.Equal(t, 2.718, checkResult.Value) // loadavg self value exceeds threshold
				assert.NotEqual(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, checkResult.ResponseCode, "unexpected result: %+v", checkResult)
				assert.Len(t, checkResult.Metrics, 2)
				assert.Contains(t, checkResult.Summary(), throttlerapp.AllName.String()+" is denied access due to self/loadavg metric value")
			})
			t.Run("check 'test' after assignment", func(t *testing.T) {
				// "test" app unaffected by 'all' assignment, because it has
				// explicit metrics assignment.
				appCheckedMetrics := throttler.appCheckedMetricsSnapshot()
				metrics, ok := appCheckedMetrics[testAppName.String()]
				require.True(t, ok)
				assert.Equal(t, "lag,threads_running", metrics)

				checkResult := throttler.Check(ctx, testAppName.String(), nil, flags)
				require.NotNil(t, checkResult)
				assert.Equal(t, 0.9, checkResult.Value) // shard lag value
				assert.Equal(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, checkResult.ResponseCode, "unexpected result: %+v", checkResult)
				assert.Len(t, checkResult.Metrics, 2)
				assert.Contains(t, checkResult.Summary(), testAppName.String()+" is granted access")
			})
			t.Run("'online-ddl' app affected by 'all'", func(t *testing.T) {
				// "online-ddl" app is affected by 'all' assignment, because it has
				// no explicit metrics assignment.
				appCheckedMetrics := throttler.appCheckedMetricsSnapshot()
				_, ok := appCheckedMetrics[throttlerapp.OnlineDDLName.String()]
				require.False(t, ok)

				checkResult := throttler.Check(ctx, throttlerapp.OnlineDDLName.String(), nil, flags)
				require.NotNil(t, checkResult)
				assert.Equal(t, 2.718, checkResult.Value) // loadavg self value exceeds threshold
				assert.NotEqual(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, checkResult.ResponseCode, "unexpected result: %+v", checkResult)
				assert.Len(t, checkResult.Metrics, 2)
				assert.Contains(t, checkResult.Summary(), throttlerapp.AllName.String()+" is denied access due to self/loadavg metric value")
			})
		})
		t.Run("'vreplication:online-ddl:12345' app affected by 'all'", func(t *testing.T) {
			// "vreplication:online-ddl:12345" app is affected by 'all' assignment, because it has
			// no explicit metrics assignment.
			checkResult := throttler.Check(ctx, "vreplication:online-ddl:12345", nil, flags)
			require.NotNil(t, checkResult)
			assert.Equal(t, 2.718, checkResult.Value) // loadavg self value exceeds threshold
			assert.NotEqual(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, checkResult.ResponseCode, "unexpected result: %+v", checkResult)
			assert.Len(t, checkResult.Metrics, 2)
			assert.Contains(t, checkResult.Summary(), throttlerapp.AllName.String()+" is denied access due to self/loadavg metric value")
		})
		t.Run("'vreplication:online-ddl:test' app affected by 'test' and not by 'all'", func(t *testing.T) {
			// "vreplication:online-ddl:test" app is affected by 'test' assignment, because it has
			// the split name "test" has explicit metrics assignment.
			checkResult := throttler.Check(ctx, "vreplication:online-ddl:test", nil, flags)
			require.NotNil(t, checkResult)
			assert.Equal(t, 0.9, checkResult.Value) // shard lag value
			assert.Equal(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, checkResult.ResponseCode, "unexpected result: %+v", checkResult)
			assert.Len(t, checkResult.Metrics, 2)
			assert.Contains(t, checkResult.Summary(), testAppName.String()+" is granted access")
		})
		t.Run("deassign metrics from 'all' app", func(t *testing.T) {
			delete(throttlerConfig.AppCheckedMetrics, throttlerapp.AllName.String())
			throttler.applyThrottlerConfig(ctx, throttlerConfig)
			t.Run("check 'all' after assignment", func(t *testing.T) {
				appCheckedMetrics := throttler.appCheckedMetricsSnapshot()
				_, ok := appCheckedMetrics[throttlerapp.AllName.String()]
				require.False(t, ok)

				checkResult := throttler.Check(ctx, throttlerapp.AllName.String(), nil, flags)
				require.NotNil(t, checkResult)
				assert.Equal(t, 0.9, checkResult.Value) // shard lag value
				assert.Equal(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, checkResult.ResponseCode, "unexpected result: %+v", checkResult)
				assert.Len(t, checkResult.Metrics, 1)
				assert.Contains(t, checkResult.Summary(), throttlerapp.AllName.String()+" is granted access")
			})
			t.Run("check 'test' after assignment", func(t *testing.T) {
				// "test" app unaffected by the entire 'all' assignment, because it has
				// explicit metrics assignment.
				appCheckedMetrics := throttler.appCheckedMetricsSnapshot()
				metrics, ok := appCheckedMetrics[testAppName.String()]
				require.True(t, ok)
				assert.Equal(t, "lag,threads_running", metrics)

				checkResult := throttler.Check(ctx, testAppName.String(), nil, flags)
				require.NotNil(t, checkResult)
				assert.Equal(t, 0.9, checkResult.Value) // shard lag value
				assert.Equal(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, checkResult.ResponseCode, "unexpected result: %+v", checkResult)
				assert.Len(t, checkResult.Metrics, 2)
				assert.Contains(t, checkResult.Summary(), testAppName.String()+" is granted access")
			})
			t.Run("'online-ddl' no longer has 'all' impact", func(t *testing.T) {
				// "online-ddl" app is affected by 'all' assignment, because it has
				// no explicit metrics assignment.
				appCheckedMetrics := throttler.appCheckedMetricsSnapshot()
				_, ok := appCheckedMetrics[throttlerapp.OnlineDDLName.String()]
				require.False(t, ok)

				checkResult := throttler.Check(ctx, throttlerapp.OnlineDDLName.String(), nil, flags)
				require.NotNil(t, checkResult)
				assert.Equal(t, 0.9, checkResult.Value) // shard lag value
				assert.Equal(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, checkResult.ResponseCode, "unexpected result: %+v", checkResult)
				assert.Len(t, checkResult.Metrics, 1)
				assert.Contains(t, checkResult.Summary(), throttlerapp.OnlineDDLName.String()+" is granted access")
			})
		})

		t.Run("deassign metrics from test app", func(t *testing.T) {
			delete(throttlerConfig.AppCheckedMetrics, testAppName.String())
			throttler.applyThrottlerConfig(ctx, throttlerConfig)
			t.Run("check after deassign, clear", func(t *testing.T) {
				appCheckedMetrics := throttler.appCheckedMetricsSnapshot()
				_, ok := appCheckedMetrics[testAppName.String()]
				require.False(t, ok)

				checkResult := throttler.Check(ctx, testAppName.String(), nil, flags)
				require.NotNil(t, checkResult)
				assert.Equal(t, 0.9, checkResult.Value) // shard lag value
				assert.Equal(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, checkResult.ResponseCode)
				assert.Len(t, checkResult.Metrics, 1)
				assert.Contains(t, checkResult.Summary(), testAppName.String()+" is granted access")
			})
		})

		t.Run("Disable", func(t *testing.T) {
			throttlerConfig := &topodatapb.ThrottlerConfig{
				Enabled:           false,
				MetricThresholds:  map[string]float64{},
				AppCheckedMetrics: map[string]*topodatapb.ThrottlerConfig_MetricNames{},
			}
			throttler.applyThrottlerConfig(ctx, throttlerConfig)
			sleepTillThresholdApplies()
		})
	})
}

func TestIsTabletRPCError(t *testing.T) {
	c := grpctmclient.NewClient()

	// simulate an RPC cancellation using .CheckThrottler().
	t.Run("CANCELLED", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel() // cancel before check

		_, err := c.CheckThrottler(ctx, &topodatapb.Tablet{
			Hostname: "this.should.fail",
			PortMap: map[string]int32{
				"grpc": 12345,
			},
		}, &tabletmanagerdatapb.CheckThrottlerRequest{})
		require.Equal(t, vtrpcpb.Code_CANCELED, vterrors.Code(err))
		require.True(t, base.IsTabletRPCError(err))
	})

	// simulate an RPC failure (dial error) using .CheckThrottler() to a host we cannot resolve.
	t.Run("DEADLINE_EXCEEDED", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()

		_, err := c.CheckThrottler(ctx, &topodatapb.Tablet{
			Hostname: "this.should.fail",
			PortMap: map[string]int32{
				"grpc": 12345,
			},
		}, &tabletmanagerdatapb.CheckThrottlerRequest{})
		require.Equal(t, vtrpcpb.Code_DEADLINE_EXCEEDED, vterrors.Code(err))
		require.True(t, base.IsTabletRPCError(err))
		require.ErrorContains(t, err, "rpc error: code = DeadlineExceeded desc = latest balancer error: connection error")
	})

	// simulate hypothetical NOT_FOUND RPC failure.
	t.Run("NOT_FOUND", func(t *testing.T) {
		nonDialErr := vterrors.New(vtrpcpb.Code_NOT_FOUND, "rpc error: code = NotFound desc = method not found")
		require.True(t, base.IsTabletRPCError(nonDialErr))
	})
}

func TestProbeWithUnavailableHost(t *testing.T) {
	throttler := Throttler{
		throttledApps:   cache.New(cache.NoExpiration, 0),
		heartbeatWriter: &FakeHeartbeatWriter{},
	}

	alias := &topodatapb.TabletAlias{
		Cell: "cell1",
		Uid:  100,
	}

	// The hostname used here is not routable, so the connection will fail.
	tablet := &topo.TabletInfo{
		Tablet: &topodatapb.Tablet{
			Alias:         alias,
			Hostname:      "192.0.2.0",
			MysqlHostname: "192.0.2.0",
			MysqlPort:     3306,
			PortMap:       map[string]int32{"grpc": 5000},
			Type:          topodatapb.TabletType_PRIMARY,
		},
	}

	probe := &base.Probe{
		Alias:       "cell1-100",
		Tablet:      tablet.Tablet,
		CacheMillis: 100,
	}

	tmClient := grpctmclient.NewClient()

	probeFunc := throttler.generateTabletProbeFunction(base.ShardScope, probe)

	metrics := probeFunc(t.Context(), tmClient)
	require.True(t, base.IsTabletRPCError(metrics["custom"].Err))

	tabletResultsMap := base.TabletResultMap{
		"cell1-100": base.MetricResultMap{
			"custom": metrics["custom"],
		},
	}

	worstMetric := base.AggregateTabletMetricResults("custom", tabletResultsMap, 0, true, 0.0, base.WorstValuePercentile)
	require.Equal(t, base.NoHostsMetricResult, worstMetric)
}

func TestProbeWithEmptyHostAndPort(t *testing.T) {
	throttler := Throttler{
		throttledApps:   cache.New(cache.NoExpiration, 0),
		heartbeatWriter: &FakeHeartbeatWriter{},
	}

	alias := &topodatapb.TabletAlias{
		Cell: "cell1",
		Uid:  100,
	}

	// The hostname used here is not routable, so the connection will fail.
	tablet := &topo.TabletInfo{
		Tablet: &topodatapb.Tablet{
			Alias:         alias,
			Hostname:      "",
			MysqlHostname: "192.0.2.0",
			MysqlPort:     3306,
			PortMap:       map[string]int32{"grpc": 0},
			Type:          topodatapb.TabletType_PRIMARY,
		},
	}

	probe := &base.Probe{
		Alias:       "cell1-100",
		Tablet:      tablet.Tablet,
		CacheMillis: 100,
	}

	tmClient := grpctmclient.NewClient()

	probeFunc := throttler.generateTabletProbeFunction(base.ShardScope, probe)

	metrics := probeFunc(t.Context(), tmClient)
	require.True(t, base.IsTabletRPCError(metrics["custom"].Err))

	tabletResultsMap := base.TabletResultMap{
		"cell1-100": base.MetricResultMap{
			"custom": metrics["custom"],
		},
	}

	worstMetric := base.AggregateTabletMetricResults("custom", tabletResultsMap, 0, true, 0.0, base.WorstValuePercentile)
	require.Equal(t, base.NoHostsMetricResult, worstMetric)
}

func TestIsAppThrottled(t *testing.T) {
	plusOneHour := time.Now().Add(time.Hour)
	throttler := Throttler{
		throttledApps:   cache.New(cache.NoExpiration, 0),
		heartbeatWriter: &FakeHeartbeatWriter{},
	}
	t.Run("initial", func(t *testing.T) {
		{
			throttled, app := throttler.IsAppThrottled("app1")
			assert.False(t, throttled)
			assert.Equal(t, "app1", app)
		}
		{
			throttled, app := throttler.IsAppThrottled("app2")
			assert.False(t, throttled)
			assert.Equal(t, "app2", app)
		}
		{
			throttled, app := throttler.IsAppThrottled("app3")
			assert.False(t, throttled)
			assert.Equal(t, "app3", app)
		}
		{
			throttled, app := throttler.IsAppThrottled("app4")
			assert.False(t, throttled)
			assert.Equal(t, "app4", app)
		}

		assert.Equal(t, 0, throttler.throttledApps.ItemCount())
	})
	//
	t.Run("set some rules", func(t *testing.T) {
		throttler.ThrottleApp("app1", plusOneHour, DefaultThrottleRatio, true)
		throttler.ThrottleApp("app2", time.Now(), DefaultThrottleRatio, false) // instantly expire
		throttler.ThrottleApp("app3", plusOneHour, DefaultThrottleRatio, false)
		throttler.ThrottleApp("app4", plusOneHour, 0, false)
		{
			throttled, app := throttler.IsAppThrottled("app1")
			assert.False(t, throttled) // exempted
			assert.Equal(t, "app1", app)
		}
		{
			throttled, app := throttler.IsAppThrottled("app2")
			assert.False(t, throttled) // expired
			assert.Equal(t, "app2", app)
		}
		{
			throttled, app := throttler.IsAppThrottled("app3")
			assert.True(t, throttled)
			assert.Equal(t, "app3", app)
		}
		{
			throttled, app := throttler.IsAppThrottled("app4")
			assert.False(t, throttled) // ratio is zero
			assert.Equal(t, "app4", app)
		}
		{
			throttled, app := throttler.IsAppThrottled("app_other")
			assert.False(t, throttled) // not specified
			assert.Equal(t, "app_other", app)
		}

		assert.Equal(t, 3, throttler.throttledApps.ItemCount())
	})
	t.Run("all", func(t *testing.T) {
		// throttle "all", see how it affects app
		throttler.ThrottleApp(throttlerapp.AllName.String(), plusOneHour, DefaultThrottleRatio, false)
		defer throttler.UnthrottleApp(throttlerapp.AllName.String())
		{
			throttled, app := throttler.IsAppThrottled("all")
			assert.True(t, throttled) // explicitly throttled
			assert.Equal(t, "all", app)
		}
		{
			throttled, app := throttler.IsAppThrottled("app1")
			assert.False(t, throttled) // exempted
			assert.Equal(t, "app1", app)
		}
		{
			throttled, app := throttler.IsAppThrottled("app2")
			assert.True(t, throttled) // expired, so falls under "all"
			assert.Equal(t, "all", app)
		}
		{
			throttled, app := throttler.IsAppThrottled("app3")
			assert.True(t, throttled)
			assert.Equal(t, "app3", app)
		}
		{
			throttled, app := throttler.IsAppThrottled("app4")
			assert.False(t, throttled) // ratio is zero, there is a specific instruction for this app, so it doesn't fall under "all"
			assert.Equal(t, "app4", app)
		}
		{
			throttled, app := throttler.IsAppThrottled("app_other")
			assert.True(t, throttled) // falls under "all"
			assert.Equal(t, "all", app)
		}

		// continuing previous test, we had 3 throttled apps. "all" is a new app being throttled.
		assert.Equal(t, 4, throttler.throttledApps.ItemCount())
	})
	//
	t.Run("unthrottle", func(t *testing.T) {
		throttler.UnthrottleApp("app1")
		throttler.UnthrottleApp("app2")
		throttler.UnthrottleApp("app3")
		throttler.UnthrottleApp("app4")

		{
			throttled, app := throttler.IsAppThrottled("app1")
			assert.False(t, throttled)
			assert.Equal(t, "app1", app)
		}
		{
			throttled, app := throttler.IsAppThrottled("app2")
			assert.False(t, throttled)
			assert.Equal(t, "app2", app)
		}
		{
			throttled, app := throttler.IsAppThrottled("app3")
			assert.False(t, throttled)
			assert.Equal(t, "app3", app)
		}
		{
			throttled, app := throttler.IsAppThrottled("app4")
			assert.False(t, throttled)
			assert.Equal(t, "app4", app)
		}

		// we've manually unthrottled everything
		assert.Equal(t, 0, throttler.throttledApps.ItemCount())
	})
	t.Run("all again", func(t *testing.T) {
		// throttle "all", see how it affects app
		throttler.ThrottleApp(throttlerapp.AllName.String(), plusOneHour, DefaultThrottleRatio, false)
		defer throttler.UnthrottleApp(throttlerapp.AllName.String())

		{
			throttled, app := throttler.IsAppThrottled("all")
			assert.True(t, throttled) // explicitly throttled
			assert.Equal(t, "all", app)
		}
		{
			throttled, app := throttler.IsAppThrottled("app1")
			assert.True(t, throttled)
			assert.Equal(t, "all", app)
		}
		{
			throttled, app := throttler.IsAppThrottled("app2")
			assert.True(t, throttled)
			assert.Equal(t, "all", app)
		}
		{
			throttled, app := throttler.IsAppThrottled("app3")
			assert.True(t, throttled)
			assert.Equal(t, "all", app)
		}
		{
			throttled, app := throttler.IsAppThrottled("app4")
			assert.True(t, throttled)
			assert.Equal(t, "all", app)
		}
		{
			throttled, app := throttler.IsAppThrottled("app_other")
			assert.True(t, throttled)
			assert.Equal(t, "all", app)
		}

		// one rule, for "all" app
		assert.Equal(t, 1, throttler.throttledApps.ItemCount())
	})
	t.Run("exempt all", func(t *testing.T) {
		// throttle "all", see how it affects app
		throttler.ThrottleApp("app3", plusOneHour, DefaultThrottleRatio, false)
		throttler.ThrottleApp(throttlerapp.AllName.String(), plusOneHour, DefaultThrottleRatio, true)
		defer throttler.UnthrottleApp(throttlerapp.AllName.String())

		{
			throttled, app := throttler.IsAppThrottled("all")
			assert.False(t, throttled) // explicitly throttled
			assert.Equal(t, "all", app)
		}
		{
			throttled, app := throttler.IsAppThrottled("app1")
			assert.False(t, throttled)
			assert.Equal(t, "app1", app)
		}
		{
			throttled, app := throttler.IsAppThrottled("app2")
			assert.False(t, throttled)
			assert.Equal(t, "app2", app)
		}
		{
			throttled, app := throttler.IsAppThrottled("app3")
			assert.True(t, throttled) // explicitly throttled
			assert.Equal(t, "app3", app)
		}
		{
			throttled, app := throttler.IsAppThrottled("app4")
			assert.False(t, throttled)
			assert.Equal(t, "app4", app)
		}
		{
			throttled, app := throttler.IsAppThrottled("app_other")
			assert.False(t, throttled)
			assert.Equal(t, "app_other", app)
		}
		assert.Equal(t, 2, throttler.throttledApps.ItemCount())
	})
}

func TestIsAppExempted(t *testing.T) {
	plusOneHour := time.Now().Add(time.Hour)
	throttler := Throttler{
		throttledApps:   cache.New(cache.NoExpiration, 0),
		heartbeatWriter: &FakeHeartbeatWriter{},
	}
	t.Run("initial", func(t *testing.T) {
		{
			exempted, app := throttler.IsAppExempted("app1")
			assert.False(t, exempted)
			assert.Equal(t, "app1", app)
		}
		{
			exempted, app := throttler.IsAppExempted("app2")
			assert.False(t, exempted)
			assert.Equal(t, "app2", app)
		}
		{
			exempted, app := throttler.IsAppExempted("app3")
			assert.False(t, exempted)
			assert.Equal(t, "app3", app)
		}
	})
	t.Run("exempt", func(t *testing.T) {
		throttler.ThrottleApp("app1", time.Now().Add(time.Hour), DefaultThrottleRatio, true)
		throttler.ThrottleApp("app2", time.Now(), DefaultThrottleRatio, true) // instantly expire
		{
			exempted, app := throttler.IsAppExempted("app1")
			assert.True(t, exempted)
			assert.Equal(t, "app1", app)
		}
		{
			exempted, app := throttler.IsAppExempted("app1:other-tag")
			assert.True(t, exempted)
			assert.Equal(t, "app1", app)
		}
		{
			exempted, app := throttler.IsAppExempted("app2")
			assert.False(t, exempted)
			assert.Equal(t, "app2", app)
		}
		{
			exempted, app := throttler.IsAppExempted("app3")
			assert.False(t, exempted)
			assert.Equal(t, "app3", app)
		}
	})
	t.Run("throttle", func(t *testing.T) {
		throttler.UnthrottleApp("app1")
		throttler.ThrottleApp("app2", time.Now().Add(time.Hour), DefaultThrottleRatio, false)
		{
			exempted, app := throttler.IsAppExempted("app1")
			assert.False(t, exempted)
			assert.Equal(t, "app1", app)
		}
		{
			exempted, app := throttler.IsAppExempted("app2")
			assert.False(t, exempted)
			assert.Equal(t, "app2", app)
		}
		{
			exempted, app := throttler.IsAppExempted("app3")
			assert.False(t, exempted)
			assert.Equal(t, "app3", app)
		}
	})
	t.Run("special", func(t *testing.T) {
		{
			exempted, app := throttler.IsAppExempted("schema-tracker")
			assert.True(t, exempted)
			assert.Equal(t, "schema-tracker", app)
		}
		throttler.ThrottleApp("schema-tracker", plusOneHour, 1.0, false) // meaningless. App is statically exempted
		{
			exempted, app := throttler.IsAppExempted("schema-tracker")
			assert.True(t, exempted)
			assert.Equal(t, "schema-tracker", app)
		}
	})
}

// TestVTGateVStreamAppRules checks how throttler rules apply to the app names that a source tablet checks
// its throttler with: vstreamer and rowstreamer for VReplication workflows, vstreamer:vtgate-vstream and
// rowstreamer:vtgate-vstream for VTGate VStreams. A rule for vtgate-vstream applies to VTGate VStreams only,
// and a rule for vstreamer or rowstreamer applies to both kinds of stream, so existing rules keep working.
func TestVTGateVStreamAppRules(t *testing.T) {
	vtgateBinlog := throttlerapp.VStreamerName.Concatenate(throttlerapp.VTGateVStreamName)
	vtgateCopy := throttlerapp.RowStreamerName.Concatenate(throttlerapp.VTGateVStreamName)
	require.Equal(t, "vstreamer:vtgate-vstream", vtgateBinlog.String())
	require.Equal(t, "rowstreamer:vtgate-vstream", vtgateCopy.String())
	// The target side of an Online DDL migration, which also streams from the source tablet as vstreamer.
	onlineDDLApplier := throttlerapp.VPlayerName.ConcatenateString(
		throttlerapp.Concatenate("wf", throttlerapp.VReplicationName.String(), throttlerapp.OnlineDDLName.String()))

	newThrottler := func() *Throttler {
		return &Throttler{
			throttledApps:   cache.New(cache.NoExpiration, 0),
			heartbeatWriter: &FakeHeartbeatWriter{},
		}
	}
	plusOneHour := time.Now().Add(time.Hour)

	t.Run("exempting vtgate-vstream exempts only VTGate VStreams", func(t *testing.T) {
		throttler := newThrottler()
		throttler.ThrottleApp(throttlerapp.VTGateVStreamName.String(), plusOneHour, DefaultThrottleRatio, true)
		for _, app := range []throttlerapp.Name{vtgateBinlog, vtgateCopy} {
			exempted, matched := throttler.IsAppExempted(app.String())
			assert.True(t, exempted, app)
			assert.Equal(t, throttlerapp.VTGateVStreamName.String(), matched, app)
		}
		for _, app := range []string{throttlerapp.VStreamerName.String(), throttlerapp.RowStreamerName.String(), onlineDDLApplier} {
			exempted, _ := throttler.IsAppExempted(app)
			assert.False(t, exempted, app)
		}
	})
	t.Run("throttling vtgate-vstream throttles only VTGate VStreams", func(t *testing.T) {
		throttler := newThrottler()
		throttler.ThrottleApp(throttlerapp.VTGateVStreamName.String(), plusOneHour, DefaultThrottleRatio, false)
		for _, app := range []throttlerapp.Name{vtgateBinlog, vtgateCopy} {
			throttled, matched := throttler.IsAppThrottled(app.String())
			assert.True(t, throttled, app)
			assert.Equal(t, throttlerapp.VTGateVStreamName.String(), matched, app)
		}
		for _, app := range []string{throttlerapp.VStreamerName.String(), throttlerapp.RowStreamerName.String(), onlineDDLApplier} {
			throttled, _ := throttler.IsAppThrottled(app)
			assert.False(t, throttled, app)
		}
	})
	t.Run("a vstreamer rule still applies to VTGate VStreams", func(t *testing.T) {
		throttler := newThrottler()
		throttler.ThrottleApp(throttlerapp.VStreamerName.String(), plusOneHour, DefaultThrottleRatio, true)
		for _, app := range []throttlerapp.Name{throttlerapp.VStreamerName, vtgateBinlog} {
			exempted, _ := throttler.IsAppExempted(app.String())
			assert.True(t, exempted, app)
		}
		exempted, _ := throttler.IsAppExempted(vtgateCopy.String())
		assert.False(t, exempted, "a vstreamer rule does not apply to the copy phase")

		throttler.ThrottleApp(throttlerapp.VStreamerName.String(), plusOneHour, DefaultThrottleRatio, false)
		for _, app := range []throttlerapp.Name{throttlerapp.VStreamerName, vtgateBinlog} {
			throttled, _ := throttler.IsAppThrottled(app.String())
			assert.True(t, throttled, app)
		}
	})
}

// TestRefreshInventory tests the behavior of the throttler's RefreshInventory() function, which
// is called periodically in actual throttler. For a given cluster name, it generates a list of probes
// the throttler will use to check metrics.
// On a replica tablet, that list is expect to probe the tablet itself.
// On the PRIMARY, the list includes all shard tablets, including the PRIMARY itself.
func TestRefreshInventory(t *testing.T) {
	ctx := t.Context() // for development, replace with	ctx := utils.LeakCheckContext(t)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	metricsQuery := "select 1"
	configSettings := config.NewConfigurationSettings()

	throttler := &Throttler{
		clusterProbesChan: make(chan *base.ClusterProbes),
		metricThresholds:  cache.New(cache.NoExpiration, 0),
		ts:                &FakeTopoServer{},
		inventory:         base.NewInventory(),
	}
	lagSelfMetric := base.RegisteredSelfMetrics[base.LagMetricName].(*base.LagSelfMetric)
	lagSelfMetric.SetQuery(metricsQuery)
	throttler.configSettings = configSettings
	throttler.initConfig()
	throttler.initThrottleTabletTypes()

	validateClusterProbes := func(t *testing.T, ctx context.Context) {
		testName := fmt.Sprintf("leader=%t", throttler.isLeader.Load())
		t.Run(testName, func(t *testing.T) {
			// validateProbesCount expects number of probes according to cluster name and throttler's leadership status
			validateProbesCount := func(t *testing.T, probes base.Probes) {
				if throttler.isLeader.Load() {
					assert.Len(t, probes, 3)
				} else {
					assert.Len(t, probes, 1)
				}
			}
			t.Run("waiting for probes", func(t *testing.T) {
				ctx, cancel := context.WithTimeout(ctx, waitForProbesTimeout)
				defer cancel()
				for {
					select {
					case probes := <-throttler.clusterProbesChan:
						// Worth noting that in this unit test, the throttler is _closed_ and _disabled_. Its own Operate() function does
						// not run, and therefore there is none but us to both populate `clusterProbesChan` as well as
						// read from it. We do not compete here with any other goroutine.
						assert.NotNil(t, probes)
						throttler.updateClusterProbes(probes)
						validateProbesCount(t, probes.TabletProbes)
						// Achieved our goal
						return
					case <-ctx.Done():
						assert.FailNowf(t, ctx.Err().Error(), "waiting for cluster probes")
					}
				}
			})
			t.Run("validating probes", func(t *testing.T) {
				probes := throttler.inventory.ClustersProbes
				validateProbesCount(t, probes)
			})
		})
	}

	t.Run("initial, not leader", func(t *testing.T) {
		throttler.isLeader.Store(false)
		throttler.refreshInventory(ctx)
		validateClusterProbes(t, ctx)
	})

	t.Run("promote", func(t *testing.T) {
		throttler.isLeader.Store(true)
		throttler.refreshInventory(ctx)
		validateClusterProbes(t, ctx)
	})

	t.Run("demote, expect cleanup", func(t *testing.T) {
		throttler.isLeader.Store(false)
		throttler.refreshInventory(ctx)
		validateClusterProbes(t, ctx)
	})
}

// runThrottler opens and enables the throttler, thereby making it run the Operate() function, for a given amount of time.
// Optionally, running a given function halfway while the throttler is still open and running.
func runThrottler(t *testing.T, ctx context.Context, throttler *Throttler, timeout time.Duration, f func(*testing.T, context.Context)) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	assert.False(t, throttler.IsOpen())
	assert.False(t, throttler.IsEnabled())

	throttler.isOpen.Swap(true)
	defer throttler.isOpen.Swap(false)
	assert.True(t, throttler.IsOpen())
	assert.False(t, throttler.IsEnabled())

	wg := throttler.Enable()
	require.NotNil(t, wg)
	defer wg.Wait()
	defer throttler.Disable()
	assert.True(t, throttler.IsEnabled())

	// Enabling again does nothing:
	wg2 := throttler.Enable()
	assert.Nil(t, wg2)

	sleepTime := min(timeout/2, 3*time.Second)
	if f != nil {
		select {
		case <-ctx.Done():
			return
		case <-time.After(sleepTime):
			waitForMetricsToBeCollected(t, ctx, throttler)
			f(t, ctx)
		}
	}

	<-ctx.Done()
	require.Error(t, ctx.Err())

	throttler.Disable()
	wg.Wait()
	assert.False(t, throttler.IsEnabled())
}

// TestRace merely lets the throttler run with aggressive intervals for a few seconds, so as to detect race conditions.
// This is relevant to `go test -race`
func TestRace(t *testing.T) {
	ctx := t.Context() // for development, replace with	ctx := utils.LeakCheckContext(t)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	throttler := newTestThrottler()
	runThrottler(t, ctx, throttler, 5*time.Second, nil)
}

// TestEnableClosedThrottler checks that Enable does nothing while the throttler isn't open.
func TestEnableClosedThrottler(t *testing.T) {
	throttler := newTestThrottler()
	wg := throttler.Enable()
	t.Cleanup(func() {
		if throttler.Disable() {
			wg.Wait()
		}
	})
	assert.Nil(t, wg)
	assert.False(t, throttler.IsEnabled())
}

// newMemoryTopoThrottler returns a throttler of tablet cell1-100, in shard ks/0, that reads its config from the
// memory topo server that it also returns. The throttler is closed when the test ends.
func newMemoryTopoThrottler(t *testing.T) (*Throttler, *topo.Server) {
	ctx := t.Context()
	ts := memorytopo.NewServer(ctx, "cell1")
	t.Cleanup(ts.Close)
	tabletAlias := &topodatapb.TabletAlias{Cell: "cell1", Uid: 100}
	require.NoError(t, ts.CreateTablet(ctx, &topodatapb.Tablet{Alias: tabletAlias, Keyspace: "ks", Shard: "0"}))

	cfg := tabletenv.NewDefaultConfig()
	cfg.DB = dbconfigs.NewTestDBConfigs(mysql.ConnParams{}, mysql.ConnParams{}, "")
	env := tabletenv.NewEnv(vtenv.NewTestEnv(), cfg, t.Name())
	srvTopoServer := srvtopo.NewResilientServer(ctx, ts, stats.NewCountersWithSingleLabel("", "", "Operation"))
	tabletTypeFunc := func() topodatapb.TabletType { return topodatapb.TabletType_REPLICA }
	throttler := NewThrottler(env, srvTopoServer, ts, tabletAlias, &FakeHeartbeatWriter{}, tabletTypeFunc, DefaultTabletThrottler)
	throttler.InitDBConfig("ks", "0")
	t.Cleanup(throttler.Close)
	return throttler, ts
}

// srvKeyspaceListener is a SrvKeyspace listener that an Open started, and the context that it started it with.
type srvKeyspaceListener struct {
	ctx      context.Context
	callback func(*topodatapb.SrvKeyspace, error) bool
}

// listenerRecorder is an srvtopo.Server that sends each SrvKeyspace listener to listeners before it starts it. With a
// nil Server, it doesn't start them.
type listenerRecorder struct {
	srvtopo.Server
	listeners chan srvKeyspaceListener
}

func (s *listenerRecorder) WatchSrvKeyspace(ctx context.Context, cell, keyspace string, callback func(*topodatapb.SrvKeyspace, error) bool) {
	s.listeners <- srvKeyspaceListener{ctx: ctx, callback: callback}
	if s.Server != nil {
		s.Server.WatchSrvKeyspace(ctx, cell, keyspace, callback)
	}
}

// TestSrvKeyspaceListenerOfClosedThrottler checks that once the throttler is closed, the SrvKeyspace listener that an
// Open started doesn't apply a change, and asks srvtopo to drop it, also when the listener waited for Close, and after
// the throttler is opened again, and that the next Open applies the config and starts a listener that applies
// changes. It also checks that the Operate loop doesn't apply a change that the listener of an earlier Open passed
// on, that Close marks a change that the listener passed on as stale, and that Close drops a change that the Operate
// loop didn't receive.
func TestSrvKeyspaceListenerOfClosedThrottler(t *testing.T) {
	throttler, ts := newMemoryTopoThrottler(t)
	listeners := make(chan srvKeyspaceListener, 2)
	throttler.srvTopoServer = &listenerRecorder{Server: throttler.srvTopoServer, listeners: listeners}
	srvKeyspace := func(threshold float64) *topodatapb.SrvKeyspace {
		return &topodatapb.SrvKeyspace{ThrottlerConfig: &topodatapb.ThrottlerConfig{Threshold: threshold}}
	}
	updateThreshold := func(threshold float64) {
		require.NoError(t, ts.UpdateSrvKeyspace(t.Context(), "cell1", "ks", srvKeyspace(threshold)))
	}
	enableWithThreshold := func(threshold float64) {
		srvks := srvKeyspace(threshold)
		srvks.ThrottlerConfig.Enabled = true
		require.NoError(t, ts.UpdateSrvKeyspace(t.Context(), "cell1", "ks", srvks))
	}
	thresholdIs := func(threshold float64) func() bool {
		return func() bool { return throttler.GetMetricsThreshold() == threshold }
	}
	nextListener := func() (listener srvKeyspaceListener) {
		require.Eventually(t, func() bool {
			select {
			case listener = <-listeners:
				return true
			default:
				return false
			}
		}, 30*time.Second, 10*time.Millisecond, "the throttler didn't start a SrvKeyspace listener")
		return listener
	}

	updateThreshold(2)
	require.NoError(t, throttler.Open())
	firstListener := nextListener()
	listener := firstListener.callback
	require.Eventually(t, thresholdIs(2), 30*time.Second, 10*time.Millisecond)
	updateThreshold(3)
	require.Eventually(t, thresholdIs(3), 30*time.Second, 10*time.Millisecond)

	// A listener call that waits for initMutex while Close holds it doesn't apply its change. Close holds initMutex
	// while it waits for enableMutex to disable the throttler.
	throttler.enableMutex.Lock()
	unlockEnableMutex := sync.OnceFunc(throttler.enableMutex.Unlock)
	t.Cleanup(unlockEnableMutex)
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		throttler.Close()
	}()
	require.Eventually(t, func() bool { return !throttler.IsOpen() }, 30*time.Second, 10*time.Millisecond)
	listenerResult := make(chan bool, 1)
	go func() { listenerResult <- listener(srvKeyspace(9), nil) }()
	assert.Never(t, func() bool { return len(listenerResult) > 0 }, time.Second, 10*time.Millisecond, "the listener didn't wait for Close")
	unlockEnableMutex()
	require.Eventually(t, func() bool {
		select {
		case <-closed:
			return len(listenerResult) > 0
		default:
			return false
		}
	}, 30*time.Second, 10*time.Millisecond, "Close or the listener didn't return")
	assert.False(t, <-listenerResult, "the listener that waited for Close didn't ask srvtopo to drop it")
	assert.Equal(t, 3.0, throttler.GetMetricsThreshold(), "the listener that waited for Close applied the change")
	// srvtopo calls a listener with an error and no SrvKeyspace when, for example, the SrvKeyspace is deleted.
	assert.False(t, listener(nil, topo.NewError(topo.NoNode, "ks")), "the listener of the closed throttler didn't ask srvtopo to drop it")
	assert.False(t, listener(srvKeyspace(9), nil), "the listener of the closed throttler didn't ask srvtopo to drop it")
	assert.Equal(t, 3.0, throttler.GetMetricsThreshold(), "the listener of the closed throttler applied the change")

	// From here on, the config enables the throttler. The test doesn't enable it itself, since a Disable that the
	// apply of an earlier config started in a goroutine could land after that Enable.
	enableWithThreshold(4)
	// srvtopo first calls the listener that the next Open starts with the SrvKeyspace that it has cached. It must have
	// this one, or the listener would disable the throttler again.
	require.Eventually(t, func() bool {
		srvks, err := throttler.srvTopoServer.GetSrvKeyspace(t.Context(), "cell1", "ks")
		return err == nil && srvks.GetThrottlerConfig().GetEnabled()
	}, 30*time.Second, 10*time.Millisecond)
	require.NoError(t, throttler.Open())
	reopenedListener := nextListener().callback
	require.Eventually(t, thresholdIs(4), 30*time.Second, 10*time.Millisecond)
	assert.False(t, listener(srvKeyspace(9), nil), "the listener of the earlier Open didn't ask srvtopo to drop it")
	assert.Equal(t, 4.0, throttler.GetMetricsThreshold(), "the listener of the earlier Open applied the change")
	enableWithThreshold(6)
	require.Eventually(t, thresholdIs(6), 30*time.Second, 10*time.Millisecond)
	require.Eventually(t, throttler.IsEnabled, 30*time.Second, 10*time.Millisecond)

	// The Operate loop doesn't apply a change that the listener of the first Open passed on. That happens when the
	// goroutine that passes the change on reaches its select only after Close, the next Open and the Enable of this
	// loop, and Go picks the send over the cancelled context.
	staleChange := throttlerConfigChange{ctx: firstListener.ctx, config: &topodatapb.ThrottlerConfig{Enabled: true, Threshold: 9}}
	require.Eventually(t, func() bool {
		select {
		case throttler.throttlerConfigChan <- staleChange:
			return true
		default:
			return false
		}
	}, 30*time.Second, 10*time.Millisecond, "the Operate loop didn't receive the change")
	// The Operate loop is done with the change once it runs the next serial function.
	done := runSerialFunction(t, t.Context(), throttler, func(context.Context) {})
	require.Eventually(t, func() bool { return len(done) > 0 }, 30*time.Second, 10*time.Millisecond)
	assert.Equal(t, 6.0, throttler.GetMetricsThreshold(), "the Operate loop applied a change that the listener of an earlier Open passed on")

	// The listener passes changes on to the Operate loop, which is busy until after Close.
	release := make(chan struct{})
	releaseOperate := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseOperate)
	runSerialFunction(t, t.Context(), throttler, func(context.Context) { <-release })
	// The test takes the first change, as the Operate loop would, to check that Close marks it as stale.
	assert.True(t, reopenedListener(srvKeyspace(9), nil))
	var passedOn throttlerConfigChange
	require.Eventually(t, func() bool {
		select {
		case passedOn = <-throttler.throttlerConfigChan:
			return true
		default:
			return false
		}
	}, 30*time.Second, 10*time.Millisecond, "the listener didn't pass the change on")
	// The second change is still pending at Close. If it outlived Close, its goroutine would wait for the Operate loop
	// of a later Enable.
	assert.True(t, reopenedListener(srvKeyspace(9), nil))
	throttler.Close()
	require.Error(t, passedOn.ctx.Err(), "Close didn't mark the change that the listener passed on as stale")
	assert.Never(t, func() bool {
		select {
		case <-throttler.throttlerConfigChan:
			return true
		default:
			return false
		}
	}, time.Second, 10*time.Millisecond, "the change that the listener passed on outlived Close")
	releaseOperate()
}

// readBlockingTopoServer is a topo server whose first GetSrvKeyspace closes reading, and returns srvKeyspace once
// release is closed. Later calls read the SrvKeyspace from the topo server that it wraps.
type readBlockingTopoServer struct {
	throttlerTopoService
	reading     chan struct{}
	release     chan struct{}
	srvKeyspace *topodatapb.SrvKeyspace
	readOnce    sync.Once
	releaseOnce sync.Once
}

func newReadBlockingTopoServer(t *testing.T, ts throttlerTopoService, srvKeyspace *topodatapb.SrvKeyspace) *readBlockingTopoServer {
	readTopo := &readBlockingTopoServer{
		throttlerTopoService: ts,
		reading:              make(chan struct{}),
		release:              make(chan struct{}),
		srvKeyspace:          srvKeyspace,
	}
	t.Cleanup(readTopo.releaseRead)
	return readTopo
}

func (ts *readBlockingTopoServer) GetSrvKeyspace(ctx context.Context, cell, keyspace string) (*topodatapb.SrvKeyspace, error) {
	blocks := false
	ts.readOnce.Do(func() { blocks = true })
	if !blocks {
		return ts.throttlerTopoService.GetSrvKeyspace(ctx, cell, keyspace)
	}
	close(ts.reading)
	<-ts.release
	return ts.srvKeyspace, nil
}

// waitForRead waits for the first GetSrvKeyspace to start.
func (ts *readBlockingTopoServer) waitForRead(t *testing.T) {
	require.Eventually(t, func() bool {
		select {
		case <-ts.reading:
			return true
		default:
			return false
		}
	}, 30*time.Second, 10*time.Millisecond, "the throttler didn't read the config")
}

// releaseRead lets the first GetSrvKeyspace return.
func (ts *readBlockingTopoServer) releaseRead() {
	ts.releaseOnce.Do(func() { close(ts.release) })
}

// TestCloseWhileOpenReadsThrottlerConfig checks that the goroutine that an Open starts doesn't apply the config that
// it reads if the throttler is closed in the meantime, also when the throttler is opened again before the read ends.
func TestCloseWhileOpenReadsThrottlerConfig(t *testing.T) {
	// The first read returns a config that enables the throttler.
	srvKeyspace := &topodatapb.SrvKeyspace{ThrottlerConfig: &topodatapb.ThrottlerConfig{Enabled: true, Threshold: 7}}
	appliedStaleConfig := func(throttler *Throttler) func() bool {
		return func() bool { return throttler.GetMetricsThreshold() == 7 || throttler.IsEnabled() }
	}

	t.Run("closed", func(t *testing.T) {
		throttler, _ := newMemoryTopoThrottler(t)
		readTopo := newReadBlockingTopoServer(t, throttler.ts, srvKeyspace)
		throttler.ts = readTopo

		require.NoError(t, throttler.Open())
		readTopo.waitForRead(t)
		throttler.Close()
		readTopo.releaseRead()
		assert.Never(t, appliedStaleConfig(throttler), time.Second, 10*time.Millisecond, "the closed throttler applied the config that it read")
	})
	t.Run("opened again", func(t *testing.T) {
		throttler, ts := newMemoryTopoThrottler(t)
		readTopo := newReadBlockingTopoServer(t, throttler.ts, srvKeyspace)
		throttler.ts = readTopo
		// No SrvKeyspace listener starts, so that none applies the current config over a stale one.
		throttler.srvTopoServer = &listenerRecorder{listeners: make(chan srvKeyspaceListener, 2)}
		// The next Open reads this config, which doesn't enable the throttler.
		topoSrvKeyspace := &topodatapb.SrvKeyspace{ThrottlerConfig: &topodatapb.ThrottlerConfig{Threshold: 8}}
		require.NoError(t, ts.UpdateSrvKeyspace(t.Context(), "cell1", "ks", topoSrvKeyspace))

		require.NoError(t, throttler.Open())
		readTopo.waitForRead(t)
		throttler.Close()
		require.NoError(t, throttler.Open())
		require.Eventually(t, func() bool {
			return throttler.GetMetricsThreshold() == 8
		}, 30*time.Second, 10*time.Millisecond)
		readTopo.releaseRead()
		assert.Never(t, appliedStaleConfig(throttler), time.Second, 10*time.Millisecond, "the throttler applied the config that an earlier Open read")
	})
}

// TestRefreshInventoryReadsShardTabletsOnce checks that the primary's
// inventory refresh reads the shard's tablets with one GetTabletsByShard,
// which reads each cell's CellInfo once, rather than a GetTablet per
// tablet, which reads the tablet's cell's CellInfo every time.
func TestRefreshInventoryReadsShardTabletsOnce(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), waitForProbesTimeout)
	defer cancel()

	ts := &stimulateTopoServer{}
	throttler := newTestThrottler()
	throttler.ts = ts
	throttler.isLeader.Store(true)

	require.NoError(t, throttler.refreshInventory(ctx))
	select {
	case probes := <-throttler.clusterProbesChan:
		// This tablet, and the two replicas of the fake GetTabletsByShard.
		assert.Len(t, probes.TabletProbes, 3)
	case <-ctx.Done():
		require.FailNow(t, "waiting for cluster probes", ctx.Err())
	}
	assert.Equal(t, 1, ts.listReads, "GetTabletsByShard reads")
	assert.Empty(t, ts.tabletReads, "GetTablet reads")
}

// TestProbes enables a throttler for a few seconds, and afterwards expects to find probes and metrics.
func TestProbesWhileOperating(t *testing.T) {
	ctx := t.Context() // for development, replace with	ctx := utils.LeakCheckContext(t)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	throttler := newTestThrottler()

	tmClient, ok := throttler.overrideTmClient.(*fakeTMClient)
	require.True(t, ok)
	assert.Empty(t, tmClient.AppNames())

	t.Run("aggregated initial", func(t *testing.T) {
		assert.Equal(t, 0, throttler.aggregatedMetrics.ItemCount())
	})
	runThrottler(t, ctx, throttler, time.Minute, func(t *testing.T, ctx context.Context) {
		defer cancel() // early termination
		t.Run("aggregated", func(t *testing.T) {
			assert.Equal(t, base.LagMetricName, throttler.metricNameUsedAsDefault())
			aggr := throttler.aggregatedMetricsSnapshot()
			assert.Lenf(t, aggr, 2*len(base.KnownMetricNames), "aggregated: %+v", aggr)            // "self" and "shard", per known metric
			assert.Equal(t, 2*len(base.KnownMetricNames), throttler.aggregatedMetrics.ItemCount()) // flushed upon Disable()
			for aggregatedMetricName, metricResult := range aggr {
				val, err := metricResult.Get()
				require.NoErrorf(t, err, "aggregatedMetricName: %v", aggregatedMetricName)
				assert.NotEmpty(t, aggregatedMetricName)
				scope, metricName, err := base.DisaggregateMetricName(aggregatedMetricName)
				assert.NotEmpty(t, metricName)
				require.NoError(t, err)

				switch scope {
				case base.UndefinedScope, base.SelfScope:
					switch metricName {
					case base.DefaultMetricName:
						assert.Equalf(t, float64(0.3), val, "scope=%v, metricName=%v", scope, metricName) // same value as "lag"
					case base.LagMetricName:
						assert.Equalf(t, float64(0.3), val, "scope=%v, metricName=%v", scope, metricName)
					case base.ThreadsRunningMetricName:
						assert.Equalf(t, float64(26), val, "scope=%v, metricName=%v", scope, metricName)
					case base.CustomMetricName:
						assert.Equalf(t, float64(17), val, "scope=%v, metricName=%v", scope, metricName)
					case base.LoadAvgMetricName:
						assert.Equalf(t, float64(2.718), val, "scope=%v, metricName=%v", scope, metricName)
					}
				case base.ShardScope:
					switch metricName {
					case base.DefaultMetricName:
						assert.Equalf(t, float64(0.9), val, "scope=%v, metricName=%v", scope, metricName) // same value as "lag"
					case base.LagMetricName:
						assert.Equalf(t, float64(0.9), val, "scope=%v, metricName=%v", scope, metricName)
					case base.ThreadsRunningMetricName:
						assert.Equalf(t, float64(26), val, "scope=%v, metricName=%v", scope, metricName)
					case base.CustomMetricName:
						assert.Equalf(t, float64(17), val, "scope=%v, metricName=%v", scope, metricName)
					case base.LoadAvgMetricName:
						assert.Equalf(t, float64(5.1), val, "scope=%v, metricName=%v", scope, metricName)
					}
				default:
					assert.Failf(t, "unknown scope", "scope=%v", scope)
				}
			}
			assert.NotEmpty(t, tmClient.AppNames())
			// The throttler here emulates a PRIMARY tablet, and therefore should probe the replicas using
			// the "vitess" app name.
			uniqueNames := map[string]int{}
			for _, appName := range tmClient.AppNames() {
				uniqueNames[appName]++
			}
			// PRIMARY throttler probes replicas with empty app name, which is then
			// interpreted as "vitess" name.
			_, ok := uniqueNames[""]
			assert.Truef(t, ok, "%+v", uniqueNames)
			// And that's the only app we expect to see.
			assert.Lenf(t, uniqueNames, 1, "%+v", uniqueNames)

			t.Run("client, shard", func(t *testing.T) {
				client := NewBackgroundClient(throttler, testAppName, base.UndefinedScope)
				t.Run("threshold exceeded", func(t *testing.T) {
					<-runSerialFunction(t, ctx, throttler, func(ctx context.Context) {
						throttler.refreshInventory(ctx)
					})
					{
						checkResult, checkOK := client.ThrottleCheckOK(ctx, "")
						assert.False(t, checkOK) // we expect threshold exceeded
						assert.NotNil(t, checkResult)
						assert.Contains(t, checkResult.Summary(), testAppName.String()+" is denied access due to")
					}
				})

				savedThreshold := throttler.MetricsThreshold.Load()
				t.Run("adjust threshold", func(t *testing.T) {
					throttler.MetricsThreshold.Store(math.Float64bits(0.95))
					<-runSerialFunction(t, ctx, throttler, func(ctx context.Context) {
						throttler.refreshInventory(ctx)
					})
					{
						_, checkOK := client.ThrottleCheckOK(ctx, "")
						assert.True(t, checkOK)
					}
				})
				t.Run("restore threshold", func(t *testing.T) {
					throttler.MetricsThreshold.Store(savedThreshold)
					<-runSerialFunction(t, ctx, throttler, func(ctx context.Context) {
						throttler.refreshInventory(ctx)
					})
					client.clearSuccessfulResultsCache() // ensure we don't read the successful result from the test above
					{
						checkResult, checkOK := client.ThrottleCheckOK(ctx, "")
						assert.False(t, checkOK)
						assert.NotNil(t, checkResult)
						assert.Contains(t, checkResult.Summary(), testAppName.String()+" is denied access due to")
					}
				})
			})
		})

		t.Run("aggregated with custom query", func(t *testing.T) {
			// The query itself isn't important here, since we're emulating. What's important is that it's not empty.
			// Hence, the throttler will choose to set the "custom" metric results in the aggregated "default" metrics,
			// as opposed to choosing the "lag" metric results.
			throttler.customMetricsQuery.Store("select non_empty")
			<-runSerialFunction(t, ctx, throttler, func(ctx context.Context) {
				throttler.aggregateMetrics()
			})
			assert.Equal(t, base.CustomMetricName, throttler.metricNameUsedAsDefault())
			aggr := throttler.aggregatedMetricsSnapshot()
			assert.Lenf(t, aggr, 2*len(base.KnownMetricNames), "aggregated: %+v", aggr)            // "self" and "shard", per known metric
			assert.Equal(t, 2*len(base.KnownMetricNames), throttler.aggregatedMetrics.ItemCount()) // flushed upon Disable()
			for aggregatedMetricName, metricResult := range aggr {
				val, err := metricResult.Get()
				require.NoErrorf(t, err, "aggregatedMetricName: %v", aggregatedMetricName)
				assert.NotEmpty(t, aggregatedMetricName)
				scope, metricName, err := base.DisaggregateMetricName(aggregatedMetricName)
				assert.NotEmpty(t, metricName)
				require.NoError(t, err)

				switch scope {
				case base.UndefinedScope, base.SelfScope:
					switch metricName {
					case base.DefaultMetricName:
						assert.Equalf(t, float64(17), val, "scope=%v, metricName=%v", scope, metricName) // same value as "custom"
					case base.LagMetricName:
						assert.Equalf(t, float64(0.3), val, "scope=%v, metricName=%v", scope, metricName)
					case base.ThreadsRunningMetricName:
						assert.Equalf(t, float64(26), val, "scope=%v, metricName=%v", scope, metricName)
					case base.CustomMetricName:
						assert.Equalf(t, float64(17), val, "scope=%v, metricName=%v", scope, metricName)
					case base.LoadAvgMetricName:
						assert.Equalf(t, float64(2.718), val, "scope=%v, metricName=%v", scope, metricName)
					}
				case base.ShardScope:
					switch metricName {
					case base.DefaultMetricName:
						assert.Equalf(t, float64(17), val, "scope=%v, metricName=%v", scope, metricName) // same value as "custom"
					case base.LagMetricName:
						assert.Equalf(t, float64(0.9), val, "scope=%v, metricName=%v", scope, metricName)
					case base.ThreadsRunningMetricName:
						assert.Equalf(t, float64(26), val, "scope=%v, metricName=%v", scope, metricName)
					case base.CustomMetricName:
						assert.Equalf(t, float64(17), val, "scope=%v, metricName=%v", scope, metricName)
					case base.LoadAvgMetricName:
						assert.Equalf(t, float64(5.1), val, "scope=%v, metricName=%v", scope, metricName)
					}
				default:
					assert.Failf(t, "unknown scope", "scope=%v", scope)
				}
			}

			t.Run("client, shard", func(t *testing.T) {
				client := NewBackgroundClient(throttler, testAppName, base.UndefinedScope)
				t.Run("threshold exceeded", func(t *testing.T) {
					<-runSerialFunction(t, ctx, throttler, func(ctx context.Context) {
						throttler.refreshInventory(ctx)
					})
					{
						checkResult, checkOK := client.ThrottleCheckOK(ctx, "")
						assert.False(t, checkOK) // we expect threshold exceeded
						assert.NotNil(t, checkResult)
					}
				})

				savedThreshold := throttler.MetricsThreshold.Load()
				t.Run("adjust threshold, too low", func(t *testing.T) {
					throttler.MetricsThreshold.Store(math.Float64bits(0.95))
					<-runSerialFunction(t, ctx, throttler, func(ctx context.Context) {
						throttler.refreshInventory(ctx)
					})
					{
						_, checkOK := client.ThrottleCheckOK(ctx, "")
						assert.False(t, checkOK) // 0.95 still too low for custom query
					}
				})
				t.Run("adjust threshold, still too low", func(t *testing.T) {
					throttler.MetricsThreshold.Store(math.Float64bits(15))
					<-runSerialFunction(t, ctx, throttler, func(ctx context.Context) {
						throttler.refreshInventory(ctx)
					})
					{
						_, checkOK := client.ThrottleCheckOK(ctx, "")
						assert.False(t, checkOK) // 15 still too low for custom query because primary has 17
					}
				})
				t.Run("adjust threshold", func(t *testing.T) {
					throttler.MetricsThreshold.Store(math.Float64bits(18))
					<-runSerialFunction(t, ctx, throttler, func(ctx context.Context) {
						throttler.refreshInventory(ctx)
					})
					{
						_, checkOK := client.ThrottleCheckOK(ctx, "")
						assert.True(t, checkOK)
					}
				})
				t.Run("restore threshold", func(t *testing.T) {
					throttler.MetricsThreshold.Store(savedThreshold)
					<-runSerialFunction(t, ctx, throttler, func(ctx context.Context) {
						throttler.refreshInventory(ctx)
					})
					client.clearSuccessfulResultsCache() // ensure we don't read the successful result from the test above
					{
						_, checkOK := client.ThrottleCheckOK(ctx, "")
						assert.False(t, checkOK)
					}
				})
			})
		})

		t.Run("metrics", func(t *testing.T) {
			var results base.TabletResultMap
			<-runSerialFunction(t, ctx, throttler, func(ctx context.Context) {
				results = maps.Clone(throttler.inventory.TabletMetrics)
			})
			assert.Len(t, results, 3)                                      // 1 self tablet + 2 shard tablets
			assert.Contains(t, results, "", "TabletMetrics: %+v", results) // primary self identifies with empty alias
			assert.Contains(t, results, "fakezone1-0000000101", "TabletMetrics: %+v", results)
			assert.Contains(t, results, "fakezone2-0000000102", "TabletMetrics: %+v", results)
		})

		t.Run("no REPLICA probes", func(t *testing.T) {
			nonPrimaryTabletType.Store(int32(topodatapb.TabletType_RDONLY))
			defer nonPrimaryTabletType.Store(int32(topodatapb.TabletType_REPLICA))

			t.Run("waiting for inventory metrics", func(t *testing.T) {
				ctx, cancel := context.WithTimeout(ctx, waitForProbesTimeout)
				defer cancel()
				ticker := time.NewTicker(100 * time.Millisecond)
				defer ticker.Stop()
				for {
					var results base.TabletResultMap
					<-runSerialFunction(t, ctx, throttler, func(ctx context.Context) {
						results = maps.Clone(throttler.inventory.TabletMetrics)
					})
					if len(results) == 1 {
						// That's what we were waiting for. Good.
						assert.Contains(t, results, "", "TabletMetrics: %+v", results) // primary self identifies with empty alias
						return
					}

					select {
					case <-ticker.C:
					case <-ctx.Done():
						assert.FailNowf(t, ctx.Err().Error(), "waiting for inventory metrics")
					}
				}
			})
		})
		t.Run("again with probes", func(t *testing.T) {
			t.Run("waiting for inventory metrics", func(t *testing.T) {
				ctx, cancel := context.WithTimeout(ctx, waitForProbesTimeout)
				defer cancel()
				ticker := time.NewTicker(100 * time.Millisecond)
				defer ticker.Stop()
				for {
					var results base.TabletResultMap
					<-runSerialFunction(t, ctx, throttler, func(ctx context.Context) {
						results = maps.Clone(throttler.inventory.TabletMetrics)
					})
					if len(results) == 3 {
						// That's what we were waiting for. Good.
						return
					}

					select {
					case <-ticker.C:
					case <-ctx.Done():
						assert.FailNowf(t, ctx.Err().Error(), "waiting for inventory metrics")
					}
				}
			})
		})
	})
}

// TestProbesPostDisable runs the throttler for some time, and then investigates the internal throttler maps and values.
func TestProbesPostDisable(t *testing.T) {
	ctx := t.Context() // for development, replace with	ctx := utils.LeakCheckContext(t)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	throttler := newTestThrottler()
	runThrottler(t, ctx, throttler, 2*time.Second, nil)

	probes := throttler.inventory.ClustersProbes

	<-time.After(1 * time.Second) // throttler's context was cancelled, but still some functionality needs to complete
	t.Run("probes", func(t *testing.T) {
		assert.Len(t, probes, 3) // see fake GetTabletsByShard above
		localTabletFound := 0
		for _, probe := range probes {
			require.NotNil(t, probe)
			if probe.Alias == throttler.tabletAliasString() {
				localTabletFound++
			} else {
				assert.NotEmpty(t, probe.Alias)
				assert.NotNil(t, probe.Tablet)
			}
			assert.Zero(t, atomic.LoadInt64(&probe.QueryInProgress), "alias=%s", probe.Alias)
		}
		assert.Equal(t, 1, localTabletFound)
	})

	t.Run("metrics", func(t *testing.T) {
		assert.Empty(t, throttler.inventory.TabletMetrics) // map has been cleared
	})

	t.Run("aggregated", func(t *testing.T) {
		assert.Zero(t, throttler.aggregatedMetrics.ItemCount()) // flushed upon Disable()
		aggr := throttler.aggregatedMetricsSnapshot()
		assert.Empty(t, aggr)
	})
}

func TestDormant(t *testing.T) {
	ctx := t.Context() // for development, replace with	ctx := utils.LeakCheckContext(t)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	throttler := newTestThrottler()

	heartbeatWriter, ok := throttler.heartbeatWriter.(*FakeHeartbeatWriter)
	assert.True(t, ok)
	assert.Zero(t, heartbeatWriter.Requests()) // once upon Enable()

	runThrottler(t, ctx, throttler, time.Minute, func(t *testing.T, ctx context.Context) {
		assert.True(t, throttler.isDormant())
		assert.EqualValues(t, 1, heartbeatWriter.Requests()) // once upon Enable()
		flags := &CheckFlags{
			Scope: base.SelfScope,
		}
		throttler.Check(ctx, throttlerapp.VitessName.String(), nil, flags)
		go func() {
			defer cancel() // early termination

			select {
			case <-ctx.Done():
				assert.Fail(t, "context expired before testing completed")
				return
			case <-time.After(time.Second):
				assert.True(t, throttler.isDormant())
				assert.EqualValues(t, 1, heartbeatWriter.Requests()) // "vitess" name does not cause heartbeat requests
			}
			throttler.Check(ctx, throttlerapp.ThrottlerStimulatorName.String(), nil, flags)
			select {
			case <-ctx.Done():
				assert.Fail(t, "context expired before testing completed")
				return
			case <-time.After(time.Second):
				assert.False(t, throttler.isDormant())
				assert.Greater(t, heartbeatWriter.Requests(), int64(1))
			}
			throttler.Check(ctx, throttlerapp.OnlineDDLName.String(), nil, flags)
			select {
			case <-ctx.Done():
				assert.Fail(t, "context expired before testing completed")
				return
			case <-time.After(time.Second):
				assert.False(t, throttler.isDormant())
				assert.Greater(t, heartbeatWriter.Requests(), int64(2))
			}

			// Dormant period
			select {
			case <-ctx.Done():
				assert.Fail(t, "context expired before testing completed")
				return
			case <-time.After(throttler.dormantPeriod + 2*recentCheckRateLimiterInterval):
				assert.True(t, throttler.isDormant())
			}
		}()
	})
}

// probesCount reads the inventory's probe count on the Operate goroutine, so the read does not race with
// updateClusterProbes.
func probesCount(ctx context.Context, throttler *Throttler) int {
	result := make(chan int, 1)
	select {
	case throttler.serialFuncChan <- func() { result <- len(throttler.inventory.ClustersProbes) }:
		return <-result
	case <-ctx.Done():
		return -1
	}
}

// The inventory refresh follows dormancy: a dormant throttler refreshes at dormantInventoryRefreshInterval, and the
// first check after the quiet period forces a refresh at once and restores inventoryRefreshInterval.
func TestInventoryRefreshFollowsDormancy(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	throttler := newTestThrottler()
	throttler.dormantPeriod = time.Second
	throttler.recentCheckDormantDiff = int64(throttler.dormantPeriod / recentCheckRateLimiterInterval)
	throttler.dormantInventoryRefreshInterval = 400 * time.Millisecond

	runThrottler(t, ctx, throttler, 30*time.Second, func(t *testing.T, ctx context.Context) {
		// runThrottler hands over after a few seconds without checks: the throttler is dormant by now.
		require.Eventually(t, throttler.isDormant, throttler.dormantPeriod+3*recentCheckRateLimiterInterval, 50*time.Millisecond)

		// Dormant: paced by dormantInventoryRefreshInterval (400ms). Sync with the next refresh, then time two more:
		// they are at least 800ms apart, where the active 10ms pace would land them within tens of milliseconds.
		before := throttler.inventoryRefreshes.Load()
		require.Eventually(t, func() bool { return throttler.inventoryRefreshes.Load() > before }, 2*time.Second, 5*time.Millisecond,
			"a dormant throttler still refreshes at the dormant pace")
		synced := throttler.inventoryRefreshes.Load()
		started := time.Now()
		require.Eventually(t, func() bool { return throttler.inventoryRefreshes.Load() >= synced+2 }, 3*time.Second, 5*time.Millisecond,
			"a dormant throttler still refreshes at the dormant pace")
		// The refresh lands a few goroutine hops after the tick that paces it, so allow a small skew below 800ms.
		assert.GreaterOrEqual(t, time.Since(started), 750*time.Millisecond, "a dormant throttler must not refresh at the active pace")

		// A check ends dormancy: the transition forces a refresh and the active pace resumes.
		before = throttler.inventoryRefreshes.Load()
		throttler.Check(ctx, throttlerapp.OnlineDDLName.String(), nil, &CheckFlags{Scope: base.SelfScope})
		require.Eventually(t, func() bool { return throttler.inventoryRefreshes.Load() >= before+10 }, 2*time.Second, 10*time.Millisecond,
			"checks resumed but the inventory refresh stayed at the dormant pace")
		assert.False(t, throttler.isDormant())
		cancel()
	})
}

// Waking from dormancy forces exactly one inventory refresh: with both refresh intervals a minute away, only the
// dormant-to-active transition can produce the refresh observed right after the first check, and the active ticks
// that follow must not refresh again.
func TestInventoryRefreshForcedOnWake(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	throttler := newTestThrottler()
	throttler.dormantPeriod = time.Second
	throttler.recentCheckDormantDiff = int64(throttler.dormantPeriod / recentCheckRateLimiterInterval)
	throttler.inventoryRefreshInterval = time.Minute
	throttler.dormantInventoryRefreshInterval = time.Minute

	runThrottler(t, ctx, throttler, 30*time.Second, func(t *testing.T, ctx context.Context) {
		// Startup and leadership refreshes are long done; the next regular tick is at least a minute away.
		require.Eventually(t, throttler.isDormant, throttler.dormantPeriod+3*recentCheckRateLimiterInterval, 50*time.Millisecond)
		before := throttler.inventoryRefreshes.Load()
		assert.Never(t, func() bool { return throttler.inventoryRefreshes.Load() != before }, 300*time.Millisecond, 10*time.Millisecond,
			"no refresh expected while dormant with a one-minute pace")

		throttler.Check(ctx, throttlerapp.OnlineDDLName.String(), nil, &CheckFlags{Scope: base.SelfScope})
		require.Eventually(t, func() bool { return throttler.inventoryRefreshes.Load() > before }, time.Second, 10*time.Millisecond,
			"the first check after dormancy must force an inventory refresh")
		// The throttler is active for dormantPeriod after the check. Active ticks every 10ms must not refresh again:
		// the forced refresh belongs to the transition, not to every active tick.
		forced := throttler.inventoryRefreshes.Load()
		assert.Never(t, func() bool { return throttler.inventoryRefreshes.Load() != forced }, 300*time.Millisecond, 10*time.Millisecond,
			"an active throttler must refresh at inventoryRefreshInterval, not at every active tick")
		assert.False(t, throttler.isDormant())
		cancel()
	})
}

// A leadership transition forces an inventory refresh whatever the pace: with both refresh intervals a minute
// away and the throttler dormant, a promotion reads the shard's tablets from the topo at once, and a demotion
// drops the shard probes at once.
func TestInventoryRefreshOnLeadershipTransition(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	throttler := newTestThrottler()
	throttler.dormantPeriod = time.Second
	throttler.recentCheckDormantDiff = int64(throttler.dormantPeriod / recentCheckRateLimiterInterval)
	throttler.inventoryRefreshInterval = time.Minute
	throttler.dormantInventoryRefreshInterval = time.Minute
	var tabletType atomic.Int32
	tabletType.Store(int32(topodatapb.TabletType_REPLICA))
	throttler.tabletTypeFunc = func() topodatapb.TabletType { return topodatapb.TabletType(tabletType.Load()) }

	runThrottler(t, ctx, throttler, 30*time.Second, func(t *testing.T, ctx context.Context) {
		require.Eventually(t, throttler.isDormant, throttler.dormantPeriod+3*recentCheckRateLimiterInterval, 50*time.Millisecond)
		// A replica's startup refresh writes the self probe only and reads nothing from the topo.
		require.False(t, throttler.isLeader.Load())
		assert.Equal(t, 1, probesCount(ctx, throttler), "a replica probes itself only")
		assert.Zero(t, throttler.inventoryRefreshes.Load(), "a replica's inventory refresh reads no topo")

		// Promotion: the transition into leadership refreshes at once, although the dormant pace is a minute.
		tabletType.Store(int32(topodatapb.TabletType_PRIMARY))
		require.Eventually(t, func() bool { return throttler.inventoryRefreshes.Load() == 1 }, time.Second, 10*time.Millisecond,
			"promotion must force an inventory refresh")
		require.Eventually(t, func() bool { return probesCount(ctx, throttler) == 3 }, time.Second, 10*time.Millisecond,
			"the new leader must probe the shard's tablets (see FakeTopoServer.GetTabletsByShard)")
		// Still dormant: the forced refresh is the only one.
		assert.Never(t, func() bool { return throttler.inventoryRefreshes.Load() != 1 }, 300*time.Millisecond, 10*time.Millisecond,
			"a dormant leader must not refresh beyond the forced refresh")
		assert.True(t, throttler.isDormant())

		// Demotion: the transition out of leadership drops the shard probes at once, and reads no topo.
		tabletType.Store(int32(topodatapb.TabletType_REPLICA))
		require.Eventually(t, func() bool { return probesCount(ctx, throttler) == 1 }, time.Second, 10*time.Millisecond,
			"demotion must drop the shard probes at once")
		assert.False(t, throttler.isLeader.Load())
		assert.Equal(t, int64(1), throttler.inventoryRefreshes.Load(), "a demoted tablet's refresh reads no topo")
		cancel()
	})
}

// A new leader's probes are read as soon as they are applied, not at the next collect tick: with the collect and
// refresh intervals minutes away and the throttler dormant, a promotion gets the replicas' metrics into the
// inventory at once. Without that read, shard/* aggregates the tablet's own metrics only until the dormant
// collect tick (up to dormantCollectInterval), and a leader reopened by an undone demotion has the same gap: its
// first collection reads the previous Operate's probes, and an earlier self-only refresh can drop those reads. A
// refresh that probes the same tablets, already read, reads nothing (TestNoShardReadOnLeaderRefreshWithReadTablets).
// Fails with the collectShardMetrics call removed from the clusterProbesChan case of Operate.
func TestCollectShardMetricsOnNewLeaderProbes(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	throttler := newTestThrottler()
	throttler.dormantPeriod = time.Second
	throttler.recentCheckDormantDiff = int64(throttler.dormantPeriod / recentCheckRateLimiterInterval)
	// The periodic ticks must stay beyond every wait below and the test's deadline, so only the read that follows
	// the applied probes can make the assertion pass.
	throttler.inventoryRefreshInterval = 5 * time.Minute
	throttler.dormantInventoryRefreshInterval = 5 * time.Minute
	throttler.dormantCollectInterval = 5 * time.Minute
	var tabletType atomic.Int32
	tabletType.Store(int32(topodatapb.TabletType_REPLICA))
	throttler.tabletTypeFunc = func() topodatapb.TabletType { return topodatapb.TabletType(tabletType.Load()) }

	// Shard tablets with a metrics row, read on the Operate goroutine; the tablet's own row has the empty alias.
	shardRows := func(ctx context.Context) int {
		result := make(chan int, 1)
		select {
		case throttler.serialFuncChan <- func() {
			n := 0
			for alias := range throttler.inventory.TabletMetrics {
				if alias != "" {
					n++
				}
			}
			result <- n
		}:
			return <-result
		case <-ctx.Done():
			return -1
		}
	}

	runThrottler(t, ctx, throttler, 2*time.Minute, func(t *testing.T, ctx context.Context) {
		require.Eventually(t, throttler.isDormant, 30*time.Second, 50*time.Millisecond)
		require.Equal(t, 1, probesCount(ctx, throttler), "a replica probes itself only")
		require.Zero(t, shardRows(ctx), "a replica reads no shard tablets")

		// Promotion: the forced refresh applies the shard's probes; the shard must be read at once, although the
		// dormant collect tick is minutes away. The waits are generous for CI; the reads land within milliseconds.
		tabletType.Store(int32(topodatapb.TabletType_PRIMARY))
		require.Eventually(t, func() bool { return probesCount(ctx, throttler) == 3 }, 30*time.Second, 10*time.Millisecond,
			"the new leader must probe the shard's tablets (see FakeTopoServer.GetTabletsByShard)")
		assert.Eventually(t, func() bool { return shardRows(ctx) >= 2 }, 30*time.Second, 10*time.Millisecond,
			"the new leader's probes must be read as soon as they are applied, not at the next collect tick")
		assert.True(t, throttler.isDormant(), "the read must not depend on the throttler being active")
		cancel()
	})
}

// A leader's refresh that probes the same tablets, all of them already read, must not read them again: only a
// probed tablet with no metrics yet calls for a read before the next collect tick.
func TestNoShardReadOnLeaderRefreshWithReadTablets(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	throttler := newTestThrottler()
	throttler.dormantPeriod = time.Second
	throttler.recentCheckDormantDiff = int64(throttler.dormantPeriod / recentCheckRateLimiterInterval)
	// The periodic ticks must stay beyond every wait below and the test's deadline, so only the refresh that the
	// test requests can read the shard.
	throttler.inventoryRefreshInterval = 5 * time.Minute
	throttler.dormantInventoryRefreshInterval = 5 * time.Minute
	throttler.dormantCollectInterval = 5 * time.Minute
	tmClient, ok := throttler.overrideTmClient.(*fakeTMClient)
	require.True(t, ok)
	shardReads := func() int { return len(tmClient.AppNames()) }

	// onOperate runs f on the Operate goroutine, which owns the inventory.
	onOperate := func(ctx context.Context, f func()) bool {
		done := make(chan struct{})
		select {
		case throttler.serialFuncChan <- func() { f(); close(done) }:
			<-done
			return true
		case <-ctx.Done():
			return false
		}
	}
	// probesOf returns the inventory's current probes; a refresh replaces the map, and with it every probe.
	probesOf := func(ctx context.Context) base.Probes {
		var probes base.Probes
		onOperate(ctx, func() { probes = throttler.inventory.ClustersProbes })
		return probes
	}

	runThrottler(t, ctx, throttler, 2*time.Minute, func(t *testing.T, ctx context.Context) {
		require.Eventually(t, func() bool { return probesCount(ctx, throttler) == 3 }, 30*time.Second, 10*time.Millisecond,
			"the leader must probe the shard's tablets (see FakeTopoServer.GetTabletsByShard)")
		require.Eventually(t, throttler.isDormant, 30*time.Second, 50*time.Millisecond)
		require.Eventually(t, func() bool {
			unread := true
			onOperate(ctx, func() { unread = throttler.hasUnreadTablet() })
			return !unread
		}, 30*time.Second, 10*time.Millisecond, "every probed tablet must have been read")
		// A dormant leader starts no collect before the dormant tick, so once the reads that started before dormancy
		// are done, only the refresh below can read the shard.
		require.Eventually(t, func() bool {
			inProgress := false
			onOperate(ctx, func() {
				for _, probe := range throttler.inventory.ClustersProbes {
					if atomic.LoadInt64(&probe.QueryInProgress) != 0 {
						inProgress = true
					}
				}
			})
			return !inProgress
		}, 30*time.Second, 10*time.Millisecond, "the reads started before dormancy must finish")

		before := probesOf(ctx)
		reads := shardReads()
		onOperate(ctx, func() { throttler.refreshInventory(ctx) })
		require.Eventually(t, func() bool {
			after := probesOf(ctx)
			return len(after) == len(before) && after[throttler.tabletAliasString()] != before[throttler.tabletAliasString()]
		}, 30*time.Second, 10*time.Millisecond, "the refresh must have applied probes for the same tablets")
		assert.Never(t, func() bool { return shardReads() > reads }, time.Second, 10*time.Millisecond,
			"a refresh with every probed tablet already read must not read the shard")
		cancel()
	})
}

// addedTabletTopoServer adds a third replica to the fake shard once added is set.
type addedTabletTopoServer struct {
	FakeTopoServer
	added atomic.Bool
}

var addedTabletAlias = &topodatapb.TabletAlias{Cell: "fakezone3", Uid: 103}

func (ts *addedTabletTopoServer) GetTabletsByShard(ctx context.Context, keyspace, shard string) ([]*topo.TabletInfo, error) {
	tablets, err := ts.FakeTopoServer.GetTabletsByShard(ctx, keyspace, shard)
	if err != nil || !ts.added.Load() {
		return tablets, err
	}
	tablet, err := ts.GetTablet(ctx, addedTabletAlias)
	if err != nil {
		return nil, err
	}
	return append(tablets, tablet), nil
}

// A leader's refresh that adds a tablet to tablets already read must read the shard as soon as its probes are
// applied: one unread probed tablet is enough, the others having metrics must not hold the read back. With the
// collect and refresh ticks minutes away, only that read can bring the added tablet's metrics. Fails if
// hasUnreadTablet reports true only when every probed tablet is unread.
func TestShardReadOnLeaderRefreshThatAddsTablet(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	throttler := newTestThrottler()
	ts := &addedTabletTopoServer{}
	throttler.ts = ts
	throttler.dormantPeriod = time.Second
	throttler.recentCheckDormantDiff = int64(throttler.dormantPeriod / recentCheckRateLimiterInterval)
	// The periodic ticks must stay beyond every wait below and the test's deadline, so only the refresh that the
	// test requests can read the added tablet.
	throttler.inventoryRefreshInterval = 5 * time.Minute
	throttler.dormantInventoryRefreshInterval = 5 * time.Minute
	throttler.dormantCollectInterval = 5 * time.Minute
	addedAlias := topoproto.TabletAliasString(addedTabletAlias)

	// onOperate runs f on the Operate goroutine, which owns the inventory.
	onOperate := func(ctx context.Context, f func()) bool {
		done := make(chan struct{})
		select {
		case throttler.serialFuncChan <- func() { f(); close(done) }:
			<-done
			return true
		case <-ctx.Done():
			return false
		}
	}

	runThrottler(t, ctx, throttler, 2*time.Minute, func(t *testing.T, ctx context.Context) {
		require.Eventually(t, func() bool { return probesCount(ctx, throttler) == 3 }, 30*time.Second, 10*time.Millisecond,
			"the leader must probe the shard's tablets (see FakeTopoServer.GetTabletsByShard)")
		require.Eventually(t, throttler.isDormant, 30*time.Second, 50*time.Millisecond)
		require.Eventually(t, func() bool {
			unread := true
			onOperate(ctx, func() { unread = throttler.hasUnreadTablet() })
			return !unread
		}, 30*time.Second, 10*time.Millisecond, "the two replicas must have been read before the third is added")

		ts.added.Store(true)
		onOperate(ctx, func() { throttler.refreshInventory(ctx) })
		require.Eventually(t, func() bool { return probesCount(ctx, throttler) == 4 }, 30*time.Second, 10*time.Millisecond,
			"the refresh must probe the added tablet")
		assert.Eventually(t, func() bool {
			read := false
			onOperate(ctx, func() { _, read = throttler.inventory.TabletMetrics[addedAlias] })
			return read
		}, 30*time.Second, 10*time.Millisecond,
			"the added tablet must be read as soon as its probe is applied, not at the next collect tick")
		assert.True(t, throttler.isDormant(), "the read must not depend on the throttler being active")
		cancel()
	})
}

// A legacy threshold or custom query applied through the throttler config takes effect at once, not at the next
// inventory refresh, which a dormant throttler paces slowly.
func TestApplyThrottlerConfigLegacyThresholdWithoutRefresh(t *testing.T) {
	throttler := newTestThrottler()
	// Nothing has refreshed the inventory yet, so no effective threshold exists.
	_, ok := throttler.metricThresholds.Get("lag")
	require.False(t, ok)

	throttler.applyThrottlerConfig(t.Context(), &topodatapb.ThrottlerConfig{Enabled: false, Threshold: 7.5})
	assert.Equal(t, 7.5, throttler.GetMetricsThreshold())
	val, ok := throttler.metricThresholds.Get("lag")
	require.True(t, ok)
	assert.Equal(t, 7.5, val)

	// A custom query makes the custom metric the default one; its threshold must apply as promptly. Until then the
	// custom metric carries its registered default.
	before, ok := throttler.metricThresholds.Get("custom")
	require.True(t, ok)
	require.NotEqual(t, float64(20), before)
	throttler.applyThrottlerConfig(t.Context(), &topodatapb.ThrottlerConfig{Enabled: false, Threshold: 20, CustomQuery: "select 20"})
	assert.Equal(t, "select 20", throttler.GetCustomMetricsQuery())
	val, ok = throttler.metricThresholds.Get("custom")
	require.True(t, ok)
	assert.Equal(t, float64(20), val)
}

// Enable marks the throttler enabled before Operate creates the rate limiter that checks mark, and the query
// throttler's strategy checks the dedicated query throttler on a timer of its own, so its refresh can land in
// between when the query throttler is first enabled. A check there, or during any later Enable, must neither
// dereference a nil rate limiter nor race with Operate.
func TestCheckWhileEnabling(t *testing.T) {
	for range 20 {
		throttler := newTestThrottler()
		throttler.isOpen.Store(true)

		ctx, cancel := context.WithCancel(t.Context())
		checksDone := make(chan struct{})
		go func() {
			defer close(checksDone)
			for ctx.Err() == nil {
				throttler.Check(ctx, throttlerapp.TestingName.String(), nil, &CheckFlags{})
			}
		}()
		for range 3 {
			wg := throttler.Enable()
			require.NotNil(t, wg)
			throttler.Disable()
			wg.Wait()
		}
		cancel()
		<-checksDone
		throttler.isOpen.Store(false)
	}
}

// Before its first Operate, a throttler has no rate limiter to tell when it was last checked, and reports itself
// neither dormant nor recently checked.
func TestRecentCheckBeforeOperate(t *testing.T) {
	throttler := newTestThrottler()
	require.Nil(t, throttler.recentCheckRateLimiter.Load())
	assert.False(t, throttler.isDormant())
	assert.False(t, throttler.recentlyChecked())
}

// Enable marks the throttler enabled before Operate creates the rate limiter that checks mark. A check in between
// must not dereference the nil rate limiter.
func TestCheckBeforeOperate(t *testing.T) {
	throttler := newTestThrottler()
	throttler.isOpen.Store(true)
	throttler.isEnabled.Store(true)
	t.Cleanup(func() {
		throttler.isEnabled.Store(false)
		throttler.isOpen.Store(false)
	})

	assert.NotPanics(t, func() {
		throttler.Check(t.Context(), throttlerapp.TestingName.String(), nil, &CheckFlags{})
	})
}

// Disable doesn't wait for Operate to exit, so after a Disable and an Enable the old Operate can exit after the new
// one stored its rate limiter. The old Operate must stop its own rate limiter, whose goroutine leaks otherwise, and
// not the new one's: a stopped one reads as checked just now, forever, so the throttler would report itself recently
// checked and never go dormant.
func TestOperateStopsItsOwnRateLimiter(t *testing.T) {
	throttler := newTestThrottler()

	oldCtx, cancelOld := context.WithCancel(t.Context())
	oldWG := &sync.WaitGroup{}
	throttler.Operate(oldCtx, oldWG)
	oldRateLimiter := throttler.recentCheckRateLimiter.Load()

	ctx, cancel := context.WithCancel(t.Context())
	wg := &sync.WaitGroup{}
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})
	throttler.Operate(ctx, wg)

	cancelOld()
	oldWG.Wait()
	assert.False(t, throttler.recentlyChecked(), "nothing checked the throttler")
	// Stop marks a rate limiter as last used at MaxInt64, so its Diff is negative.
	assert.Negative(t, oldRateLimiter.Diff(), "the old Operate didn't stop its rate limiter")
}

// Disable doesn't wait for Operate to exit, so a Disable and an Enable in quick succession start an Operate while the
// previous one still runs. The new Operate must not run its loop until the previous one has exited: the loops share
// the throttler's channels and inventory, and the previous one's cleanup clears inventory.TabletMetrics, a plain map,
// which the new one writes to. An Operate that is cancelled while it waits, as on two Disables and Enables in a row,
// must keep waiting, or else the Operate after it overlaps the one before it.
func TestOperateWaitsForPreviousOperate(t *testing.T) {
	throttler := newTestThrottler()

	oldCtx, cancelOld := context.WithCancel(t.Context())
	oldWG := &sync.WaitGroup{}
	throttler.Operate(oldCtx, oldWG)
	// Hold the old Operate inside its loop, then cancel it, as Disable does.
	entered, release := make(chan struct{}), make(chan struct{})
	throttler.serialFuncChan <- func() {
		close(entered)
		<-release
	}
	<-entered
	cancelOld()

	// The next Operate is cancelled while it waits for the old one.
	middleCtx, cancelMiddle := context.WithCancel(t.Context())
	middleWG := &sync.WaitGroup{}
	throttler.Operate(middleCtx, middleWG)
	cancelMiddle()

	ctx, cancel := context.WithCancel(t.Context())
	wg := &sync.WaitGroup{}
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})
	throttler.Operate(ctx, wg)

	metrics := base.ThrottleMetrics{base.LagMetricName: {Name: base.LagMetricName, Scope: base.SelfScope, Alias: "cell1-101", Value: 1}}
	sendMetric := func() bool {
		select {
		case throttler.throttleMetricChan <- metrics:
			return true
		default:
			return false
		}
	}
	assert.Never(t, sendMetric, time.Second, 10*time.Millisecond, "no loop may take a metric while the old Operate still runs")

	close(release)
	oldWG.Wait()
	middleWG.Wait()
	assert.Eventually(t, sendMetric, 30*time.Second, 10*time.Millisecond, "the new Operate must run its loop once the ones before it have exited")
}

// The query throttler's strategy checks the dedicated query throttler only once per refresh interval, which can
// outlast an on-demand heartbeat lease. The dedicated query throttler on the primary must therefore keep renewing the
// lease even when nothing checks it, or the lag read on the next refresh includes the paused heartbeats. It must do
// so whatever metrics the rules use, or a lag rule added later reads the age of the last heartbeat as lag.
func TestQueryThrottlerRenewsHeartbeatLease(t *testing.T) {
	// A lease lasts at least MinimalOnDemandDuration. Renewing at least twice per shortest lease keeps it from
	// lapsing even when one renewal comes late.
	require.LessOrEqual(t, queryThrottlerHeartbeatLeaseInterval, heartbeat.MinimalOnDemandDuration/2)

	tcases := []struct {
		name    string
		metrics []string
	}{
		{name: "lag rule", metrics: []string{"loadavg", "shard/lag"}},
		{name: "no lag rule", metrics: []string{"loadavg", "threads_running"}},
	}
	for _, tcase := range tcases {
		t.Run(tcase.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			throttler := newTestThrottler()
			throttler.throttlerType = QueryTabletThrottler
			heartbeatWriter, ok := throttler.heartbeatWriter.(*FakeHeartbeatWriter)
			require.True(t, ok)

			runThrottler(t, ctx, throttler, time.Minute, func(t *testing.T, ctx context.Context) {
				defer cancel() // early termination
				throttler.applyThrottlerConfig(ctx, &topodatapb.ThrottlerConfig{
					Enabled: true,
					AppCheckedMetrics: map[string]*topodatapb.ThrottlerConfig_MetricNames{
						throttlerapp.QueryThrottlerName.String(): {Names: tcase.metrics},
					},
				})

				// Nothing checks the throttler, so every request from here on renews the lease by itself.
				requests := heartbeatWriter.Requests()
				assert.Eventually(t, func() bool {
					return heartbeatWriter.Requests() >= requests+2
				}, 30*time.Second, 100*time.Millisecond, "the dedicated query throttler must renew the heartbeat lease without being checked")
			})
		})
	}
}

// A promoted tablet's dedicated query throttler is already open, so it learns that its tablet is the primary only from
// its leader check, and renews the heartbeat lease only from then on. With the default heartbeat flags, the primary
// writes heartbeats only while a throttler renews the lease, so the dedicated query throttler checks every second,
// rather than every 5 seconds as the lag throttler still does, to keep the lag that a lag rule reads after a reparent
// short.
func TestQueryThrottlerLeaderCheckInterval(t *testing.T) {
	t.Run("intervals", func(t *testing.T) {
		env := tabletenv.NewEnv(vtenv.NewTestEnv(), tabletenv.NewDefaultConfig(), "LeaderCheckTest")
		lagThrottler := NewThrottler(env, nil, nil, &topodatapb.TabletAlias{}, nil, nil, DefaultTabletThrottler)
		assert.Equal(t, 5*time.Second, lagThrottler.leaderCheckInterval)
		queryThrottler := NewThrottler(env, nil, nil, &topodatapb.TabletAlias{}, nil, nil, QueryTabletThrottler)
		assert.Equal(t, time.Second, queryThrottler.leaderCheckInterval)
	})
	// Operate checks at the throttler's own interval, so with an interval of an hour, a promotion after Operate's first
	// check goes unseen for longer than the lag throttler's 5 seconds.
	t.Run("Operate checks at the interval", func(t *testing.T) {
		throttler := newTestThrottler()
		throttler.leaderCheckInterval = time.Hour
		var tabletType atomic.Int32
		tabletType.Store(int32(topodatapb.TabletType_REPLICA))
		// Nothing checks this throttler, so it never stimulates the primary, and only the leader check reads the tablet
		// type. The count goes up only after the read, so a promotion after it can't reach that same check.
		var leaderChecks atomic.Int64
		throttler.tabletTypeFunc = func() topodatapb.TabletType {
			read := topodatapb.TabletType(tabletType.Load())
			leaderChecks.Add(1)
			return read
		}
		throttler.isOpen.Store(true)
		wg := throttler.Enable()
		require.NotNil(t, wg)
		t.Cleanup(func() {
			throttler.Disable()
			wg.Wait()
			throttler.isOpen.Store(false)
		})

		require.Eventually(t, func() bool { return leaderChecks.Load() > 0 }, 30*time.Second, 10*time.Millisecond,
			"Operate checks once as it starts")
		tabletType.Store(int32(topodatapb.TabletType_PRIMARY))
		assert.Never(t, throttler.isLeader.Load, 6*time.Second, 50*time.Millisecond)
	})
}

// notRunningTMClient answers a throttler check as a tablet manager does when the throttler isn't running, for example
// on a tablet that isn't serving: OK, with only the "default" metric.
type notRunningTMClient struct {
	tmclient.TabletManagerClient
}

func (notRunningTMClient) CheckThrottler(context.Context, *topodatapb.Tablet, *tabletmanagerdatapb.CheckThrottlerRequest) (*tabletmanagerdatapb.CheckThrottlerResponse, error) {
	return &tabletmanagerdatapb.CheckThrottlerResponse{
		ResponseCode: tabletmanagerdatapb.CheckThrottlerResponseCode_OK,
		Metrics: map[string]*tabletmanagerdatapb.CheckThrottlerResponse_Metric{
			base.DefaultMetricName.String(): {ResponseCode: tabletmanagerdatapb.CheckThrottlerResponseCode_OK},
		},
	}, nil
}

// The dedicated query throttler on a primary leaves a replica whose own dedicated query throttler isn't running out of
// shard metrics, as it does a replica that it can't probe. Otherwise every shard metric reads as not collected yet,
// which the query throttler can't throttle on, so one replica that isn't serving would turn off every shard rule. The
// lag throttler still reads the replica's metrics as not collected yet.
func TestQueryThrottlerLeavesOutTabletsWhoseThrottlerIsNotRunning(t *testing.T) {
	probe := &base.Probe{
		Alias:  "cell1-101",
		Tablet: &topodatapb.Tablet{Alias: &topodatapb.TabletAlias{Cell: "cell1", Uid: 101}},
	}
	// shardMetrics probes the replica whose throttler isn't running and, if withLaggingReplica, adds a replica whose
	// every metric reads 30. Both are in the probes, and it stores the metrics as Operate does (storeTabletMetrics),
	// then returns every known metric aggregated over the shard.
	shardMetrics := func(t *testing.T, throttlerType ThrottlerType, withLaggingReplica bool) map[base.MetricName]base.MetricResult {
		throttler := newTestThrottler()
		throttler.throttlerType = throttlerType
		probes := base.NewProbes()
		for _, alias := range []string{probe.Alias, "cell1-102"} {
			probes[alias] = &base.Probe{Alias: alias}
		}
		require.NoError(t, throttler.updateClusterProbes(&base.ClusterProbes{TabletProbes: probes}))
		store := throttler.storeTabletMetrics
		store(throttler.generateTabletProbeFunction(base.ShardScope, probe)(t.Context(), notRunningTMClient{}))
		if withLaggingReplica {
			lagging := base.ThrottleMetrics{}
			for _, name := range base.KnownMetricNames {
				lagging[name] = &base.ThrottleMetric{Name: name, Scope: base.ShardScope, Alias: "cell1-102", Value: 30}
			}
			store(lagging)
		}
		require.NoError(t, throttler.aggregateMetrics())
		results := map[base.MetricName]base.MetricResult{}
		for _, name := range base.KnownMetricNames {
			results[name] = throttler.getAggregatedMetric(name.AggregatedName(base.ShardScope))
		}
		return results
	}

	t.Run("dedicated query throttler", func(t *testing.T) {
		for name, result := range shardMetrics(t, QueryTabletThrottler, true) {
			value, err := result.Get()
			if assert.NoError(t, err, name) {
				assert.Equal(t, 30.0, value, "%v: the lagging replica's value, without the replica whose throttler isn't running", name)
			}
		}
	})
	t.Run("dedicated query throttler, no other replica", func(t *testing.T) {
		for name, result := range shardMetrics(t, QueryTabletThrottler, false) {
			assert.Equal(t, base.NoHostsMetricResult, result, "%v: no replica left to read it from", name)
		}
	})
	t.Run("lag throttler", func(t *testing.T) {
		for name, result := range shardMetrics(t, DefaultTabletThrottler, true) {
			assert.Equal(t, base.NoMetricResultYet, result, name)
		}
	})
}

func TestChecks(t *testing.T) {
	ctx := t.Context() // for development, replace with	ctx := utils.LeakCheckContext(t)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	throttler := newTestThrottler()
	throttler.dormantPeriod = time.Minute

	tmClient, ok := throttler.overrideTmClient.(*fakeTMClient)
	require.True(t, ok)
	assert.Empty(t, tmClient.AppNames())

	validateAppNames := func(t *testing.T) {
		t.Run("app names", func(t *testing.T) {
			assert.NotEmpty(t, tmClient.AppNames())
			// The throttler here emulates a PRIMARY tablet, and therefore should probe the replicas using
			// the "vitess" app name.
			uniqueNames := map[string]int{}
			for _, appName := range tmClient.AppNames() {
				uniqueNames[appName]++
			}
			// PRIMARY throttler probes replicas with empty app name, which is then
			// interpreted as "vitess" name.
			_, ok := uniqueNames[""]
			assert.Truef(t, ok, "%+v", uniqueNames)
			assert.Lenf(t, uniqueNames, 1, "%+v", uniqueNames)
		})
	}

	runThrottler(t, ctx, throttler, time.Minute, func(t *testing.T, ctx context.Context) {
		defer cancel()
		throttlerConfig := &topodatapb.ThrottlerConfig{
			Enabled:           true,
			MetricThresholds:  map[string]float64{},
			AppCheckedMetrics: map[string]*topodatapb.ThrottlerConfig_MetricNames{},
		}

		t.Run("apply high thresholds", func(t *testing.T) {
			// We apply high thresholds because if a value exceeds a threshold, as is the case
			// designed in the original values (load average 2.718 > 1) then the check result is
			// an error and indicates the errored value. Which is something we already test in
			// TestApplyThrottlerConfigAppCheckedMetrics.
			// In this test, we specifically look for how "lag" is used as the default metric.
			// We this mute other metrics by setting their thresholds to be high.
			throttlerConfig.MetricThresholds["loadavg"] = 7777
			throttlerConfig.MetricThresholds["custom"] = 7778
			throttler.applyThrottlerConfig(ctx, throttlerConfig)
		})
		sleepTillThresholdApplies()

		assert.Equal(t, base.LagMetricName, throttler.metricNameUsedAsDefault())
		aggr := throttler.aggregatedMetricsSnapshot()
		assert.Lenf(t, aggr, 2*len(base.KnownMetricNames), "aggregated: %+v", aggr)            // "self" and "shard", per known metric
		assert.Equal(t, 2*len(base.KnownMetricNames), throttler.aggregatedMetrics.ItemCount()) // flushed upon Disable()

		validateAppNames(t)
		t.Run("checks, self scope", func(t *testing.T) {
			flags := &CheckFlags{
				Scope: base.SelfScope,
			}
			t.Run("implicit names", func(t *testing.T) {
				checkResult := throttler.Check(ctx, testAppName.String(), nil, flags)
				require.NotNil(t, checkResult)
				assert.Equal(t, 0.3, checkResult.Value) // self lag value
				assert.Equal(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, checkResult.ResponseCode)
				assert.Equal(t, testAppName.String(), checkResult.AppName)
				assert.Len(t, checkResult.Metrics, 1)
			})
			t.Run("explicit names", func(t *testing.T) {
				checkResult := throttler.Check(ctx, testAppName.String(), base.KnownMetricNames, flags)
				require.NotNil(t, checkResult)
				assert.Equal(t, 0.3, checkResult.Value, "unexpected result: %+v", checkResult) // self lag value
				if !assert.Equal(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, checkResult.ResponseCode, "unexpected result: %+v", checkResult) {
					for k, v := range checkResult.Metrics {
						t.Logf("%s: %+v", k, v)
					}
				}

				assert.Equal(t, testAppName.String(), checkResult.AppName)
				assert.Len(t, checkResult.Metrics, len(base.KnownMetricNames))

				assert.Equal(t, 0.3, checkResult.Metrics[base.LagMetricName.String()].Value)                     // self lag value, because flags.Scope is set
				assert.EqualValues(t, 26, checkResult.Metrics[base.ThreadsRunningMetricName.String()].Value)     // self value, because flags.Scope is set
				assert.EqualValues(t, 17, checkResult.Metrics[base.CustomMetricName.String()].Value)             // self value, because flags.Scope is set
				assert.Equal(t, 2.718, checkResult.Metrics[base.LoadAvgMetricName.String()].Value)               // self value, because flags.Scope is set
				assert.EqualValues(t, 5, checkResult.Metrics[base.HistoryListLengthMetricName.String()].Value)   // self value, because flags.Scope is set
				assert.Equal(t, 0.3311, checkResult.Metrics[base.MysqldLoadAvgMetricName.String()].Value)        // self value, because flags.Scope is set
				assert.Equal(t, 0.85, checkResult.Metrics[base.MysqldDatadirUsedRatioMetricName.String()].Value) // self value, because flags.Scope is set
				for _, metric := range checkResult.Metrics {
					assert.Equal(t, base.SelfScope.String(), metric.Scope)
				}
			})
		})
		t.Run("checks, self scope, vitess app", func(t *testing.T) {
			// "vitess" app always checks all known metrics.
			flags := &CheckFlags{
				// scope not important for this test
			}
			t.Run("implicit names, always all known", func(t *testing.T) {
				checkResult := throttler.Check(ctx, throttlerapp.VitessName.String(), nil, flags)
				// "vitess" app always checks all known metrics:
				assert.Equal(t, throttlerapp.VitessName.String(), checkResult.AppName)
				assert.Len(t, checkResult.Metrics, len(base.KnownMetricNames))
			})
			t.Run("explicit names, irrelevant, always all known", func(t *testing.T) {
				metricNames := base.MetricNames{
					base.MetricName("self/threads_running"),
					base.MetricName("custom"),
				}

				checkResult := throttler.Check(ctx, throttlerapp.VitessName.String(), metricNames, flags)
				require.NotNil(t, checkResult)
				assert.Equal(t, throttlerapp.VitessName.String(), checkResult.AppName)
				assert.Len(t, checkResult.Metrics, len(base.KnownMetricNames))
			})
		})

		t.Run("checks, shard scope", func(t *testing.T) {
			flags := &CheckFlags{
				Scope: base.ShardScope,
			}
			t.Run("implicit names", func(t *testing.T) {
				checkResult := throttler.Check(ctx, testAppName.String(), nil, flags)
				require.NotNil(t, checkResult)
				assert.Equal(t, 0.9, checkResult.Value) // shard lag value
				assert.NotEqual(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, checkResult.ResponseCode)
				require.ErrorIs(t, checkResult.Error, base.ErrThresholdExceeded)
				assert.Equal(t, testAppName.String(), checkResult.AppName)
				assert.Len(t, checkResult.Metrics, 1)
			})
			t.Run("explicit names", func(t *testing.T) {
				checkResult := throttler.Check(ctx, testAppName.String(), base.KnownMetricNames, flags)
				require.NotNil(t, checkResult)
				assert.Equal(t, 0.9, checkResult.Value) // shard lag value
				assert.NotEqual(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, checkResult.ResponseCode)
				require.ErrorIs(t, checkResult.Error, base.ErrThresholdExceeded)
				assert.Equal(t, testAppName.String(), checkResult.AppName)
				assert.Len(t, checkResult.Metrics, len(base.KnownMetricNames))

				assert.Equal(t, 0.9, checkResult.Metrics[base.LagMetricName.String()].Value)                     // shard lag value, because flags.Scope is set
				assert.EqualValues(t, 26, checkResult.Metrics[base.ThreadsRunningMetricName.String()].Value)     // shard value, because flags.Scope is set
				assert.EqualValues(t, 17, checkResult.Metrics[base.CustomMetricName.String()].Value)             // shard value, because flags.Scope is set
				assert.Equal(t, 5.1, checkResult.Metrics[base.LoadAvgMetricName.String()].Value)                 // shard value, because flags.Scope is set
				assert.EqualValues(t, 6, checkResult.Metrics[base.HistoryListLengthMetricName.String()].Value)   // shard value, because flags.Scope is set
				assert.Equal(t, 0.3311, checkResult.Metrics[base.MysqldLoadAvgMetricName.String()].Value)        // shard value, because flags.Scope is set
				assert.Equal(t, 0.87, checkResult.Metrics[base.MysqldDatadirUsedRatioMetricName.String()].Value) // shard value, because flags.Scope is set
				for _, metric := range checkResult.Metrics {
					assert.Equal(t, base.ShardScope.String(), metric.Scope)
				}
			})
		})
		t.Run("checks, undefined scope", func(t *testing.T) {
			flags := &CheckFlags{
				// Leaving scope undefined, so that each metrics picks its own scope
			}
			t.Run("implicit names", func(t *testing.T) {
				checkResult := throttler.Check(ctx, testAppName.String(), nil, flags)
				require.NotNil(t, checkResult)
				assert.Equal(t, 0.9, checkResult.Value) // shard lag value
				assert.NotEqual(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, checkResult.ResponseCode)
				require.ErrorIs(t, checkResult.Error, base.ErrThresholdExceeded)
				assert.Len(t, checkResult.Metrics, 1)
			})
			t.Run("explicit names", func(t *testing.T) {
				checkResult := throttler.Check(ctx, testAppName.String(), base.KnownMetricNames, flags)
				require.NotNil(t, checkResult)
				assert.Equal(t, 0.9, checkResult.Value) // shard lag value
				assert.NotEqual(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, checkResult.ResponseCode)
				require.ErrorIs(t, checkResult.Error, base.ErrThresholdExceeded)
				assert.Len(t, checkResult.Metrics, len(base.KnownMetricNames))

				assert.Equal(t, 0.9, checkResult.Metrics[base.LagMetricName.String()].Value)                     // shard lag value, because "shard" is the default scope for lag
				assert.EqualValues(t, 26, checkResult.Metrics[base.ThreadsRunningMetricName.String()].Value)     // self value, because "self" is the default scope for threads_running
				assert.EqualValues(t, 17, checkResult.Metrics[base.CustomMetricName.String()].Value)             // self value, because "self" is the default scope for custom
				assert.Equal(t, 2.718, checkResult.Metrics[base.LoadAvgMetricName.String()].Value)               // self value, because "self" is the default scope for loadavg
				assert.EqualValues(t, 5, checkResult.Metrics[base.HistoryListLengthMetricName.String()].Value)   // self value, because "self" is the default scope for loadavg
				assert.Equal(t, 0.3311, checkResult.Metrics[base.MysqldLoadAvgMetricName.String()].Value)        // self value, because "self" is the default scope for loadavg
				assert.Equal(t, 0.85, checkResult.Metrics[base.MysqldDatadirUsedRatioMetricName.String()].Value) // self value, because "self" is the default scope for loadavg
				assert.Equal(t, base.ShardScope.String(), checkResult.Metrics[base.LagMetricName.String()].Scope)
				assert.Equal(t, base.SelfScope.String(), checkResult.Metrics[base.ThreadsRunningMetricName.String()].Scope)
				assert.Equal(t, base.SelfScope.String(), checkResult.Metrics[base.CustomMetricName.String()].Scope)
				assert.Equal(t, base.SelfScope.String(), checkResult.Metrics[base.LoadAvgMetricName.String()].Scope)
				assert.Equal(t, base.SelfScope.String(), checkResult.Metrics[base.MysqldLoadAvgMetricName.String()].Scope)
				assert.Equal(t, base.SelfScope.String(), checkResult.Metrics[base.MysqldDatadirUsedRatioMetricName.String()].Scope)
			})
		})
		t.Run("checks, defined scope masks explicit scope metrics", func(t *testing.T) {
			flags := &CheckFlags{
				Scope: base.ShardScope,
			}
			t.Run("explicit names", func(t *testing.T) {
				metricNames := base.MetricNames{
					base.MetricName("self/lag"),
					base.MetricName("self/threads_running"),
					base.MetricName("custom"),
					base.MetricName("shard/loadavg"),
					base.MetricName("shard/mysqld-loadavg"),
					base.MetricName("self/history_list_length"),
					base.MetricName("self/mysqld-datadir-used-ratio"),
					base.MetricName("default"),
				}
				checkResult := throttler.Check(ctx, testAppName.String(), metricNames, flags)

				require.NotNil(t, checkResult)
				assert.Equal(t, 0.9, checkResult.Value) // shard lag value
				assert.NotEqual(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, checkResult.ResponseCode)
				require.ErrorIs(t, checkResult.Error, base.ErrThresholdExceeded)
				assert.Len(t, checkResult.Metrics, len(metricNames))

				assert.Equal(t, 0.9, checkResult.Metrics[base.LagMetricName.String()].Value)                     // shard lag value, even though scope name is in metric name
				assert.EqualValues(t, 26, checkResult.Metrics[base.ThreadsRunningMetricName.String()].Value)     // shard value, even though scope name is in metric name
				assert.EqualValues(t, 17, checkResult.Metrics[base.CustomMetricName.String()].Value)             // shard value because flags.Scope is set
				assert.Equal(t, 5.1, checkResult.Metrics[base.LoadAvgMetricName.String()].Value)                 // shard value, not because scope name is in metric name but because flags.Scope is set
				assert.EqualValues(t, 6, checkResult.Metrics[base.HistoryListLengthMetricName.String()].Value)   // shard value, even though scope name is in metric name
				assert.Equal(t, 0.3311, checkResult.Metrics[base.MysqldLoadAvgMetricName.String()].Value)        // shard value, not because scope name is in metric name but because flags.Scope is set
				assert.Equal(t, 0.87, checkResult.Metrics[base.MysqldDatadirUsedRatioMetricName.String()].Value) // shard value, even though scope name is in metric name
				for _, metric := range checkResult.Metrics {
					assert.Equal(t, base.ShardScope.String(), metric.Scope)
				}
			})
		})
		t.Run("checks, undefined scope and explicit scope metrics", func(t *testing.T) {
			flags := &CheckFlags{
				// Leaving scope undefined
			}
			t.Run("explicit names", func(t *testing.T) {
				metricNames := base.MetricNames{
					base.MetricName("self/lag"),
					base.MetricName("self/threads_running"),
					base.MetricName("custom"),
					base.MetricName("shard/loadavg"),
				}
				checkResult := throttler.Check(ctx, testAppName.String(), metricNames, flags)
				require.NotNil(t, checkResult)
				assert.Equal(t, 0.3, checkResult.Value) // explicitly set self lag value
				assert.Equal(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, checkResult.ResponseCode)
				assert.Len(t, checkResult.Metrics, len(metricNames))

				assert.Equal(t, 0.3, checkResult.Metrics[base.LagMetricName.String()].Value)                 // self lag value, because scope name is in metric name
				assert.EqualValues(t, 26, checkResult.Metrics[base.ThreadsRunningMetricName.String()].Value) // self value, because scope name is in metric name
				assert.EqualValues(t, 17, checkResult.Metrics[base.CustomMetricName.String()].Value)         // self value, because that's the default...
				assert.Equal(t, 5.1, checkResult.Metrics[base.LoadAvgMetricName.String()].Value)             // shard value, because scope name is in metric name
				assert.Equal(t, base.SelfScope.String(), checkResult.Metrics[base.LagMetricName.String()].Scope)
				assert.Equal(t, base.SelfScope.String(), checkResult.Metrics[base.ThreadsRunningMetricName.String()].Scope)
				assert.Equal(t, base.SelfScope.String(), checkResult.Metrics[base.CustomMetricName.String()].Scope)
				assert.Equal(t, base.ShardScope.String(), checkResult.Metrics[base.LoadAvgMetricName.String()].Scope)
			})
		})
		// done
	})
}

func TestReplica(t *testing.T) {
	ctx := t.Context() // for development, replace with	ctx := utils.LeakCheckContext(t)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	throttler := newTestThrottler()
	throttler.dormantPeriod = time.Minute
	var tabletType atomic.Int32
	tabletType.Store(int32(topodatapb.TabletType_REPLICA))
	throttler.tabletTypeFunc = func() topodatapb.TabletType { return topodatapb.TabletType(tabletType.Load()) }

	tmClient, ok := throttler.overrideTmClient.(*fakeTMClient)
	require.True(t, ok)
	assert.Empty(t, tmClient.AppNames())
	{
		_, ok := throttler.recentApps.Get(throttlerapp.VitessName.String())
		assert.False(t, ok)
	}
	runThrottler(t, ctx, throttler, time.Minute, func(t *testing.T, ctx context.Context) {
		assert.Empty(t, tmClient.AppNames())
		flags := &CheckFlags{
			Scope: base.SelfScope,
		}
		{
			checkResult := throttler.Check(ctx, throttlerapp.VitessName.String(), nil, flags)
			assert.NotNil(t, checkResult)
			assert.False(t, checkResult.RecentlyChecked) // "vitess" app does not mark the throttler as recently checked
			assert.False(t, throttler.recentlyChecked()) // "vitess" app does not mark the throttler as recently checked
			{
				_, ok := throttler.recentApps.Get(throttlerapp.VitessName.String())
				assert.True(t, ok)
			}
		}
		go func() {
			defer cancel() // early termination
			t.Run("checks", func(t *testing.T) {
				select {
				case <-ctx.Done():
					assert.Fail(t, "context expired before testing completed")
					return
				case <-time.After(time.Second):
					assert.Empty(t, tmClient.AppNames())
				}
				t.Run("validate stimulator", func(t *testing.T) {
					checkResult := throttler.Check(ctx, throttlerapp.OnlineDDLName.String(), nil, flags)
					if !assert.NotNil(t, checkResult) {
						return
					}
					assert.Equal(t, 0.3, checkResult.Value) // self lag value
					assert.Equal(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, checkResult.ResponseCode)
					assert.Len(t, checkResult.Metrics, 1)
					select {
					case <-ctx.Done():
						assert.Fail(t, "context expired before testing completed")
						return
					case <-time.After(time.Second):
						appNames := tmClient.AppNames()
						// The replica reports to the primary that it had been checked, by issuing a CheckThrottler
						// on the primary using the ThrottlerStimulatorName app.
						assert.Equal(t, []string{throttlerapp.ThrottlerStimulatorName.String()}, appNames)
					}
				})
				t.Run("validate stimulator", func(t *testing.T) {
					{
						checkResult := throttler.Check(ctx, throttlerapp.OnlineDDLName.String(), nil, flags)
						if !assert.NotNil(t, checkResult) {
							return
						}
						assert.Equal(t, 0.3, checkResult.Value) // self lag value
						assert.Equal(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, checkResult.ResponseCode)
						assert.Len(t, checkResult.Metrics, 1)
						assert.True(t, checkResult.RecentlyChecked)
						assert.True(t, throttler.recentlyChecked())
						{
							recentApp, ok := throttler.recentAppsSnapshot()[throttlerapp.OnlineDDLName.String()]
							if !assert.True(t, ok) {
								return
							}
							assert.Equal(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, recentApp.ResponseCode)
						}
					}
					{
						{
							_, ok := throttler.recentApps.Get(throttlerapp.VitessName.String())
							assert.True(t, ok)
						}
						checkResult := throttler.Check(ctx, throttlerapp.VitessName.String(), nil, flags)
						assert.True(t, checkResult.RecentlyChecked) // due to previous "online-ddl" check
						assert.True(t, throttler.recentlyChecked()) // due to previous "online-ddl" check
						{
							_, ok := throttler.recentAppsSnapshot()[throttlerapp.VitessName.String()]
							assert.True(t, ok)
						}
					}
					select {
					case <-ctx.Done():
						assert.Fail(t, "context expired before testing completed")
						return
					case <-time.After(time.Second):
						// Due to stimulation rate limiting, we shouldn't see a 2nd CheckThrottler request.
						appNames := tmClient.AppNames()
						assert.Equal(t, []string{throttlerapp.ThrottlerStimulatorName.String()}, appNames)
					}
				})
				t.Run("validate multi-metric results", func(t *testing.T) {
					checkResult := throttler.Check(ctx, throttlerapp.VitessName.String(), nil, flags)
					if !assert.NotNil(t, checkResult) {
						return
					}
					// loadavg value exceeds threshold. This will show up in the check result as an error.
					assert.Equal(t, 2.718, checkResult.Value, "unexpected result: %+v", checkResult) // self lag value
					assert.NotEqual(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, checkResult.ResponseCode, "unexpected result: %+v", checkResult)
					assert.Len(t, checkResult.Metrics, len(base.KnownMetricNames))
				})
			})

			t.Run("metrics", func(t *testing.T) {
				// See which metrics are available
				checkResult := throttler.Check(ctx, throttlerapp.VitessName.String(), base.KnownMetricNames, flags)
				if !assert.NotNil(t, checkResult) {
					return
				}
				assert.Len(t, checkResult.Metrics, len(base.KnownMetricNames))

				for metricName, metricResult := range checkResult.Metrics {
					val := metricResult.Value
					threshold := metricResult.Threshold
					scope := base.SelfScope
					switch base.MetricName(metricName) {
					case base.DefaultMetricName:
						require.NoError(t, metricResult.Error, "metricName=%v, value=%v, threshold=%v", metricName, metricResult.Value, metricResult.Threshold)
						assert.Equalf(t, float64(0.3), val, "scope=%v, metricName=%v", scope, metricName) // same value as "lag"
						assert.Equalf(t, float64(0.75), threshold, "scope=%v, metricName=%v", scope, metricName)
					case base.LagMetricName:
						require.NoError(t, metricResult.Error, "metricName=%v, value=%v, threshold=%v", metricName, metricResult.Value, metricResult.Threshold)
						assert.Equalf(t, float64(0.3), val, "scope=%v, metricName=%v", scope, metricName)
						assert.Equalf(t, float64(0.75), threshold, "scope=%v, metricName=%v", scope, metricName) // default threshold
					case base.ThreadsRunningMetricName:
						require.NoError(t, metricResult.Error, "metricName=%v, value=%v, threshold=%v", metricName, metricResult.Value, metricResult.Threshold)
						assert.Equalf(t, float64(26), val, "scope=%v, metricName=%v", scope, metricName)
						assert.Equalf(t, float64(100), threshold, "scope=%v, metricName=%v", scope, metricName)
					case base.CustomMetricName:
						require.ErrorIs(t, metricResult.Error, base.ErrThresholdExceeded)
						assert.Equalf(t, float64(0), threshold, "scope=%v, metricName=%v", scope, metricName)
					case base.LoadAvgMetricName:
						require.ErrorIs(t, metricResult.Error, base.ErrThresholdExceeded)
						assert.Equalf(t, float64(1), threshold, "scope=%v, metricName=%v", scope, metricName)
					}
				}
			})
			t.Run("metrics not named", func(t *testing.T) {
				checkResult := throttler.Check(ctx, testAppName.String(), nil, flags)
				if !assert.NotNil(t, checkResult) {
					return
				}
				assert.Len(t, checkResult.Metrics, 1)
				for metricName, metricResult := range checkResult.Metrics {
					assert.Equal(t, base.LagMetricName, throttler.metricNameUsedAsDefault())
					assert.Equal(t, base.LagMetricName.String(), metricName)
					val := metricResult.Value
					threshold := metricResult.Threshold
					scope := base.SelfScope

					require.NoError(t, metricResult.Error, "metricName=%v, value=%v, threshold=%v", metricName, metricResult.Value, metricResult.Threshold)
					assert.Equalf(t, float64(0.3), val, "scope=%v, metricName=%v", scope, metricName)
					assert.Equalf(t, float64(0.75), threshold, "scope=%v, metricName=%v", scope, metricName) // default threshold
				}
			})
			t.Run("metrics names mapped", func(t *testing.T) {
				throttler.appCheckedMetrics.Set(testAppName.String(), base.MetricNames{base.LoadAvgMetricName, base.LagMetricName, base.ThreadsRunningMetricName}, cache.DefaultExpiration)
				defer throttler.appCheckedMetrics.Delete(testAppName.String())
				checkResult := throttler.Check(ctx, testAppName.String(), nil, flags)
				if !assert.NotNil(t, checkResult) {
					return
				}
				assert.Len(t, checkResult.Metrics, 3)
			})
			t.Run("client, OK", func(t *testing.T) {
				client := NewBackgroundClient(throttler, throttlerapp.TestingName, base.UndefinedScope)
				_, checkOK := client.ThrottleCheckOK(ctx, "")
				assert.True(t, checkOK)
			})
			t.Run("client, metrics names mapped, OK", func(t *testing.T) {
				// Specified metrics do not exceed threshold, therefore overall result should be OK.
				throttler.appCheckedMetrics.Set(throttlerapp.TestingName.String(), base.MetricNames{base.LagMetricName, base.ThreadsRunningMetricName}, cache.DefaultExpiration)
				defer throttler.appCheckedMetrics.Delete(throttlerapp.TestingName.String())
				client := NewBackgroundClient(throttler, throttlerapp.TestingName, base.UndefinedScope)
				_, checkOK := client.ThrottleCheckOK(ctx, "")
				assert.True(t, checkOK)
			})
			t.Run("client, metrics names mapped, not OK", func(t *testing.T) {
				// LoadAvgMetricName metric exceeds threshold, therefore overall check should be in error.
				throttler.appCheckedMetrics.Set(throttlerapp.TestingName.String(), base.MetricNames{base.LagMetricName, base.LoadAvgMetricName, base.ThreadsRunningMetricName}, cache.DefaultExpiration)
				defer throttler.appCheckedMetrics.Delete(throttlerapp.TestingName.String())
				client := NewBackgroundClient(throttler, throttlerapp.TestingName, base.UndefinedScope)
				checkResult, checkOK := client.ThrottleCheckOK(ctx, "")
				assert.False(t, checkOK)
				assert.NotNil(t, checkResult)
				assert.Contains(t, checkResult.Summary(), testAppName.String()+" is denied access due to")
			})

			t.Run("custom query, metrics", func(t *testing.T) {
				// For v20 backwards compatibility, we also report the standard metric/value in CheckResult:
				checkResult := throttler.Check(ctx, testAppName.String(), nil, flags)
				require.NoError(t, checkResult.Error, "value=%v, threshold=%v", checkResult.Value, checkResult.Threshold)
				assert.Equal(t, float64(0.3), checkResult.Value)
				// Change custom threshold
				throttler.MetricsThreshold.Store(math.Float64bits(0.1))
				<-runSerialFunction(t, ctx, throttler, func(ctx context.Context) {
					throttler.refreshInventory(ctx)
				})
				checkResult = throttler.Check(ctx, testAppName.String(), base.KnownMetricNames, flags)
				if !assert.NotNil(t, checkResult) {
					return
				}
				assert.Len(t, checkResult.Metrics, len(base.KnownMetricNames))

				assert.Equal(t, base.LagMetricName, throttler.metricNameUsedAsDefault())

				for metricName, metricResult := range checkResult.Metrics {
					switch base.MetricName(metricName) {
					case base.CustomMetricName,
						base.LagMetricName, // Lag metrics affected by the new low threshold
						base.LoadAvgMetricName,
						base.DefaultMetricName:
						require.Error(t, metricResult.Error, "metricName=%v, value=%v, threshold=%v", metricName, metricResult.Value, metricResult.Threshold)
						require.ErrorIs(t, metricResult.Error, base.ErrThresholdExceeded)
					case base.ThreadsRunningMetricName,
						base.HistoryListLengthMetricName,
						base.MysqldLoadAvgMetricName,
						base.MysqldDatadirUsedRatioMetricName:
						require.NoError(t, metricResult.Error, "metricName=%v, value=%v, threshold=%v", metricName, metricResult.Value, metricResult.Threshold)
					default:
						assert.Fail(t, "unexpected metric", "name=%v", metricName)
					}
				}
			})
			t.Run("client, not OK", func(t *testing.T) {
				client := NewBackgroundClient(throttler, throttlerapp.TestingName, base.SelfScope)
				checkResult, checkOK := client.ThrottleCheckOK(ctx, "")
				assert.False(t, checkOK)
				assert.NotNil(t, checkResult)
				assert.Contains(t, checkResult.Summary(), testAppName.String()+" is denied access due to")
			})

			t.Run("RDONLY tablet stimulates the primary every half of the shortest lease", func(t *testing.T) {
				// The REPLICA above stimulated the primary once, and a REPLICA would not again within dormantPeriod.
				// The primary does not probe RDONLY tablets, so while one is checked it renews the lease itself.
				tabletType.Store(int32(topodatapb.TabletType_RDONLY))
				before := len(tmClient.AppNames())
				assert.Eventually(t, func() bool {
					throttler.Check(ctx, throttlerapp.VStreamerName.String(), nil, flags)
					return len(tmClient.AppNames()) >= before+2
				}, 30*time.Second, 200*time.Millisecond)
				for _, appName := range tmClient.AppNames() {
					assert.Equal(t, throttlerapp.ThrottlerStimulatorName.String(), appName)
				}
			})
		}()
	})
}

// stimulateTopoServer serves a single shard record and a set of tablet records, and counts reads.
type stimulateTopoServer struct {
	FakeTopoServer
	primaryAlias *topodatapb.TabletAlias
	tabletTypes  map[uint32]topodatapb.TabletType
	shardErr     error
	tabletErr    error

	shardReads  int
	tabletReads []*topodatapb.TabletAlias
	listReads   int
}

func (ts *stimulateTopoServer) GetShard(ctx context.Context, keyspace, shard string) (*topo.ShardInfo, error) {
	ts.shardReads++
	if ts.shardErr != nil {
		return nil, ts.shardErr
	}
	return topo.NewShardInfo(keyspace, shard, &topodatapb.Shard{PrimaryAlias: ts.primaryAlias}, nil), nil
}

func (ts *stimulateTopoServer) GetTablet(ctx context.Context, alias *topodatapb.TabletAlias) (*topo.TabletInfo, error) {
	ts.tabletReads = append(ts.tabletReads, alias)
	if ts.tabletErr != nil {
		return nil, ts.tabletErr
	}
	return &topo.TabletInfo{Tablet: &topodatapb.Tablet{Alias: alias, Type: ts.tabletTypes[alias.Uid]}}, nil
}

func (ts *stimulateTopoServer) GetTabletsByShard(ctx context.Context, keyspace, shard string) ([]*topo.TabletInfo, error) {
	ts.listReads++
	return ts.FakeTopoServer.GetTabletsByShard(ctx, keyspace, shard)
}

// stimulateTMClient records which tablets were sent a CheckThrottler request, and the requests.
type stimulateTMClient struct {
	tmclient.TabletManagerClient
	checked  []*topodatapb.Tablet
	requests []*tabletmanagerdatapb.CheckThrottlerRequest
	checkErr error
}

func (c *stimulateTMClient) CheckThrottler(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.CheckThrottlerRequest) (*tabletmanagerdatapb.CheckThrottlerResponse, error) {
	c.checked = append(c.checked, tablet)
	c.requests = append(c.requests, req)
	if c.checkErr != nil {
		return nil, c.checkErr
	}
	return &tabletmanagerdatapb.CheckThrottlerResponse{}, nil
}

// TestStimulatePrimaryThrottler verifies that a replica finds the primary to stimulate from the shard record
// with one shard read and at most one tablet read, never walking the shard, and that it skips the round when
// there is no primary or the tablet record does not say PRIMARY, and returns topo and RPC errors. A primary that
// answered is reused for the next stimulation without reading the topo again; any other outcome is not.
// It also verifies how often each tablet type stimulates the primary.
func TestStimulatePrimaryThrottler(t *testing.T) {
	primary := &topodatapb.TabletAlias{Cell: "fakezone1", Uid: 101}
	errShard := errors.New("topo unavailable")
	errTablet := errors.New("tablet record unavailable")
	errCheck := errors.New("primary unreachable")

	tcases := []struct {
		name         string
		primaryAlias *topodatapb.TabletAlias
		tabletTypes  map[uint32]topodatapb.TabletType
		shardErr     error
		tabletErr    error
		checkErr     error
		expectErr    error
		expectReads  int
		expectTarget *topodatapb.TabletAlias
	}{
		{
			name:         "stimulates the primary named by the shard record",
			primaryAlias: primary,
			tabletTypes:  map[uint32]topodatapb.TabletType{101: topodatapb.TabletType_PRIMARY},
			expectReads:  1,
			expectTarget: primary,
		},
		{
			name:        "no primary in the shard record",
			expectReads: 0,
		},
		{
			name:         "shard record names a tablet that is no longer primary",
			primaryAlias: primary,
			tabletTypes:  map[uint32]topodatapb.TabletType{101: topodatapb.TabletType_REPLICA},
			expectReads:  1,
		},
		{
			name:      "shard read fails",
			shardErr:  errShard,
			expectErr: errShard,
		},
		{
			name:         "primary tablet read fails",
			primaryAlias: primary,
			tabletErr:    errTablet,
			expectErr:    errTablet,
			expectReads:  1,
		},
		{
			name:         "check on the primary fails",
			primaryAlias: primary,
			tabletTypes:  map[uint32]topodatapb.TabletType{101: topodatapb.TabletType_PRIMARY},
			checkErr:     errCheck,
			expectErr:    errCheck,
			expectReads:  1,
			expectTarget: primary,
		},
	}
	for _, tcase := range tcases {
		t.Run(tcase.name, func(t *testing.T) {
			ts := &stimulateTopoServer{
				primaryAlias: tcase.primaryAlias,
				tabletTypes:  tcase.tabletTypes,
				shardErr:     tcase.shardErr,
				tabletErr:    tcase.tabletErr,
			}
			tmClient := &stimulateTMClient{checkErr: tcase.checkErr}
			throttler := &Throttler{
				keyspace:       "ks",
				shard:          "-80",
				ts:             ts,
				dormantPeriod:  time.Minute,
				tabletTypeFunc: func() topodatapb.TabletType { return topodatapb.TabletType_REPLICA },
			}

			err := throttler.stimulatePrimaryThrottler(t.Context(), tmClient)
			if tcase.expectErr != nil {
				require.ErrorIs(t, err, tcase.expectErr)
			} else {
				require.NoError(t, err)
			}

			// One shard read and at most one tablet read; never a walk of the whole shard.
			assert.Equal(t, 1, ts.shardReads)
			assert.Zero(t, ts.listReads)
			assert.Len(t, ts.tabletReads, tcase.expectReads)
			if tcase.expectTarget == nil {
				assert.Empty(t, tmClient.checked)
				// Nothing was cached, so a second stimulation reads the shard record again.
				_ = throttler.stimulatePrimaryThrottler(t.Context(), tmClient)
				assert.Equal(t, 2, ts.shardReads)
				assert.Empty(t, tmClient.checked)
				return
			}
			require.Len(t, tmClient.checked, 1)
			assert.Equal(t, topoproto.TabletAliasString(tcase.expectTarget), topoproto.TabletAliasString(tmClient.checked[0].Alias))

			// A second stimulation reuses the primary only if the first one reached it.
			_ = throttler.stimulatePrimaryThrottler(t.Context(), tmClient)
			if tcase.checkErr == nil {
				assert.Equal(t, 1, ts.shardReads, "the primary that answered should be reused")
			} else {
				assert.Equal(t, 2, ts.shardReads, "a primary that failed the check should be read again")
			}
			require.Len(t, tmClient.checked, 2)
			assert.Equal(t, topoproto.TabletAliasString(tcase.expectTarget), topoproto.TabletAliasString(tmClient.checked[1].Alias))

			// A cached primary older than cachedPrimaryTTL is read again.
			throttler.cachedPrimary.Store(&cachedPrimaryTablet{tablet: tmClient.checked[0], readAt: time.Now().Add(-cachedPrimaryTTL)})
			reads := ts.shardReads
			_ = throttler.stimulatePrimaryThrottler(t.Context(), tmClient)
			assert.Equal(t, reads+1, ts.shardReads)
		})
	}

	t.Run("stimulation interval", func(t *testing.T) {
		intervalCases := []struct {
			name       string
			tabletType topodatapb.TabletType
			listed     bool
			expect     time.Duration
		}{
			{name: "primary", tabletType: topodatapb.TabletType_PRIMARY, expect: time.Minute},
			{name: "replica, which the primary probes", tabletType: topodatapb.TabletType_REPLICA, expect: time.Minute},
			{name: "rdonly", tabletType: topodatapb.TabletType_RDONLY, expect: 2 * time.Second},
			{name: "spare", tabletType: topodatapb.TabletType_SPARE, expect: 2 * time.Second},
			{name: "rdonly listed in --throttle-tablet-types", tabletType: topodatapb.TabletType_RDONLY, listed: true, expect: time.Minute},
		}
		for _, tcase := range intervalCases {
			t.Run(tcase.name, func(t *testing.T) {
				throttler := &Throttler{
					dormantPeriod:  time.Minute,
					tabletTypeFunc: func() topodatapb.TabletType { return tcase.tabletType },
				}
				throttler.initThrottleTabletTypes()
				if tcase.listed {
					throttler.throttleTabletTypesMap[tcase.tabletType] = true
				}
				assert.Equal(t, tcase.expect, throttler.primaryStimulationInterval())
			})
		}
	})
}

// Both requests a throttler sends to another tablet, the stimulation of the primary and the
// shard probe, name the sender's throttler type. Otherwise the dedicated query throttler would
// wake, and read its shard metrics from, the other tablet's lag throttler.
func TestThrottlerRequestsCarryThrottlerType(t *testing.T) {
	primary := &topodatapb.TabletAlias{Cell: "fakezone1", Uid: 101}
	for _, throttlerType := range []ThrottlerType{DefaultTabletThrottler, QueryTabletThrottler} {
		t.Run(throttlerType.ToProto().String(), func(t *testing.T) {
			throttler := &Throttler{
				keyspace: "ks",
				shard:    "-80",
				ts: &stimulateTopoServer{
					primaryAlias: primary,
					tabletTypes:  map[uint32]topodatapb.TabletType{101: topodatapb.TabletType_PRIMARY},
				},
				dormantPeriod:  time.Minute,
				throttlerType:  throttlerType,
				tabletTypeFunc: func() topodatapb.TabletType { return topodatapb.TabletType_REPLICA },
			}
			tmClient := &stimulateTMClient{}

			require.NoError(t, throttler.stimulatePrimaryThrottler(t.Context(), tmClient))
			probe := &base.Probe{Alias: "fakezone1-101", Tablet: &topodatapb.Tablet{Alias: primary}}
			throttler.generateTabletProbeFunction(base.ShardScope, probe)(t.Context(), tmClient)

			require.Len(t, tmClient.requests, 2)
			for _, req := range tmClient.requests {
				assert.Equal(t, throttlerType.ToProto(), req.ThrottlerType)
			}
		})
	}
}

// The dedicated query throttler records its metrics under its own prefix, so its probes
// and checks don't mix into the lag throttler's Throttler* metrics.
func TestQueryThrottlerMetricsPrefix(t *testing.T) {
	lagThrottler := newTestThrottler()
	assert.Equal(t, "Throttler", lagThrottler.metricsPrefix())
	assert.Same(t, statsThrottlerCheckAnyTotal, lagThrottler.counter(statsThrottlerCheckAnyTotal, "CheckAnyTotal", ""))

	queryThrottler := newTestThrottler()
	queryThrottler.throttlerType = QueryTabletThrottler
	assert.Equal(t, "QueryThrottlerDedicated", queryThrottler.metricsPrefix())
	assert.NotSame(t, statsThrottlerCheckAnyTotal, queryThrottler.counter(statsThrottlerCheckAnyTotal, "CheckAnyTotal", ""))

	checkAnyTotal := stats.GetOrNewCounter("QueryThrottlerDedicatedCheckAnyTotal", "")
	checkAnyError := stats.GetOrNewCounter("QueryThrottlerDedicatedCheckAnyError", "")
	checkSelfLagTotal := stats.GetOrNewCounter("QueryThrottlerDedicatedCheckSelfLagTotal", "")
	checkSelfLagError := stats.GetOrNewCounter("QueryThrottlerDedicatedCheckSelfLagError", "")
	checks, failedChecks := checkAnyTotal.Get(), checkAnyError.Get()
	lagChecks, failedLagChecks := checkSelfLagTotal.Get(), checkSelfLagError.Get()
	// The throttler has collected no lag, so the check fails.
	checkResult := queryThrottler.check.Check(t.Context(), testAppName.String(), base.SelfScope, base.MetricNames{base.LagMetricName}, &CheckFlags{})
	require.False(t, checkResult.IsOK())
	assert.Eventually(t, func() bool {
		return checkAnyTotal.Get() > checks && checkAnyError.Get() > failedChecks &&
			checkSelfLagTotal.Get() > lagChecks && checkSelfLagError.Get() > failedLagChecks
	}, 30*time.Second, 10*time.Millisecond, "a check on the dedicated query throttler must count under its own prefix")

	// localCheck reports how long ago the metric was last healthy. The check fails, so it doesn't mark the
	// metric healthy again.
	selfLag := base.LagMetricName.AggregatedName(base.SelfScope)
	secondsSinceHealthy := stats.GetOrNewGauge("QueryThrottlerDedicatedCheckSelfSecondsSinceHealthy", "")
	queryThrottler.metricsHealth.Set(selfLag, time.Now().Add(-time.Hour), cache.DefaultExpiration)
	queryThrottler.check.localCheck(t.Context(), selfLag)
	assert.Eventually(t, func() bool {
		return secondsSinceHealthy.Get() >= int64(time.Hour.Seconds())
	}, 30*time.Second, 10*time.Millisecond, "a local check on the dedicated query throttler must report under its own prefix")

	queryThrottler.check.reportAggregated(selfLag, base.NewSimpleMetricResult(42.5))
	assert.Equal(t, 42.5, stats.GetOrNewGaugeFloat64("QueryThrottlerDedicatedAggregatedSelfLag", "").Get(),
		"an aggregated metric of the dedicated query throttler must report under its own prefix")
}

// recentlyCheckedTMClient answers every probe as a tablet that something checked recently.
type recentlyCheckedTMClient struct {
	tmclient.TabletManagerClient
}

func (recentlyCheckedTMClient) CheckThrottler(context.Context, *topodatapb.Tablet, *tabletmanagerdatapb.CheckThrottlerRequest) (*tabletmanagerdatapb.CheckThrottlerResponse, error) {
	return &tabletmanagerdatapb.CheckThrottlerResponse{
		ResponseCode:    tabletmanagerdatapb.CheckThrottlerResponseCode_OK,
		RecentlyChecked: true,
	}, nil
}

// The dedicated query throttler's probes, and the heartbeat requests they make, record their metrics under its own
// prefix too.
func TestQueryThrottlerProbeMetricsPrefix(t *testing.T) {
	throttler := newTestThrottler()
	throttler.throttlerType = QueryTabletThrottler
	throttler.isLeader.Store(true)

	probesTotal := stats.GetOrNewCounter("QueryThrottlerDedicatedProbesTotal", "")
	probeRecentlyChecked := stats.GetOrNewCounter("QueryThrottlerDedicatedProbeRecentlyChecked", "")
	heartbeatRequests := stats.GetOrNewCounter("QueryThrottlerDedicatedHeartbeatRequests", "")

	selfAlias := throttler.tabletAliasString()
	throttler.inventory = &base.Inventory{ClustersProbes: base.Probes{selfAlias: {Alias: selfAlias}}}
	probes := probesTotal.Get()
	throttler.collectSelfMetrics(t.Context(), recentlyCheckedTMClient{})
	assert.Eventually(t, func() bool {
		return probesTotal.Get() > probes
	}, 30*time.Second, 10*time.Millisecond, "a self probe of the dedicated query throttler must count under its own prefix")

	const replicaAlias = "zone1-0000000101"
	throttler.inventory = &base.Inventory{ClustersProbes: base.Probes{replicaAlias: {Alias: replicaAlias, Tablet: &topodatapb.Tablet{}}}}
	probes, recentlyChecked, requests := probesTotal.Get(), probeRecentlyChecked.Get(), heartbeatRequests.Get()
	throttler.collectShardMetrics(t.Context(), recentlyCheckedTMClient{})
	assert.Eventually(t, func() bool {
		return probesTotal.Get() > probes && probeRecentlyChecked.Get() > recentlyChecked && heartbeatRequests.Get() > requests
	}, 30*time.Second, 10*time.Millisecond, "a shard probe of the dedicated query throttler, and the heartbeat request it makes, must count under its own prefix")
}

// TestStoreTabletMetricsDropsUnprobedTablets checks that a tablet's metrics are kept only while the inventory
// probes the tablet, so a read collected before a refresh dropped its tablet, and delivered after, doesn't put
// the tablet back, and that a read is kept or dropped as a whole.
func TestStoreTabletMetricsDropsUnprobedTablets(t *testing.T) {
	throttler := newTestThrottler()
	self, replica, other := throttler.tabletAliasString(), "fakezone1-0000000101", "fakezone2-0000000102"
	probesOf := func(aliases ...string) *base.ClusterProbes {
		probes := base.NewProbes()
		for _, alias := range aliases {
			probes[alias] = &base.Probe{Alias: alias}
		}
		return &base.ClusterProbes{TabletProbes: probes}
	}
	readOf := func(alias string, scope base.Scope, lag float64) base.ThrottleMetrics {
		return base.ThrottleMetrics{
			base.LagMetricName:            {Name: base.LagMetricName, Scope: scope, Alias: alias, Value: lag},
			base.ThreadsRunningMetricName: {Name: base.ThreadsRunningMetricName, Scope: scope, Alias: alias, Value: 2},
		}
	}
	stored := func(alias string) bool {
		_, ok := throttler.inventory.TabletMetrics[alias]
		return ok
	}

	require.NoError(t, throttler.updateClusterProbes(probesOf(self, replica)))
	throttler.storeTabletMetrics(readOf(self, base.SelfScope, 0.1))
	throttler.storeTabletMetrics(readOf(replica, base.ShardScope, 0.2))
	throttler.storeTabletMetrics(readOf(other, base.ShardScope, 30))
	assert.True(t, stored(self), "the tablet's own metrics")
	assert.True(t, stored(replica), "a probed tablet's metrics")
	assert.NotNil(t, throttler.inventory.TabletMetrics[replica][base.LagMetricName], "every metric of the read")
	assert.NotNil(t, throttler.inventory.TabletMetrics[replica][base.ThreadsRunningMetricName], "every metric of the read")
	assert.False(t, stored(other), "the metrics of a tablet the inventory doesn't probe")

	// The replica leaves the probes, as on a demotion; its metrics go with it (updateClusterProbes), and a read
	// that was still in flight must not bring it back.
	require.NoError(t, throttler.updateClusterProbes(probesOf(self)))
	require.False(t, stored(replica))
	throttler.storeTabletMetrics(readOf(replica, base.ShardScope, 0.3))
	assert.False(t, stored(replica), "a late read of a tablet no longer probed")
	throttler.storeTabletMetrics(readOf(self, base.SelfScope, 0.4))
	assert.True(t, stored(self))
}

// TestStoreTabletMetricsKeepsShardAggregationWhole: a replica leaves the probes and comes back while one of its
// reads is in flight. The read is dropped as a whole, so the replica never has a partial row, and the shard
// aggregation keeps reading the other replica's lag rather than a missing metric.
func TestStoreTabletMetricsKeepsShardAggregationWhole(t *testing.T) {
	throttler := newTestThrottler()
	self, r, s := throttler.tabletAliasString(), "fakezone1-0000000101", "fakezone2-0000000102"
	probesOf := func(aliases ...string) *base.ClusterProbes {
		probes := base.NewProbes()
		for _, alias := range aliases {
			probes[alias] = &base.Probe{Alias: alias}
		}
		return &base.ClusterProbes{TabletProbes: probes}
	}
	readOf := func(alias string, lag float64) base.ThrottleMetrics {
		metrics := base.ThrottleMetrics{}
		for _, name := range base.KnownMetricNames {
			if name == base.DefaultMetricName {
				continue
			}
			value := 1.0
			if name == base.LagMetricName {
				value = lag
			}
			metrics[name] = &base.ThrottleMetric{Name: name, Scope: base.ShardScope, Alias: alias, Value: value}
		}
		return metrics
	}
	shardLag := func() (float64, error) {
		require.NoError(t, throttler.aggregateMetrics())
		return throttler.getAggregatedMetric(base.LagMetricName.AggregatedName(base.ShardScope)).Get()
	}

	require.NoError(t, throttler.updateClusterProbes(probesOf(self, r, s)))
	throttler.storeTabletMetrics(readOf(self, 0))
	throttler.storeTabletMetrics(readOf(s, 30))
	throttler.storeTabletMetrics(readOf(r, 1))
	lag, err := shardLag()
	require.NoError(t, err)
	assert.Equal(t, 30.0, lag, "the lagging replica sets the shard's lag")

	// r leaves the probes while a read of it is in flight, then comes back.
	require.NoError(t, throttler.updateClusterProbes(probesOf(self, s)))
	throttler.storeTabletMetrics(readOf(r, 1))
	require.NoError(t, throttler.updateClusterProbes(probesOf(self, r, s)))
	_, stored := throttler.inventory.TabletMetrics[r]
	assert.False(t, stored, "the late read is dropped as a whole, so r has no partial row")
	lag, err = shardLag()
	require.NoError(t, err)
	assert.Equal(t, 30.0, lag, "the shard's lag is still the lagging replica's, not a missing metric")

	// r's next read fills it in again.
	throttler.storeTabletMetrics(readOf(r, 1))
	rRow, stored := throttler.inventory.TabletMetrics[r]
	require.True(t, stored, "r is probed again, so its next read is stored")
	rLag, err := rRow[base.LagMetricName].Get()
	require.NoError(t, err)
	assert.Equal(t, 1.0, rLag)
	lag, err = shardLag()
	require.NoError(t, err)
	assert.Equal(t, 30.0, lag)
}

// fakeSelfMetric is a self metric whose read the test controls.
type fakeSelfMetric struct {
	name base.MetricName
	read func(ctx context.Context) *base.ThrottleMetric
}

func (m *fakeSelfMetric) Name() base.MetricName     { return m.name }
func (m *fakeSelfMetric) DefaultScope() base.Scope  { return base.SelfScope }
func (m *fakeSelfMetric) DefaultThreshold() float64 { return 1 }
func (m *fakeSelfMetric) RequiresConn() bool        { return false }
func (m *fakeSelfMetric) Read(ctx context.Context, _ *base.SelfMetricReadParams) *base.ThrottleMetric {
	return m.read(ctx)
}

// TestReadSelfThrottleMetricsSendsEachMetricAsRead: the tablet's own metrics reach Operate one by one, each as it
// is read, not held until the whole read returns. One fake self metric blocks once read; a metric read before it
// must already be on throttleMetricChan while it blocks. Self metrics are read in map order, so an attempt in
// which the blocking metric comes first proves nothing and is retried. Fails if the reader sends one message per
// read.
func TestReadSelfThrottleMetricsSendsEachMetricAsRead(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	saved := base.RegisteredSelfMetrics
	t.Cleanup(func() { base.RegisteredSelfMetrics = saved })
	throttler := newTestThrottler()
	// With an alias set, the check below also catches a self metric sent without its alias, which
	// storeTabletMetrics would drop.
	throttler.tabletAlias = &topodatapb.TabletAlias{Cell: "zone1", Uid: 100}

	for range 100 {
		var fastRead atomic.Bool
		fast := &fakeSelfMetric{name: "fast", read: func(context.Context) *base.ThrottleMetric {
			fastRead.Store(true)
			return &base.ThrottleMetric{Scope: base.SelfScope, Value: 1}
		}}
		slowFirst := make(chan struct{}, 1)
		release := make(chan struct{})
		slow := &fakeSelfMetric{name: "slow", read: func(ctx context.Context) *base.ThrottleMetric {
			if !fastRead.Load() {
				// Read before fast: this attempt can't show anything. Don't block.
				slowFirst <- struct{}{}
				return &base.ThrottleMetric{Scope: base.SelfScope, Value: 2}
			}
			select {
			case <-release:
			case <-ctx.Done():
			}
			return &base.ThrottleMetric{Scope: base.SelfScope, Value: 2}
		}}
		base.RegisteredSelfMetrics = map[base.MetricName]base.SelfMetric{fast.name: fast, slow.name: slow}

		done := make(chan base.ThrottleMetrics, 1)
		go func() { done <- throttler.readSelfThrottleMetricsInternal(ctx, nil) }()
		receive := func() base.ThrottleMetrics {
			select {
			case metrics := <-throttler.throttleMetricChan:
				return metrics
			case <-ctx.Done():
				t.Fatal("a self metric never arrived")
				return nil
			}
		}

		metrics := receive()
		// slow signals slowFirst before its metric or fast's can be sent, so a check here is reliable. In that
		// case nothing blocked and the attempt shows nothing: let the reader finish, drain the other message, retry.
		select {
		case <-slowFirst:
			<-done
			receive()
			continue
		default:
		}

		// fast was read first and slow is blocked: fast's metric is already here, on its own.
		assert.Len(t, metrics, 1, "each self metric is its own message")
		require.Contains(t, metrics, fast.name)
		assert.Equal(t, throttler.tabletAliasString(), metrics[fast.name].GetTabletAlias())
		close(release)
		require.Contains(t, receive(), slow.name)
		assert.Len(t, <-done, 2)
		return
	}
	t.Fatal("fast was never read before slow")
}

// TestCollectShardMetricsSendsOneMessagePerTablet: a probe's response reaches Operate as one message holding every
// metric the read returned, so a probe update can't be applied between two metrics of one read and leave the tablet
// a partial row. Fails if the collector goes back to one message per metric.
func TestCollectShardMetricsSendsOneMessagePerTablet(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	throttler := newTestThrottler()
	const replicaAlias = "zone1-0000000101"
	probe := &base.Probe{Alias: replicaAlias, Tablet: &topodatapb.Tablet{Alias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 101}}}
	throttler.inventory = &base.Inventory{ClustersProbes: base.Probes{replicaAlias: probe}, TabletMetrics: base.TabletResultMap{}}
	tmClient := &fakeTMClient{}
	// What one read of the probe returns, read the same way collectShardMetrics does.
	expected := throttler.generateTabletProbeFunction(base.ShardScope, &base.Probe{Alias: replicaAlias, Tablet: probe.Tablet})(ctx, tmClient)
	require.Greater(t, len(expected), 1, "the fake tablet answers with several metrics")

	throttler.collectShardMetrics(ctx, tmClient)
	var got base.ThrottleMetrics
	select {
	case got = <-throttler.throttleMetricChan:
	case <-ctx.Done():
		require.FailNow(t, "waiting for the probe's metrics", ctx.Err().Error())
	}
	assert.Len(t, got, len(expected), "every metric of the read in one message")
	for name, metric := range expected {
		if assert.Contains(t, got, name) {
			assert.Equal(t, replicaAlias, got[name].Alias)
			assert.Equal(t, metric.Value, got[name].Value)
		}
	}
	select {
	case extra := <-throttler.throttleMetricChan:
		require.FailNowf(t, "a second message for the same read", "%+v", extra)
	case <-time.After(time.Second):
	}
}

// TestOperateDropsMetricsOfUnprobedTablets drives a late metric through Operate: a replica probes itself only, and a
// shard metric of another tablet arrives on throttleMetricChan, as from a read that was in flight when the probes were
// replaced. It must not be stored.
func TestOperateDropsMetricsOfUnprobedTablets(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	throttler := newTestThrottler()
	throttler.tabletTypeFunc = func() topodatapb.TabletType { return topodatapb.TabletType_REPLICA }
	// Only the startup refresh: a later one would delete the metric itself (updateClusterProbes), and the test
	// would pass without the check.
	throttler.inventoryRefreshInterval = time.Minute
	throttler.dormantInventoryRefreshInterval = time.Minute

	runThrottler(t, ctx, throttler, time.Minute, func(t *testing.T, ctx context.Context) {
		require.Eventually(t, func() bool { return probesCount(ctx, throttler) == 1 }, 30*time.Second, 10*time.Millisecond,
			"a replica probes itself only")
		lateAlias := "fakezone1-0000000101"
		late := base.ThrottleMetrics{base.LagMetricName: {Name: base.LagMetricName, Scope: base.ShardScope, Alias: lateAlias, Value: 30}}
		select {
		case throttler.throttleMetricChan <- late:
		case <-ctx.Done():
			require.FailNow(t, "sending the late metric", ctx.Err().Error())
		}
		// The send returned once Operate took the metric; a serial function runs on a later iteration of the same
		// goroutine, so it sees the inventory after Operate handled it.
		stored := make(chan bool, 1)
		select {
		case throttler.serialFuncChan <- func() {
			_, ok := throttler.inventory.TabletMetrics[lateAlias]
			stored <- ok
		}:
			assert.False(t, <-stored, "a metric of a tablet the inventory doesn't probe must not be stored")
		case <-ctx.Done():
			require.FailNow(t, "reading the inventory", ctx.Err().Error())
		}
		cancel()
	})
}

// lagResponseTMClient answers a throttler check with the given "lag" metric.
type lagResponseTMClient struct {
	tmclient.TabletManagerClient
	lag *tabletmanagerdatapb.CheckThrottlerResponse_Metric
}

func (c lagResponseTMClient) CheckThrottler(context.Context, *topodatapb.Tablet, *tabletmanagerdatapb.CheckThrottlerRequest) (*tabletmanagerdatapb.CheckThrottlerResponse, error) {
	return &tabletmanagerdatapb.CheckThrottlerResponse{
		ResponseCode: tabletmanagerdatapb.CheckThrottlerResponseCode_OK,
		Metrics:      map[string]*tabletmanagerdatapb.CheckThrottlerResponse_Metric{base.LagMetricName.String(): c.lag},
	}, nil
}

// TestShardPercentileLeavesOutTabletsWithoutReading checks that a percentile ranks only the replicas that report a
// current value. One replica reads 0.1 and then answers the next probe without a reading, while the other one lags by
// 30. Without a percentile, the lagging replica decides either way.
func TestShardPercentileLeavesOutTabletsWithoutReading(t *testing.T) {
	const (
		selfAlias    = "zone1-0000000100"
		replicaAlias = "zone1-0000000101"
		laggingAlias = "zone1-0000000102"
	)
	lagResponse := func(code tabletmanagerdatapb.CheckThrottlerResponseCode, value float64, err string) tmclient.TabletManagerClient {
		return lagResponseTMClient{lag: &tabletmanagerdatapb.CheckThrottlerResponse_Metric{ResponseCode: code, Value: value, Error: err}}
	}
	healthy := lagResponse(tabletmanagerdatapb.CheckThrottlerResponseCode_OK, 0.1, "")
	tcs := []struct {
		name      string
		response  tmclient.TabletManagerClient
		expectP50 float64
	}{
		{name: "current reading", response: healthy, expectP50: 0.1},
		{name: "reading above the threshold", response: lagResponse(tabletmanagerdatapb.CheckThrottlerResponseCode_THRESHOLD_EXCEEDED, 20, ""), expectP50: 20},
		{name: "throttler not running", response: notRunningTMClient{}, expectP50: 30},
		{name: "lag not read", response: lagResponse(tabletmanagerdatapb.CheckThrottlerResponseCode_OK, 0, base.ErrMetricNotRead.Error()), expectP50: 30},
		{name: "lag not collected yet", response: lagResponse(tabletmanagerdatapb.CheckThrottlerResponseCode_INTERNAL_ERROR, 0, ""), expectP50: 30},
		{name: "lag unknown", response: lagResponse(tabletmanagerdatapb.CheckThrottlerResponseCode_UNKNOWN_METRIC, 0, ""), expectP50: 30},
		{name: "check denied", response: lagResponse(tabletmanagerdatapb.CheckThrottlerResponseCode_APP_DENIED, 0, ""), expectP50: 30},
	}
	for _, throttlerType := range []ThrottlerType{DefaultTabletThrottler, QueryTabletThrottler} {
		for _, tc := range tcs {
			for percentile, expect := range map[float64]float64{0: 30, 50: tc.expectP50} {
				t.Run(fmt.Sprintf("%v/%s/p%v", throttlerType.ToProto(), tc.name, percentile), func(t *testing.T) {
					throttler := newTestThrottler()
					throttler.throttlerType = throttlerType
					throttler.tabletAlias = &topodatapb.TabletAlias{Cell: "zone1", Uid: 100}
					throttler.isLeader.Store(true)
					throttler.applyThrottlerConfig(t.Context(), &topodatapb.ThrottlerConfig{MetricShardPercentiles: map[string]float64{"lag": percentile}})
					throttler.inventory.TabletMetrics = base.TabletResultMap{selfAlias: {base.LagMetricName: base.NewSimpleMetricResult(0)}}

					probe := func(alias string, tmClient tmclient.TabletManagerClient) {
						probeFunc := throttler.generateTabletProbeFunction(base.ShardScope, &base.Probe{Alias: alias, Tablet: &topodatapb.Tablet{}})
						if throttler.inventory.TabletMetrics[alias] == nil {
							throttler.inventory.TabletMetrics[alias] = base.NewMetricResultMap()
						}
						for _, metric := range probeFunc(t.Context(), tmClient) {
							throttler.inventory.TabletMetrics[alias][metric.Name] = metric
						}
					}
					probe(laggingAlias, lagResponse(tabletmanagerdatapb.CheckThrottlerResponseCode_THRESHOLD_EXCEEDED, 30, ""))
					probe(replicaAlias, healthy)
					probe(replicaAlias, tc.response)
					require.NoError(t, throttler.aggregateMetrics())

					shardLag, err := throttler.getAggregatedMetric(base.LagMetricName.AggregatedName(base.ShardScope)).Get()
					require.NoError(t, err)
					assert.Equal(t, expect, shardLag)
				})
			}
		}
	}
}

// TestProbeLeavesOutUnreadMetricOnlyWithPercentile checks that a probe turns an unread lag into an error only while lag
// uses a percentile.
func TestProbeLeavesOutUnreadMetricOnlyWithPercentile(t *testing.T) {
	unread := lagResponseTMClient{lag: &tabletmanagerdatapb.CheckThrottlerResponse_Metric{
		ResponseCode: tabletmanagerdatapb.CheckThrottlerResponseCode_OK,
		Error:        base.ErrMetricNotRead.Error(),
	}}
	for percentile, expectErr := range map[float64]bool{0: false, 50: true, 100: false} {
		t.Run(fmt.Sprintf("p%v", percentile), func(t *testing.T) {
			throttler := newTestThrottler()
			throttler.applyThrottlerConfig(t.Context(), &topodatapb.ThrottlerConfig{MetricShardPercentiles: map[string]float64{"lag": percentile}})
			probe := &base.Probe{Alias: "zone1-0000000101", Tablet: &topodatapb.Tablet{}}

			lag := throttler.generateTabletProbeFunction(base.ShardScope, probe)(t.Context(), unread)[base.LagMetricName]
			require.NotNil(t, lag)
			assert.Equal(t, expectErr, lag.Err != nil, "error: %v", lag.Err)
		})
	}
}

// TestCheckMarksUnreadMetrics checks that a replica whose own lag can't be read marks its result as unread, and keeps
// answering OK with 0.
func TestCheckMarksUnreadMetrics(t *testing.T) {
	const selfAlias = "zone1-0000000101"
	tcs := []struct {
		name         string
		selfLag      *base.ThrottleMetric
		expectUnread bool
	}{
		{name: "read", selfLag: &base.ThrottleMetric{Value: 0}},
		{name: "not read", selfLag: &base.ThrottleMetric{Err: errors.New("too many connections")}, expectUnread: true},
	}
	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			throttler := newTestThrottler()
			throttler.tabletAlias = &topodatapb.TabletAlias{Cell: "zone1", Uid: 101}
			throttler.configSettings.MySQLStore.IgnoreTabletRPCErrors = true
			throttler.metricThresholds.Set(base.LagMetricName.String(), 5.0, cache.DefaultExpiration)
			throttler.inventory.TabletMetrics = base.TabletResultMap{selfAlias: {base.LagMetricName: tc.selfLag}}
			require.NoError(t, throttler.aggregateMetrics())

			result := NewThrottlerCheck(throttler).Check(t.Context(), throttlerapp.VitessName.String(), base.UndefinedScope, base.MetricNames{base.LagMetricName}, selfCheckFlags)
			lag := result.Metrics[base.LagMetricName.String()]
			require.NotNil(t, lag)
			assert.Equal(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, lag.ResponseCode)
			assert.Zero(t, lag.Value)
			assert.Equal(t, tc.expectUnread, lag.Unread)
		})
	}
}

func TestAggregateMetricsMetricShardPercentiles(t *testing.T) {
	const selfAlias = "zone1-0000000100"
	tabletsWithValues := func(selfValue float64, otherValues ...float64) base.TabletResultMap {
		metricsWithValue := func(value float64) base.MetricResultMap {
			return base.MetricResultMap{
				base.LagMetricName:     base.NewSimpleMetricResult(value),
				base.LoadAvgMetricName: base.NewSimpleMetricResult(value),
			}
		}
		tablets := base.TabletResultMap{selfAlias: metricsWithValue(selfValue)}
		for i, value := range otherValues {
			tablets[fmt.Sprintf("zone1-%010d", 101+i)] = metricsWithValue(value)
		}
		return tablets
	}
	withUnreachableOthers := func(tablets base.TabletResultMap) base.TabletResultMap {
		for alias := range tablets {
			if alias == selfAlias {
				continue
			}
			unreachable := func() base.MetricResult {
				return (&base.ThrottleMetric{}).WithError(vterrors.New(vtrpcpb.Code_UNAVAILABLE, "unreachable"))
			}
			tablets[alias] = base.MetricResultMap{base.LagMetricName: unreachable(), base.LoadAvgMetricName: unreachable()}
		}
		return tablets
	}
	tcs := []struct {
		name                string
		previousPercentiles map[string]float64
		percentiles         map[string]float64
		isLeader            bool
		tablets             base.TabletResultMap
		expectShardLag      float64
		expectShardLoadAvg  float64
	}{
		{name: "unset uses the worst tablet", isLeader: true, tablets: tabletsWithValues(0, 0.1, 0.2, 0.3, 30), expectShardLag: 30, expectShardLoadAvg: 30},
		{name: "p100 uses the worst tablet", percentiles: map[string]float64{"lag": 100}, isLeader: true, tablets: tabletsWithValues(0, 0.1, 0.2, 0.3, 30), expectShardLag: 30, expectShardLoadAvg: 30},
		{name: "removing the percentile restores the worst tablet", previousPercentiles: map[string]float64{"lag": 75}, isLeader: true, tablets: tabletsWithValues(0, 0.1, 0.2, 0.3, 30), expectShardLag: 30, expectShardLoadAvg: 30},
		{name: "p75 ignores a single lagging replica", percentiles: map[string]float64{"lag": 75}, isLeader: true, tablets: tabletsWithValues(0, 0.1, 0.2, 0.3, 30), expectShardLag: 0.3, expectShardLoadAvg: 30},
		{name: "p75 throttles on two of four lagging replicas", percentiles: map[string]float64{"lag": 75}, isLeader: true, tablets: tabletsWithValues(0, 0.1, 0.2, 20, 30), expectShardLag: 20, expectShardLoadAvg: 30},
		{name: "each metric uses its own percentile", percentiles: map[string]float64{"lag": 75, "loadavg": 50}, isLeader: true, tablets: tabletsWithValues(0, 0.1, 0.2, 0.3, 30), expectShardLag: 0.3, expectShardLoadAvg: 0.2},
		{name: "the leader's own value is not ranked with the other tablets", percentiles: map[string]float64{"lag": 75}, isLeader: true, tablets: tabletsWithValues(0, 0.1, 0.2, 30), expectShardLag: 30, expectShardLoadAvg: 30},
		{name: "the leader's own value is a floor", percentiles: map[string]float64{"lag": 75}, isLeader: true, tablets: tabletsWithValues(50, 0.1, 0.2, 0.3), expectShardLag: 50, expectShardLoadAvg: 50},
		{name: "a busy leader is not hidden on a non-lag metric", percentiles: map[string]float64{"loadavg": 99}, isLeader: true, tablets: tabletsWithValues(500, 10, 10, 10, 10), expectShardLag: 500, expectShardLoadAvg: 500},
		{name: "a busy leader is not hidden by a single replica", percentiles: map[string]float64{"loadavg": 50}, isLeader: true, tablets: tabletsWithValues(500, 10), expectShardLag: 500, expectShardLoadAvg: 500},
		{name: "leader without replicas uses its own value", percentiles: map[string]float64{"lag": 75}, isLeader: true, tablets: tabletsWithValues(4), expectShardLag: 4, expectShardLoadAvg: 4},
		{name: "leader with every replica skipped uses its own value", percentiles: map[string]float64{"lag": 75, "loadavg": 75}, isLeader: true, tablets: withUnreachableOthers(tabletsWithValues(4, 0.1, 0.2, 0.3)), expectShardLag: 4, expectShardLoadAvg: 4},
		{name: "non-leader uses its own value", percentiles: map[string]float64{"lag": 75}, tablets: tabletsWithValues(4), expectShardLag: 4, expectShardLoadAvg: 4},
		{name: "non-leader uses the worst tablet", percentiles: map[string]float64{"lag": 75}, tablets: tabletsWithValues(30, 0.1, 0.2, 0.3), expectShardLag: 30, expectShardLoadAvg: 30},
		{name: "non-leader does not apply the percentile", percentiles: map[string]float64{"lag": 75}, tablets: tabletsWithValues(0, 0.1, 0.2, 0.3, 30), expectShardLag: 30, expectShardLoadAvg: 30},
	}
	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			throttler := newTestThrottler()
			throttler.tabletAlias = &topodatapb.TabletAlias{Cell: "zone1", Uid: 100}
			throttler.isLeader.Store(tc.isLeader)
			throttler.configSettings.MySQLStore.IgnoreTabletRPCErrors = true
			if tc.previousPercentiles != nil {
				throttler.applyThrottlerConfig(t.Context(), &topodatapb.ThrottlerConfig{MetricShardPercentiles: tc.previousPercentiles})
			}
			throttler.applyThrottlerConfig(t.Context(), &topodatapb.ThrottlerConfig{MetricShardPercentiles: tc.percentiles})
			throttler.inventory.TabletMetrics = tc.tablets

			require.NoError(t, throttler.aggregateMetrics())

			shardLag, err := throttler.getAggregatedMetric(base.LagMetricName.AggregatedName(base.ShardScope)).Get()
			require.NoError(t, err)
			assert.Equal(t, tc.expectShardLag, shardLag)
			shardLoadAvg, err := throttler.getAggregatedMetric(base.LoadAvgMetricName.AggregatedName(base.ShardScope)).Get()
			require.NoError(t, err)
			assert.Equal(t, tc.expectShardLoadAvg, shardLoadAvg)

			selfLag, err := throttler.getAggregatedMetric(base.LagMetricName.AggregatedName(base.SelfScope)).Get()
			require.NoError(t, err)
			expectSelf, _ := tc.tablets[selfAlias][base.LagMetricName].Get()
			assert.Equal(t, expectSelf, selfLag)
		})
	}
}

// TestStatusMetricShardPercentiles checks that Status reports a copy of the applied percentiles on the leader only, which later changes to either map do not affect.
func TestStatusMetricShardPercentiles(t *testing.T) {
	throttler := newTestThrottler()
	throttler.isLeader.Store(true)
	assert.Empty(t, throttler.Status().MetricShardPercentiles)

	throttlerConfig := &topodatapb.ThrottlerConfig{MetricShardPercentiles: map[string]float64{"lag": 75}}
	throttler.applyThrottlerConfig(t.Context(), throttlerConfig)

	throttler.isLeader.Store(false)
	assert.Empty(t, throttler.Status().MetricShardPercentiles, "a non-leader does not apply the percentiles")

	throttler.isLeader.Store(true)
	status := throttler.Status()
	assert.Equal(t, map[string]float64{"lag": 75}, status.MetricShardPercentiles)

	// Mutate the status map and ensure it does not affect the throttler's internal state.
	status.MetricShardPercentiles["lag"] = 50
	assert.Equal(t, map[string]float64{"lag": 75}, throttler.Status().MetricShardPercentiles)

	// Mutate the original config map and ensure it does not affect the throttler's internal state.
	throttlerConfig.MetricShardPercentiles["lag"] = 25
	assert.Equal(t, map[string]float64{"lag": 75}, throttler.Status().MetricShardPercentiles)
}
