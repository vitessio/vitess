/*
Copyright 2024 The Vitess Authors.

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

package base

import (
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/textutil"
)

func TestAggregateName(t *testing.T) {
	tcases := []struct {
		aggregatedName string
		scope          Scope
		metricName     MetricName
		expectErr      string
	}{
		{
			aggregatedName: "",
			expectErr:      ErrNoSuchMetric.Error(),
		},
		{
			aggregatedName: "self",
			scope:          SelfScope,
			metricName:     DefaultMetricName,
		},
		{
			aggregatedName: "shard",
			scope:          ShardScope,
			metricName:     DefaultMetricName,
		},
		{
			aggregatedName: "self/default",
			expectErr:      ErrNoSuchMetric.Error(),
		},
		{
			aggregatedName: "lag",
			scope:          ShardScope,
			metricName:     LagMetricName,
		},
		{
			aggregatedName: "loadavg",
			scope:          SelfScope,
			metricName:     LoadAvgMetricName,
		},
		{
			aggregatedName: "lag2",
			expectErr:      ErrNoSuchMetric.Error(),
		},
		{
			aggregatedName: "self/lag",
			scope:          SelfScope,
			metricName:     LagMetricName,
		},
		{
			aggregatedName: "shard/lag",
			scope:          ShardScope,
			metricName:     LagMetricName,
		},
		{
			aggregatedName: "shard/lag3",
			expectErr:      ErrNoSuchMetric.Error(),
		},
		{
			aggregatedName: "shard/lag/zone1-01",
			expectErr:      ErrNoSuchMetric.Error(),
		},
		{
			aggregatedName: "shard/loadavg",
			scope:          ShardScope,
			metricName:     LoadAvgMetricName,
		},
	}
	assert.Len(t, aggregatedMetricNames, 3*len(KnownMetricNames))
	for _, tcase := range tcases {
		t.Run(tcase.aggregatedName, func(t *testing.T) {
			scope, metricName, err := DisaggregateMetricName(tcase.aggregatedName)
			{
				scope2, metricName2, err2 := MetricName(tcase.aggregatedName).Disaggregated()
				assert.Equal(t, scope, scope2)
				assert.Equal(t, metricName, metricName2)
				assert.Equal(t, err, err2)
			}
			if tcase.expectErr != "" {
				assert.ErrorContains(t, err, tcase.expectErr)
				return
			}
			require.NoError(t, err)
			assert.NotEqual(t, UndefinedScope, scope)
			assert.Equal(t, tcase.scope, scope)
			assert.Equal(t, tcase.metricName, metricName)

			if strings.Contains(tcase.aggregatedName, "/") && tcase.metricName != DefaultMetricName {
				// Run the reverse.
				// Remember that for backwards compatibility, we do not add "default" to the aggregated name,
				// and we therefore skip tests that would fail because of this.
				aggregatedName := metricName.AggregatedName(scope)
				assert.Equal(t, tcase.aggregatedName, aggregatedName)
			}
		})
	}
}

func TestScopeFromString(t *testing.T) {
	{
		scope, err := ScopeFromString("")
		require.NoError(t, err)
		assert.Equal(t, UndefinedScope, scope)
	}
	{
		scope, err := ScopeFromString("self")
		require.NoError(t, err)
		assert.Equal(t, SelfScope, scope)
	}
	{
		scope, err := ScopeFromString("shard")
		require.NoError(t, err)
		assert.Equal(t, ShardScope, scope)
	}
	{
		_, err := ScopeFromString("something")
		require.ErrorContains(t, err, "unknown scope")
	}
	{
		_, err := ScopeFromString("self/lag")
		assert.ErrorContains(t, err, "unknown scope")
	}
}

func TestUnique(t *testing.T) {
	tcases := []struct {
		names  MetricNames
		expect MetricNames
	}{
		{
			names:  nil,
			expect: nil,
		},
		{
			names:  MetricNames{},
			expect: MetricNames{},
		},
		{
			names:  MetricNames{LagMetricName},
			expect: MetricNames{LagMetricName},
		},
		{
			names:  MetricNames{LagMetricName, LagMetricName},
			expect: MetricNames{LagMetricName},
		},
		{
			names:  MetricNames{LagMetricName, ThreadsRunningMetricName, LagMetricName},
			expect: MetricNames{LagMetricName, ThreadsRunningMetricName},
		},
		{
			names:  MetricNames{LagMetricName, ThreadsRunningMetricName, LagMetricName, LoadAvgMetricName, LoadAvgMetricName, CustomMetricName},
			expect: MetricNames{LagMetricName, ThreadsRunningMetricName, LoadAvgMetricName, CustomMetricName},
		},
	}
	for _, tcase := range tcases {
		t.Run(tcase.names.String(), func(t *testing.T) {
			assert.Equal(t, tcase.expect, tcase.names.Unique())
		})
	}
}

func TestContains(t *testing.T) {
	tcases := []struct {
		names  MetricNames
		name   MetricName
		expect bool
	}{
		{
			names: nil,
			name:  LagMetricName,
		},
		{
			names: MetricNames{},
			name:  LagMetricName,
		},
		{
			names:  MetricNames{LagMetricName},
			name:   LagMetricName,
			expect: true,
		},
		{
			names:  MetricNames{LagMetricName},
			name:   ThreadsRunningMetricName,
			expect: false,
		},
		{
			names:  MetricNames{LagMetricName, LagMetricName},
			name:   LagMetricName,
			expect: true,
		},
		{
			names:  MetricNames{LagMetricName, ThreadsRunningMetricName, LagMetricName},
			name:   LagMetricName,
			expect: true,
		},
		{
			names:  MetricNames{LagMetricName, ThreadsRunningMetricName, LagMetricName, LoadAvgMetricName, LoadAvgMetricName, CustomMetricName},
			name:   LoadAvgMetricName,
			expect: true,
		},
		{
			names:  MetricNames{LagMetricName, ThreadsRunningMetricName, LagMetricName, LoadAvgMetricName, LoadAvgMetricName},
			name:   CustomMetricName,
			expect: false,
		},
	}
	for _, tcase := range tcases {
		t.Run(tcase.names.String(), func(t *testing.T) {
			assert.Equal(t, tcase.expect, tcase.names.Contains(tcase.name))
		})
	}
}

func TestKnownMetricNames(t *testing.T) {
	assert.NotEmpty(t, KnownMetricNames)
	assert.Contains(t, KnownMetricNames, LagMetricName)
	assert.Contains(t, KnownMetricNames, ThreadsRunningMetricName)
	assert.Contains(t, KnownMetricNames, LoadAvgMetricName)
	assert.Contains(t, KnownMetricNames, CustomMetricName)
	assert.Contains(t, KnownMetricNames, DefaultMetricName)
	assert.Contains(t, KnownMetricNames, HistoryListLengthMetricName)
	assert.Contains(t, KnownMetricNames, MysqldLoadAvgMetricName)
	assert.Contains(t, KnownMetricNames, MysqldDatadirUsedRatioMetricName)
}

func TestKnownMetricNamesPascalCase(t *testing.T) {
	expectCases := map[MetricName]string{
		LagMetricName:                    "Lag",
		ThreadsRunningMetricName:         "ThreadsRunning",
		LoadAvgMetricName:                "Loadavg",
		HistoryListLengthMetricName:      "HistoryListLength",
		CustomMetricName:                 "Custom",
		DefaultMetricName:                "Default",
		MysqldLoadAvgMetricName:          "MysqldLoadavg",
		MysqldDatadirUsedRatioMetricName: "MysqldDatadirUsedRatio",
	}
	for _, metricName := range KnownMetricNames {
		t.Run(metricName.String(), func(t *testing.T) {
			expect, ok := expectCases[metricName]
			require.True(t, ok)
			assert.Equal(t, expect, metricName.Pascal())
			assert.Equal(t, expect, textutil.PascalCase(metricName.String()))
		})
	}
}

func TestValidateShardPercentile(t *testing.T) {
	tcs := []struct {
		metricName string
		percentile float64
		expectErr  string
	}{
		{metricName: "lag", percentile: 75},
		{metricName: "loadavg", percentile: 0},
		{metricName: "lag", percentile: 100},
		{metricName: "custom", percentile: 50},
		{metricName: "lags", percentile: 75, expectErr: "unknown metric name for shard percentile: lags"},
		{metricName: "shard/lag", percentile: 75, expectErr: "unknown metric name for shard percentile: shard/lag"},
		{metricName: "default", percentile: 75, expectErr: "unknown metric name for shard percentile: default"},
		{metricName: "lag", percentile: 1},
		{metricName: "lag", percentile: 99.5},
		{metricName: "lag", percentile: 0.75, expectErr: "shard percentile of lag must be 0 or between 1 and 100, got 0.75"},
		{metricName: "lag", percentile: -1, expectErr: "shard percentile of lag must be 0 or between 1 and 100, got -1"},
		{metricName: "lag", percentile: 100.5, expectErr: "shard percentile of lag must be 0 or between 1 and 100, got 100.5"},
		{metricName: "lag", percentile: math.NaN(), expectErr: "shard percentile of lag must be 0 or between 1 and 100, got NaN"},
	}
	for _, tc := range tcs {
		err := ValidateShardPercentile(tc.metricName, tc.percentile)
		if tc.expectErr == "" {
			assert.NoError(t, err, "%s=%v", tc.metricName, tc.percentile)
		} else {
			assert.EqualError(t, err, tc.expectErr)
		}
	}
}
