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
	"time"

	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/base"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/throttlerapp"

	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
)

const (
	selfCheckInterval = 250 * time.Millisecond
)

var (
	statsThrottlerCheckAnyTotal = stats.NewCounter(lagThrottlerMetricsPrefix+"CheckAnyTotal", "total number of checks")
	statsThrottlerCheckAnyError = stats.GetOrNewCounter(lagThrottlerMetricsPrefix+"CheckAnyError", "total number of failed checks")
)

// CheckFlags provide hints for a check
type CheckFlags struct {
	Scope                 base.Scope
	ReadCheck             bool
	OverrideThreshold     float64
	OKIfNotExists         bool
	SkipRequestHeartbeats bool
}

// selfCheckFlags have no special hints
var selfCheckFlags = &CheckFlags{}

// ThrottlerCheck provides methods for an app checking on metrics
type ThrottlerCheck struct {
	throttler *Throttler
}

// NewThrottlerCheck creates a ThrottlerCheck
func NewThrottlerCheck(throttler *Throttler) *ThrottlerCheck {
	return &ThrottlerCheck{
		throttler: throttler,
	}
}

// checkAppMetricResult allows an app to check on a metric
func (check *ThrottlerCheck) checkAppMetricResult(ctx context.Context, appName string, metricResultFunc base.MetricResultFunc, flags *CheckFlags) (checkResult *CheckResult) {
	// Handle deprioritized app logic
	denyApp := false
	//
	metricResult, threshold, matchedApp := check.throttler.AppRequestMetricResult(ctx, appName, metricResultFunc, denyApp)
	if flags.OverrideThreshold > 0 {
		threshold = flags.OverrideThreshold
	}
	value, err := metricResult.Get()
	if appName == "" {
		return NewCheckResult(tabletmanagerdatapb.CheckThrottlerResponseCode_APP_DENIED, value, threshold, "", errors.New("no app indicated"))
	}

	var responseCode tabletmanagerdatapb.CheckThrottlerResponseCode
	switch {
	case err == base.ErrAppDenied:
		// app specifically not allowed to get metrics
		responseCode = tabletmanagerdatapb.CheckThrottlerResponseCode_APP_DENIED
	case err == base.ErrNoSuchMetric:
		// not collected yet, or metric does not exist
		responseCode = tabletmanagerdatapb.CheckThrottlerResponseCode_UNKNOWN_METRIC
	case err != nil:
		// any error
		responseCode = tabletmanagerdatapb.CheckThrottlerResponseCode_INTERNAL_ERROR
	case value > threshold:
		// casual throttling
		responseCode = tabletmanagerdatapb.CheckThrottlerResponseCode_THRESHOLD_EXCEEDED
		err = base.ErrThresholdExceeded
	default:
		// all good!
		responseCode = tabletmanagerdatapb.CheckThrottlerResponseCode_OK
	}
	return NewCheckResult(responseCode, value, threshold, matchedApp, err)
}

// Check is the core function that runs when a user wants to check a metric
func (check *ThrottlerCheck) Check(ctx context.Context, appName string, scope base.Scope, metricNames base.MetricNames, flags *CheckFlags) (checkResult *CheckResult) {
	checkResult = &CheckResult{
		ResponseCode: tabletmanagerdatapb.CheckThrottlerResponseCode_OK,
		Metrics:      make(map[string]*MetricResult),
	}
	if len(metricNames) == 0 {
		metricNames = base.MetricNames{check.throttler.metricNameUsedAsDefault()}
	}
	metricNames = metricNames.Unique()
	applyMetricToCheckResult := func(metricName base.MetricName, metric *MetricResult) {
		checkResult.ResponseCode = metric.ResponseCode
		checkResult.Value = metric.Value
		checkResult.Threshold = metric.Threshold
		checkResult.Error = metric.Error
		checkResult.Message = metric.Message
		checkResult.AppName = metric.AppName
		checkResult.Scope = metric.Scope
		checkResult.MetricName = metricName.String()
	}
	for _, metricName := range metricNames {
		// Make sure not to modify the given scope. We create a new scope variable to work with.
		metricScope := scope
		// It's possible that the metric name looks like "shard/loadavg". This means the the check is meant to
		// check the "loadavg" metric for the "shard" scope (while normally "loadavg" is a "self" scope metric).
		// So we first need to find out what the underlying metric name is ("loadavg" in this case), and then
		// see whether we need to change the scope.
		// It's also possible that the metric name is just "loadavg", in which case we extract the default
		// scope for this metric.
		// If given scope is defined, then it overrides any metric scope.
		// Noteworthy that self checks will always have a defined scope, because those are based on aggregated metrics.
		if disaggregatedScope, disaggregatedName, err := metricName.Disaggregated(); err == nil {
			if metricScope == base.UndefinedScope {
				// Client has not indicated any specific scope, so we use the disaggregated scope
				metricScope = disaggregatedScope
			}
			metricName = disaggregatedName
		}

		unread := false
		metricResultFunc := func() (metricResult base.MetricResult, threshold float64) {
			metricResult, threshold = check.throttler.getScopedMetric(metricScope, metricName)
			unread = metricResult == base.NoHostsMetricResult
			return metricResult, threshold
		}

		metricCheckResult := check.checkAppMetricResult(ctx, appName, metricResultFunc, flags)
		if !throttlerapp.VitessName.Equals(appName) {
			go func(metricCheckResult *CheckResult) {
				if metricScope == base.UndefinedScope {
					// While we should never get here, the following code will panic if we do
					// because it will attempt to recreate the CheckAnyTotal counter.
					// Out of abundance of caution, we will protect against such a scenario.
					return
				}
				stats.GetOrNewCounter(fmt.Sprintf("%sCheck%s%sTotal", check.throttler.metricsPrefix(), metricScope.Pascal(), metricName.Pascal()), "").Add(1)
				if !metricCheckResult.IsOK() {
					stats.GetOrNewCounter(fmt.Sprintf("%sCheck%s%sError", check.throttler.metricsPrefix(), metricScope.Pascal(), metricName.Pascal()), "").Add(1)
				}
			}(metricCheckResult)
		}
		if metricCheckResult.RecentlyChecked {
			checkResult.RecentlyChecked = true
		}
		metric := &MetricResult{
			ResponseCode: metricCheckResult.ResponseCode,
			Value:        metricCheckResult.Value,
			Threshold:    metricCheckResult.Threshold,
			Error:        metricCheckResult.Error,
			Message:      metricCheckResult.Message,
			AppName:      metricCheckResult.AppName,
			Scope:        metricScope.String(), // This reports back the actual scope used for the check
			Unread:       unread,
		}
		checkResult.Metrics[metricName.String()] = metric
		if !metricCheckResult.IsOK() && metricName != base.DefaultMetricName {
			// If we're checking multiple metrics, and one of them fails, we should return any of the failing metric.
			// The only metric we ever report back is the default metric, see below.
			applyMetricToCheckResult(metricName, metric)
		}
	}
	metricNameUsedAsDefault := check.throttler.metricNameUsedAsDefault()
	if metric, ok := checkResult.Metrics[metricNameUsedAsDefault.String()]; ok && checkResult.IsOK() {
		applyMetricToCheckResult(metricNameUsedAsDefault, metric)
	}
	if metric, ok := checkResult.Metrics[base.DefaultMetricName.String()]; ok && checkResult.IsOK() {
		// v20 compatibility: if this v21 server is a replica, reporting to a v20 primary,
		// then we must supply the v20-flavor check result.
		// If checkResult is not OK, then we will have populated these fields already by the failing metric.
		applyMetricToCheckResult(base.DefaultMetricName, metric)
	}
	go func(checkResult *CheckResult) {
		check.throttler.counter(statsThrottlerCheckAnyTotal, "CheckAnyTotal", "total number of checks").Add(1)
		if !checkResult.IsOK() {
			check.throttler.counter(statsThrottlerCheckAnyError, "CheckAnyError", "total number of failed checks").Add(1)
		}
	}(checkResult)
	go check.throttler.markRecentApp(appName, checkResult.ResponseCode)
	return checkResult
}

// localCheck
func (check *ThrottlerCheck) localCheck(ctx context.Context, aggregatedMetricName string) (checkResult *CheckResult) {
	scope, metricName, err := base.DisaggregateMetricName(aggregatedMetricName)
	if err != nil {
		return NoSuchMetricCheckResult
	}
	checkResult = check.Check(ctx, throttlerapp.VitessName.String(), scope, base.MetricNames{metricName}, selfCheckFlags)

	if checkResult.IsOK() {
		check.throttler.markMetricHealthy(aggregatedMetricName)
	}
	if timeSinceHealthy, found := check.throttler.timeSinceMetricHealthy(aggregatedMetricName); found {
		go stats.GetOrNewGauge(fmt.Sprintf("%sCheck%sSecondsSinceHealthy", check.throttler.metricsPrefix(), scope.Pascal()), fmt.Sprintf("seconds since last healthy check for %v", scope)).Set(int64(timeSinceHealthy.Seconds()))
	}

	return checkResult
}

func (check *ThrottlerCheck) reportAggregated(aggregatedMetricName string, metricResult base.MetricResult) {
	scope, metricName, err := base.DisaggregateMetricName(aggregatedMetricName)
	if err != nil {
		return
	}
	if value, err := metricResult.Get(); err == nil {
		stats.GetOrNewGaugeFloat64(fmt.Sprintf("%sAggregated%s%s", check.throttler.metricsPrefix(), scope.Pascal(), metricName.Pascal()), fmt.Sprintf("aggregated value for %v", scope)).Set(value)
	}
}

// AggregatedMetrics is a convenience access method into throttler's `aggregatedMetricsSnapshot`
func (check *ThrottlerCheck) AggregatedMetrics(ctx context.Context) map[string]base.MetricResult {
	return check.throttler.aggregatedMetricsSnapshot()
}

// SelfChecks runs checks on all known metrics as if we were an app.
// This runs asynchronously, continuously, and independently of any user interaction
func (check *ThrottlerCheck) SelfChecks(ctx context.Context) {
	selfCheckTicker := time.NewTicker(selfCheckInterval)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-selfCheckTicker.C:
				for metricName, metricResult := range check.AggregatedMetrics(ctx) {
					go check.localCheck(ctx, metricName)
					go check.reportAggregated(metricName, metricResult)
				}
			}
		}
	}()
}
