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

package tabletmanager

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/base"
	"vitess.io/vitess/go/vt/vttablet/tabletservermock"
)

// throttlerTypeRecorder records the throttler type each throttler RPC asks for.
type throttlerTypeRecorder struct {
	*tabletservermock.Controller
	checkType  tabletmanagerdatapb.ThrottlerType
	statusType tabletmanagerdatapb.ThrottlerType
	check      *throttle.CheckResult
	status     *throttle.ThrottlerStatus
}

func (r *throttlerTypeRecorder) CheckThrottler(ctx context.Context, appName string, flags *throttle.CheckFlags, throttlerType tabletmanagerdatapb.ThrottlerType) *throttle.CheckResult {
	r.checkType = throttlerType
	if r.check != nil {
		return r.check
	}
	return &throttle.CheckResult{}
}

func (r *throttlerTypeRecorder) GetThrottlerStatus(ctx context.Context, throttlerType tabletmanagerdatapb.ThrottlerType) *throttle.ThrottlerStatus {
	r.statusType = throttlerType
	if r.status != nil {
		return r.status
	}
	return &throttle.ThrottlerStatus{}
}

// CheckThrottler and GetThrottlerStatus must pass the requested throttler type on to the
// tablet server, so a request for the dedicated query throttler doesn't reach the lag one.
func TestTabletManager_ThrottlerRPCsForwardThrottlerType(t *testing.T) {
	ctx := t.Context()

	for _, throttlerType := range []tabletmanagerdatapb.ThrottlerType{
		tabletmanagerdatapb.ThrottlerType_DEDICATED_QUERY_THROTTLER,
		tabletmanagerdatapb.ThrottlerType_DEFAULT_LAG_THROTTLER,
	} {
		t.Run(throttlerType.String(), func(t *testing.T) {
			// Start from the other value, so a forwarded zero value can't pass by accident.
			initial := tabletmanagerdatapb.ThrottlerType_DEDICATED_QUERY_THROTTLER
			if throttlerType == initial {
				initial = tabletmanagerdatapb.ThrottlerType_DEFAULT_LAG_THROTTLER
			}
			qsc := &throttlerTypeRecorder{Controller: tabletservermock.NewController(), checkType: initial, statusType: initial}
			tm := &TabletManager{
				QueryServiceControl: qsc,
				Env:                 vtenv.NewTestEnv(),
				BatchCtx:            ctx,
			}
			tm.tmState = newTMState(tm, newTestTablet(t, 100, "ks", "-80", nil))

			_, err := tm.CheckThrottler(ctx, &tabletmanagerdatapb.CheckThrottlerRequest{ThrottlerType: throttlerType})
			require.NoError(t, err)
			require.Equal(t, throttlerType, qsc.checkType)

			_, err = tm.GetThrottlerStatus(ctx, &tabletmanagerdatapb.GetThrottlerStatusRequest{ThrottlerType: throttlerType})
			require.NoError(t, err)
			require.Equal(t, throttlerType, qsc.statusType)
		})
	}
}

// CheckThrottler and GetThrottlerStatus must report the throttler that answered, which is the lag
// throttler for any type other than DEDICATED_QUERY_THROTTLER, so a caller that sends a type this
// tablet doesn't know learns that the lag throttler answered instead.
func TestTabletManager_ThrottlerRPCsReportAnsweringThrottlerType(t *testing.T) {
	ctx := t.Context()

	tests := []struct {
		requested tabletmanagerdatapb.ThrottlerType
		answered  tabletmanagerdatapb.ThrottlerType
	}{
		{
			requested: tabletmanagerdatapb.ThrottlerType_DEDICATED_QUERY_THROTTLER,
			answered:  tabletmanagerdatapb.ThrottlerType_DEDICATED_QUERY_THROTTLER,
		},
		{
			requested: tabletmanagerdatapb.ThrottlerType_DEFAULT_LAG_THROTTLER,
			answered:  tabletmanagerdatapb.ThrottlerType_DEFAULT_LAG_THROTTLER,
		},
		{
			// A type from a newer caller.
			requested: tabletmanagerdatapb.ThrottlerType(7),
			answered:  tabletmanagerdatapb.ThrottlerType_DEFAULT_LAG_THROTTLER,
		},
	}
	for _, tt := range tests {
		t.Run(tt.requested.String(), func(t *testing.T) {
			qsc := &throttlerTypeRecorder{Controller: tabletservermock.NewController()}
			tm := &TabletManager{
				QueryServiceControl: qsc,
				Env:                 vtenv.NewTestEnv(),
				BatchCtx:            ctx,
			}
			tm.tmState = newTMState(tm, newTestTablet(t, 100, "ks", "-80", nil))

			checkResp, err := tm.CheckThrottler(ctx, &tabletmanagerdatapb.CheckThrottlerRequest{ThrottlerType: tt.requested})
			require.NoError(t, err)
			assert.Equal(t, tt.answered, checkResp.ThrottlerType)

			statusResp, err := tm.GetThrottlerStatus(ctx, &tabletmanagerdatapb.GetThrottlerStatusRequest{ThrottlerType: tt.requested})
			require.NoError(t, err)
			assert.Equal(t, tt.answered, statusResp.ThrottlerType)
		})
	}
}

// CheckThrottler must report an error for a metric that could not be read, and none for a metric above its threshold,
// whose value is valid.
func TestTabletManager_CheckThrottlerReportsUnreadMetrics(t *testing.T) {
	ctx := t.Context()
	qsc := &throttlerTypeRecorder{
		Controller: tabletservermock.NewController(),
		check: &throttle.CheckResult{Metrics: map[string]*throttle.MetricResult{
			"lag":     {ResponseCode: tabletmanagerdatapb.CheckThrottlerResponseCode_OK, Unread: true},
			"loadavg": {ResponseCode: tabletmanagerdatapb.CheckThrottlerResponseCode_THRESHOLD_EXCEEDED, Value: 3, Error: base.ErrThresholdExceeded},
		}},
	}
	tm := &TabletManager{
		QueryServiceControl: qsc,
		Env:                 vtenv.NewTestEnv(),
		BatchCtx:            ctx,
	}
	tm.tmState = newTMState(tm, newTestTablet(t, 100, "ks", "-80", nil))

	resp, err := tm.CheckThrottler(ctx, &tabletmanagerdatapb.CheckThrottlerRequest{})
	require.NoError(t, err)
	assert.Equal(t, tabletmanagerdatapb.CheckThrottlerResponseCode_OK, resp.Metrics["lag"].ResponseCode)
	assert.Equal(t, base.ErrMetricNotRead.Error(), resp.Metrics["lag"].Error)
	assert.Empty(t, resp.Metrics["loadavg"].Error)
}

// GetThrottlerStatus must report the shard percentiles that the throttler uses.
func TestTabletManager_GetThrottlerStatusReportsMetricShardPercentiles(t *testing.T) {
	ctx := t.Context()
	qsc := &throttlerTypeRecorder{
		Controller: tabletservermock.NewController(),
		status:     &throttle.ThrottlerStatus{MetricShardPercentiles: map[string]float64{"lag": 75}},
	}
	tm := &TabletManager{
		QueryServiceControl: qsc,
		Env:                 vtenv.NewTestEnv(),
		BatchCtx:            ctx,
	}
	tm.tmState = newTMState(tm, newTestTablet(t, 100, "ks", "-80", nil))

	resp, err := tm.GetThrottlerStatus(ctx, &tabletmanagerdatapb.GetThrottlerStatusRequest{})
	require.NoError(t, err)
	assert.Equal(t, map[string]float64{"lag": 75}, resp.MetricShardPercentiles)
}
