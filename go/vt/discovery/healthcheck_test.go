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

package discovery

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/safehtml/template"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/exp/maps"

	"vitess.io/vitess/go/test/utils"
	"vitess.io/vitess/go/vt/grpcclient"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/vttablet/queryservice"
	"vitess.io/vitess/go/vt/vttablet/queryservice/fakes"
	"vitess.io/vitess/go/vt/vttablet/tabletconn"
	"vitess.io/vitess/go/vt/vttablet/tabletconntest"

	logutilpb "vitess.io/vitess/go/vt/proto/logutil"
	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
)

var (
	connMap   map[string]*fakeConn
	connMapMu sync.Mutex
)

func testChecksum(t *testing.T, want, got int64) {
	t.Helper()
	assert.Equalf(t, want, got, "want checksum %v, got %v", want, got)
}

func init() {
	tabletconn.RegisterDialer("fake_gateway", tabletDialer)
	tabletconntest.SetProtocol("go.vt.discovery.healthcheck_test", "fake_gateway")
	connMap = make(map[string]*fakeConn)
	refreshInterval = time.Minute
}

func TestNewVTGateHealthCheckFilters(t *testing.T) {
	defer func() {
		KeyspacesToWatch = nil
		tabletFilters = nil
		tabletFilterTags = nil
	}()

	testCases := []struct {
		name                string
		keyspacesToWatch    []string
		tabletFilters       []string
		tabletFilterTags    map[string]string
		expectedError       string
		expectedFilterTypes []any
	}{
		{
			name: "noFilters",
		},
		{
			name:                "tabletFilters",
			tabletFilters:       []string{"ks1|-80"},
			expectedFilterTypes: []any{&FilterByShard{}},
		},
		{
			name:                "keyspacesToWatch",
			keyspacesToWatch:    []string{"ks1"},
			expectedFilterTypes: []any{&FilterByKeyspace{}},
		},
		{
			name:                "tabletFiltersAndTags",
			tabletFilters:       []string{"ks1|-80"},
			tabletFilterTags:    map[string]string{"test": "true"},
			expectedFilterTypes: []any{&FilterByShard{}, &FilterByTabletTags{}},
		},
		{
			name:                "keyspacesToWatchAndTags",
			tabletFilterTags:    map[string]string{"test": "true"},
			keyspacesToWatch:    []string{"ks1"},
			expectedFilterTypes: []any{&FilterByKeyspace{}, &FilterByTabletTags{}},
		},
		{
			name:             "failKeyspacesToWatchAndFilters",
			tabletFilters:    []string{"ks1|-80"},
			keyspacesToWatch: []string{"ks1"},
			expectedError:    errKeyspacesToWatchAndTabletFilters.Error(),
		},
		{
			name:          "failInvalidTabletFilters",
			tabletFilters: []string{"shouldfail|"},
			expectedError: "failed to parse tablet-filters value \"shouldfail|\": error parsing shard name : Code: INVALID_ARGUMENT\nempty name\n",
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			KeyspacesToWatch = testCase.keyspacesToWatch
			tabletFilters = testCase.tabletFilters
			tabletFilterTags = testCase.tabletFilterTags

			filters, err := NewVTGateHealthCheckFilters()
			if testCase.expectedError != "" {
				require.EqualError(t, err, testCase.expectedError)
			}
			assert.Len(t, filters, len(testCase.expectedFilterTypes))
			for i, filter := range filters {
				assert.IsType(t, testCase.expectedFilterTypes[i], filter)
			}
		})
	}
}

func TestHealthCheck(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	// reset error counters
	hcErrorCounters.ResetAll()
	ts := memorytopo.NewServer(ctx, "cell")
	defer ts.Close()
	hc := createTestHc(ctx, ts)
	// close healthcheck
	defer hc.Close()
	tablet := createTestTablet(0, "cell", "a")
	tablet.Type = topodatapb.TabletType_REPLICA
	input := make(chan *querypb.StreamHealthResponse)
	conn := createFakeConn(tablet, input)

	// create a channel and subscribe to healthcheck
	resultChan := hc.Subscribe("TestHealthCheck")
	testChecksum(t, 0, hc.stateChecksum())
	hc.AddTablet(tablet)
	testChecksum(t, 1027934207, hc.stateChecksum())

	// Immediately after AddTablet() there will be the first notification.
	want := &TabletHealth{
		Tablet:               tablet,
		Target:               &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:              false,
		Stats:                nil,
		PrimaryTermStartTime: 0,
	}
	result := <-resultChan
	mustMatch(t, want, result, "Wrong TabletHealth data")

	shr := &querypb.StreamHealthResponse{
		TabletAlias: tablet.Alias,
		Target:      &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:     true,

		PrimaryTermStartTimestamp: 0,
		RealtimeStats:             &querypb.RealtimeStats{ReplicationLagSeconds: 1, CpuUsage: 0.5},
	}
	input <- shr
	result = <-resultChan
	want = &TabletHealth{
		Tablet:               tablet,
		Target:               &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:              true,
		Stats:                &querypb.RealtimeStats{ReplicationLagSeconds: 1, CpuUsage: 0.5},
		PrimaryTermStartTime: 0,
	}
	// create a context with timeout and select on it and channel
	mustMatch(t, want, result, "Wrong TabletHealth data")

	tcsl := hc.CacheStatus()
	tcslWant := TabletsCacheStatusList{{
		Cell:   "cell",
		Target: want.Target,
		TabletsStats: TabletStatsList{{
			Tablet:               tablet,
			Target:               want.Target,
			Serving:              true,
			Stats:                &querypb.RealtimeStats{ReplicationLagSeconds: 1, CpuUsage: 0.5},
			PrimaryTermStartTime: 0,
		}},
	}}
	// we can't use assert.Equal here because of the special way we want to compare equality
	assert.True(t, tcslWant.deepEqual(tcsl), "Incorrect cache status:\n Expected: %+v\n Actual:   %+v", tcslWant[0], tcsl[0])
	testChecksum(t, 3487343103, hc.stateChecksum())

	// TabletType changed, should get both old and new event
	shr = &querypb.StreamHealthResponse{
		TabletAlias:               tablet.Alias,
		Target:                    &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_PRIMARY},
		Serving:                   true,
		PrimaryTermStartTimestamp: 10,
		RealtimeStats:             &querypb.RealtimeStats{ReplicationLagSeconds: 1, CpuUsage: 0.2},
	}
	want = &TabletHealth{
		Tablet: tablet,
		Target: &querypb.Target{
			Keyspace:   "k",
			Shard:      "s",
			TabletType: topodatapb.TabletType_PRIMARY,
		},
		Serving:              true,
		Conn:                 conn,
		Stats:                &querypb.RealtimeStats{ReplicationLagSeconds: 1, CpuUsage: 0.2},
		PrimaryTermStartTime: 10,
	}
	input <- shr
	result = <-resultChan

	mustMatch(t, want, result, "Wrong TabletHealth data")
	testChecksum(t, 1560849771, hc.stateChecksum())

	err := checkErrorCounter("k", "s", topodatapb.TabletType_PRIMARY, 0)
	require.NoError(t, err, "error checking error counter")

	// Serving & RealtimeStats changed
	shr = &querypb.StreamHealthResponse{
		TabletAlias:               tablet.Alias,
		Target:                    &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:                   false,
		PrimaryTermStartTimestamp: 0,
		RealtimeStats:             &querypb.RealtimeStats{ReplicationLagSeconds: 1, CpuUsage: 0.3},
	}
	want = &TabletHealth{
		Tablet:               tablet,
		Target:               &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:              false,
		Stats:                &querypb.RealtimeStats{ReplicationLagSeconds: 1, CpuUsage: 0.3},
		PrimaryTermStartTime: 0,
	}
	input <- shr
	result = <-resultChan
	mustMatch(t, want, result, "Wrong TabletHealth data")
	testChecksum(t, 1027934207, hc.stateChecksum())

	// HealthError
	shr = &querypb.StreamHealthResponse{
		TabletAlias:               tablet.Alias,
		Target:                    &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:                   true,
		PrimaryTermStartTimestamp: 0,
		RealtimeStats:             &querypb.RealtimeStats{HealthError: "some error", ReplicationLagSeconds: 1, CpuUsage: 0.3},
	}
	want = &TabletHealth{
		Tablet:               tablet,
		Target:               &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:              false,
		Stats:                &querypb.RealtimeStats{HealthError: "some error", ReplicationLagSeconds: 1, CpuUsage: 0.3},
		PrimaryTermStartTime: 0,
		LastError:            errors.New("vttablet error: some error"),
	}
	input <- shr
	result = <-resultChan
	// Ignore LastError because we're going to check it separately.
	utils.MustMatchFn(".LastError", ".Conn")(t, want, result, "Wrong TabletHealth data")
	require.Error(t, result.LastError, "vttablet error: some error")
	testChecksum(t, 1027934207, hc.stateChecksum()) // unchanged

	// remove tablet
	hc.deleteTablet(tablet)
	testChecksum(t, 0, hc.stateChecksum())
}

// TestHealthCheckConcurrentReadDuringUpdate exercises GetTabletHealthByAlias
// (which copies the tablet's health fields under connMu via SimpleCopy) while
// the tablet's checkConn goroutine processes streaming health responses. The
// field writes in processResponse must hold connMu, otherwise this reports a
// data race under -race.
func TestHealthCheckConcurrentReadDuringUpdate(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	hcErrorCounters.ResetAll()
	ts := memorytopo.NewServer(ctx, "cell")
	defer ts.Close()
	hc := createTestHc(ctx, ts)
	defer hc.Close()
	tablet := createTestTablet(0, "cell", "a")
	tablet.Type = topodatapb.TabletType_REPLICA
	input := make(chan *querypb.StreamHealthResponse)
	_ = createFakeConn(tablet, input)
	hc.AddTablet(tablet)

	var wg sync.WaitGroup
	wg.Add(2)
	stop := make(chan struct{})

	// Writer: drive processResponse repeatedly through the checkConn goroutine.
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			shr := &querypb.StreamHealthResponse{
				TabletAlias:   tablet.Alias,
				Target:        &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
				Serving:       i%2 == 0,
				RealtimeStats: &querypb.RealtimeStats{ReplicationLagSeconds: uint32(i % 5)},
			}
			select {
			case input <- shr:
			case <-stop:
				return
			}
		}
	}()

	// Reader: copy the same fields under connMu via SimpleCopy.
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_, _ = hc.GetTabletHealthByAlias(tablet.Alias)
			}
		}
	}()

	time.Sleep(200 * time.Millisecond)
	close(stop)
	wg.Wait()
}

// TestTabletConnectionConcurrentWithStreamClose exercises TabletConnection,
// which reads thc.Conn, while the tablet's checkConn goroutine repeatedly
// closes and re-dials the connection on stream errors. closeConnection and
// finalizeConn write thc.Conn under connMu, so TabletConnection must read it
// under connMu too, otherwise this reports a data race under -race.
func TestTabletConnectionConcurrentWithStreamClose(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	hcErrorCounters.ResetAll()
	ts := memorytopo.NewServer(ctx, "cell")
	defer ts.Close()
	hc := createTestHc(ctx, ts)
	defer hc.Close()
	tablet := createTestTablet(0, "cell", "a")
	tablet.Type = topodatapb.TabletType_REPLICA
	input := make(chan *querypb.StreamHealthResponse)
	fc := createFakeConn(tablet, input)
	fc.errCh = make(chan error)
	hc.AddTablet(tablet)

	var wg sync.WaitGroup
	wg.Add(2)
	stop := make(chan struct{})

	// Writer: alternate a health response with a stream error so the checkConn
	// goroutine repeatedly closes and re-dials the connection.
	go func() {
		defer wg.Done()
		shr := &querypb.StreamHealthResponse{
			TabletAlias:   tablet.Alias,
			Target:        &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
			Serving:       true,
			RealtimeStats: &querypb.RealtimeStats{ReplicationLagSeconds: 1},
		}
		for {
			select {
			case input <- shr:
			case <-stop:
				return
			}
			select {
			case fc.errCh <- errors.New("some stream error"):
			case <-stop:
				return
			}
		}
	}()

	// Reader: read thc.Conn through TabletConnection.
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_, _ = hc.TabletConnection(ctx, tablet.Alias, nil)
			}
		}
	}()

	time.Sleep(200 * time.Millisecond)
	close(stop)
	wg.Wait()
}

// TestHealthCheckReentrantLoggerCallback ensures the serving-state change log
// is emitted without holding connMu. The configured logger can be a
// CallbackLogger whose callback calls back into the healthcheck (e.g. via
// GetTabletHealthByAlias, whose SimpleCopy takes connMu); if setServingState
// logged with connMu held, that callback would deadlock the checkConn
// goroutine and this test would time out.
func TestHealthCheckReentrantLoggerCallback(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	hcErrorCounters.ResetAll()
	ts := memorytopo.NewServer(ctx, "cell")
	defer ts.Close()

	tablet := createTestTablet(0, "cell", "a")
	tablet.Type = topodatapb.TabletType_REPLICA

	// The healthcheck is created with the logger already set, so the callback
	// reads it through an atomic pointer stored right after creation.
	var hcPtr atomic.Pointer[HealthCheckImpl]
	reentered := make(chan struct{}, 1)
	logger := logutil.NewCallbackLogger(func(e *logutilpb.Event) {
		if !strings.Contains(e.Value, "HealthCheckUpdate(Serving State)") {
			return
		}
		hc := hcPtr.Load()
		if hc == nil {
			return
		}
		_, _ = hc.GetTabletHealthByAlias(tablet.Alias)
		select {
		case reentered <- struct{}{}:
		default:
		}
	})

	hc := NewHealthCheck(ctx, 1*time.Millisecond, time.Hour, ts, "cell", "", nil, WithLogger(logger))
	hcPtr.Store(hc)

	input := make(chan *querypb.StreamHealthResponse)
	_ = createFakeConn(tablet, input)
	hc.AddTablet(tablet)

	// The first processed response logs the serving-state change from the
	// checkConn goroutine, which runs the callback above.
	shr := &querypb.StreamHealthResponse{
		TabletAlias:   tablet.Alias,
		Target:        &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:       true,
		RealtimeStats: &querypb.RealtimeStats{ReplicationLagSeconds: 1},
	}
	select {
	case input <- shr:
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out sending the health response")
	}
	select {
	case <-reentered:
		// Only close once the callback has completed. On the buggy path the
		// checkConn goroutine is wedged on connMu, so hc.Close would block
		// forever on connsWG.Wait and turn the clean failure below into a
		// test timeout with a goroutine dump.
		defer hc.Close()
	case <-time.After(30 * time.Second):
		require.FailNow(t, "logger callback did not complete; the serving-state log likely ran while holding connMu")
	}
}

func TestHealthCheckStreamError(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	ts := memorytopo.NewServer(ctx, "cell")
	defer ts.Close()
	hc := createTestHc(ctx, ts)
	defer hc.Close()

	tablet := createTestTablet(0, "cell", "a")
	input := make(chan *querypb.StreamHealthResponse)
	resultChan := hc.Subscribe("TestHealthCheckStreamError")
	fc := createFakeConn(tablet, input)
	fc.errCh = make(chan error)
	hc.AddTablet(tablet)

	// Immediately after AddTablet() there will be the first notification.
	want := &TabletHealth{
		Tablet:               tablet,
		Target:               &querypb.Target{Keyspace: "k", Shard: "s"},
		Serving:              false,
		PrimaryTermStartTime: 0,
	}
	result := <-resultChan
	mustMatch(t, want, result, "Wrong TabletHealth data")

	// one tablet after receiving a StreamHealthResponse
	shr := &querypb.StreamHealthResponse{
		TabletAlias:               tablet.Alias,
		Target:                    &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:                   true,
		PrimaryTermStartTimestamp: 0,
		RealtimeStats:             &querypb.RealtimeStats{ReplicationLagSeconds: 1, CpuUsage: 0.2},
	}
	want = &TabletHealth{
		Tablet:               tablet,
		Target:               &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:              true,
		Stats:                &querypb.RealtimeStats{ReplicationLagSeconds: 1, CpuUsage: 0.2},
		PrimaryTermStartTime: 0,
	}
	input <- shr
	result = <-resultChan
	mustMatch(t, want, result, "Wrong TabletHealth data")

	// Stream error
	fc.errCh <- errors.New("some stream error")
	want = &TabletHealth{
		Tablet:               tablet,
		Target:               &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:              false,
		Stats:                &querypb.RealtimeStats{ReplicationLagSeconds: 1, CpuUsage: 0.2},
		PrimaryTermStartTime: 0,
		LastError:            errors.New("some stream error"),
	}
	result = <-resultChan
	// Ignore LastError because we're going to check it separately.
	utils.MustMatchFn(".LastError", ".Conn")(t, want, result, "Wrong TabletHealth data")
	require.Error(t, result.LastError, "some stream error")
	// tablet should be removed from healthy list
	a := hc.GetHealthyTabletStats(&querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA})
	assert.Empty(t, a, "wrong result, expected empty list")
}

// TestHealthCheckErrorOnPrimary is the same as TestHealthCheckStreamError except for tablet type
func TestHealthCheckErrorOnPrimary(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	ts := memorytopo.NewServer(ctx, "cell")
	defer ts.Close()
	hc := createTestHc(ctx, ts)
	defer hc.Close()

	tablet := createTestTablet(0, "cell", "a")
	input := make(chan *querypb.StreamHealthResponse)
	resultChan := hc.Subscribe("TestHealthCheckErrorOnPrimary")
	fc := createFakeConn(tablet, input)
	fc.errCh = make(chan error)
	hc.AddTablet(tablet)

	// Immediately after AddTablet() there will be the first notification.
	want := &TabletHealth{
		Tablet:               tablet,
		Target:               &querypb.Target{Keyspace: "k", Shard: "s"},
		Serving:              false,
		PrimaryTermStartTime: 0,
	}
	result := <-resultChan
	mustMatch(t, want, result, "Wrong TabletHealth data")

	// one tablet after receiving a StreamHealthResponse
	shr := &querypb.StreamHealthResponse{
		TabletAlias:               tablet.Alias,
		Target:                    &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_PRIMARY},
		Serving:                   true,
		PrimaryTermStartTimestamp: 10,
		RealtimeStats:             &querypb.RealtimeStats{ReplicationLagSeconds: 1, CpuUsage: 0.2},
	}
	want = &TabletHealth{
		Tablet:               tablet,
		Target:               &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_PRIMARY},
		Serving:              true,
		Stats:                &querypb.RealtimeStats{ReplicationLagSeconds: 1, CpuUsage: 0.2},
		PrimaryTermStartTime: 10,
	}
	input <- shr
	result = <-resultChan
	mustMatch(t, want, result, "Wrong TabletHealth data")

	// Stream error
	fc.errCh <- errors.New("some stream error")
	want = &TabletHealth{
		Tablet:               tablet,
		Target:               &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_PRIMARY},
		Serving:              false,
		Stats:                &querypb.RealtimeStats{ReplicationLagSeconds: 1, CpuUsage: 0.2},
		PrimaryTermStartTime: 10,
		LastError:            errors.New("some stream error"),
	}
	result = <-resultChan
	// Ignore LastError because we're going to check it separately.
	utils.MustMatchFn(".LastError", ".Conn")(t, want, result, "Wrong TabletHealth data")
	require.Error(t, result.LastError, "some stream error")
	// tablet should be removed from healthy list
	a := hc.GetHealthyTabletStats(&querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_PRIMARY})
	assert.Empty(t, a, "wrong result, expected empty list")
}

func TestHealthCheckErrorOnPrimaryAfterExternalReparent(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	ts := memorytopo.NewServer(ctx, "cell")
	defer ts.Close()
	hc := createTestHc(ctx, ts)
	defer hc.Close()

	resultChan := hc.Subscribe("TestHealthCheckErrorOnPrimaryAfterExternalReparent")

	tablet1 := createTestTablet(0, "cell", "a")
	input1 := make(chan *querypb.StreamHealthResponse)
	fc1 := createFakeConn(tablet1, input1)
	fc1.errCh = make(chan error)
	hc.AddTablet(tablet1)
	<-resultChan

	tablet2 := createTestTablet(1, "cell", "b")
	tablet2.Type = topodatapb.TabletType_REPLICA
	input2 := make(chan *querypb.StreamHealthResponse)
	createFakeConn(tablet2, input2)
	hc.AddTablet(tablet2)
	<-resultChan

	shr2 := &querypb.StreamHealthResponse{
		TabletAlias:               tablet2.Alias,
		Target:                    &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:                   true,
		PrimaryTermStartTimestamp: 0,
		RealtimeStats:             &querypb.RealtimeStats{ReplicationLagSeconds: 10, CpuUsage: 0.2},
	}
	input2 <- shr2
	<-resultChan
	shr1 := &querypb.StreamHealthResponse{
		TabletAlias:               tablet1.Alias,
		Target:                    &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_PRIMARY},
		Serving:                   true,
		PrimaryTermStartTimestamp: 10,
		RealtimeStats:             &querypb.RealtimeStats{ReplicationLagSeconds: 0, CpuUsage: 0.2},
	}
	input1 <- shr1
	<-resultChan
	// tablet 1 is the primary now
	health := []*TabletHealth{{
		Tablet:               tablet1,
		Target:               &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_PRIMARY},
		Serving:              true,
		Stats:                &querypb.RealtimeStats{ReplicationLagSeconds: 0, CpuUsage: 0.2},
		PrimaryTermStartTime: 10,
	}}
	a := hc.GetHealthyTabletStats(&querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_PRIMARY})
	mustMatch(t, health, a, "unexpected result")

	shr2 = &querypb.StreamHealthResponse{
		TabletAlias:               tablet2.Alias,
		Target:                    &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_PRIMARY},
		Serving:                   true,
		PrimaryTermStartTimestamp: 20,
		RealtimeStats:             &querypb.RealtimeStats{ReplicationLagSeconds: 0, CpuUsage: 0.2},
	}
	input2 <- shr2
	<-resultChan
	// reparent: tablet 2 is the primary now
	health = []*TabletHealth{{
		Tablet:               tablet2,
		Target:               &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_PRIMARY},
		Serving:              true,
		Stats:                &querypb.RealtimeStats{ReplicationLagSeconds: 0, CpuUsage: 0.2},
		PrimaryTermStartTime: 20,
	}}
	a = hc.GetHealthyTabletStats(&querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_PRIMARY})
	mustMatch(t, health, a, "unexpected result")

	// Stream error from tablet 1
	fc1.errCh <- errors.New("some stream error")
	<-resultChan
	// tablet 2 should still be the primary
	a = hc.GetHealthyTabletStats(&querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_PRIMARY})
	mustMatch(t, health, a, "unexpected result")
}

// TestHealthCheckVerifiesTabletAlias covers removal without broadcasting a current-stream mismatch.
func TestHealthCheckVerifiesTabletAlias(t *testing.T) {
	for _, tabletType := range []topodatapb.TabletType{topodatapb.TabletType_REPLICA, topodatapb.TabletType_PRIMARY} {
		t.Run(tabletType.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				ts := memorytopo.NewServer(ctx, "cell")
				t.Cleanup(func() { ts.Close() })
				hc := createTestHc(ctx, ts)
				t.Cleanup(func() { hc.Close() })

				tablet := createTestTablet(0, "cell", "a")
				tablet.Type = tabletType
				target := &querypb.Target{Keyspace: "k", Shard: "s", TabletType: tabletType}
				input := make(chan *querypb.StreamHealthResponse)
				fc := createFakeConn(tablet, input)
				hc.AddTablet(tablet)
				registered := hc.registeredHealthCheck(tablet.Alias)
				require.NotNil(t, registered)

				input <- &querypb.StreamHealthResponse{
					Target: target, TabletAlias: tablet.Alias, Serving: true,
					PrimaryTermStartTimestamp: 10,
					RealtimeStats:             &querypb.RealtimeStats{ReplicationLagSeconds: 1},
				}
				synctest.Wait()
				require.Len(t, hc.GetHealthyTabletStats(target), 1)

				// Subscribe after the valid update so only mismatch-related notifications remain.
				resultChan := hc.Subscribe(t.Name())
				t.Cleanup(func() { hc.Unsubscribe(resultChan) })

				input <- &querypb.StreamHealthResponse{
					Target: target, TabletAlias: &topodatapb.TabletAlias{Uid: 20, Cell: "cellb"}, Serving: true,
					PrimaryTermStartTimestamp: 10,
					RealtimeStats:             &querypb.RealtimeStats{ReplicationLagSeconds: 1},
				}
				select {
				case err := <-fc.cbErrCh:
					require.ErrorContains(t, err, "health stats mismatch")
				case <-resultChan:
					require.FailNow(t, "mismatched health response was broadcast before the callback error")
				}
				synctest.Wait()
				// If both channels were ready, select may have received the error first.
				assert.Empty(t, resultChan, "mismatched health response was broadcast")

				require.ErrorIs(t, registered.ctx.Err(), context.Canceled)
				assert.Nil(t, hc.registeredHealthCheck(tablet.Alias))
				assert.Empty(t, hc.GetTabletStats(target))
				assert.Empty(t, hc.GetHealthyTabletStats(target))
			})
		})
	}
}

// TestHealthCheckCloseWaitsForGoRoutines tests that Close() waits for all Go
// routines to finish and the listener won't be called anymore.
func TestHealthCheckCloseWaitsForGoRoutines(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	ts := memorytopo.NewServer(ctx, "cell")
	defer ts.Close()
	hc := createTestHc(ctx, ts)
	defer hc.Close()
	tablet := createTestTablet(0, "cell", "a")
	input := make(chan *querypb.StreamHealthResponse, 1)
	createFakeConn(tablet, input)
	resultChan := hc.Subscribe("TestHealthCheckCloseWaitsForGoRoutines")

	hc.AddTablet(tablet)

	// Immediately after AddTablet() there will be the first notification.
	want := &TabletHealth{
		Tablet:               tablet,
		Target:               &querypb.Target{Keyspace: "k", Shard: "s"},
		Serving:              false,
		PrimaryTermStartTime: 0,
	}
	result := <-resultChan
	mustMatch(t, want, result, "Wrong TabletHealth data")

	// one tablet after receiving a StreamHealthResponse
	shr := &querypb.StreamHealthResponse{
		TabletAlias:               tablet.Alias,
		Target:                    &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:                   true,
		PrimaryTermStartTimestamp: 0,
		RealtimeStats:             &querypb.RealtimeStats{ReplicationLagSeconds: 1, CpuUsage: 0.2},
	}
	want = &TabletHealth{
		Tablet:  tablet,
		Target:  &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving: true,
		Stats:   &querypb.RealtimeStats{ReplicationLagSeconds: 1, CpuUsage: 0.2},

		PrimaryTermStartTime: 0,
	}
	input <- shr
	result = <-resultChan
	mustMatch(t, want, result, "Wrong TabletHealth data")

	// Change input to distinguish between stats sent before and after Close().
	shr.PrimaryTermStartTimestamp = 11
	// Close the healthcheck. Tablet connections are closed asynchronously and
	// Close() will block until all Go routines (one per connection) are done.
	require.NoError(t, hc.Close(), "Close returned error")
	// Try to send more updates. They should be ignored and nothing should change
	input <- shr

	select {
	case result = <-resultChan:
		assert.Nil(t, result, "healthCheck still running after Close(): received result: %v", result)
	case <-time.After(1 * time.Millisecond):
		// No response after timeout. Success.
	}

	hc.mu.Lock()
	defer hc.mu.Unlock()
	assert.Nil(t, hc.healthByAlias, "health data should be nil")
}

func TestHealthCheckTimeout(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	// reset counters
	hcErrorCounters.ResetAll()
	ts := memorytopo.NewServer(ctx, "cell")
	defer ts.Close()
	hc := createTestHc(ctx, ts)
	hc.healthCheckTimeout = 500 * time.Millisecond
	defer hc.Close()
	tablet := createTestTablet(0, "cell", "a")
	input := make(chan *querypb.StreamHealthResponse)
	fc := createFakeConn(tablet, input)
	resultChan := hc.Subscribe("TestHealthCheckTimeout")
	hc.AddTablet(tablet)
	// Immediately after AddTablet() there will be the first notification.
	want := &TabletHealth{
		Tablet:               tablet,
		Target:               &querypb.Target{Keyspace: "k", Shard: "s"},
		Serving:              false,
		PrimaryTermStartTime: 0,
	}
	result := <-resultChan
	mustMatch(t, want, result, "Wrong TabletHealth data")

	// one tablet after receiving a StreamHealthResponse
	shr := &querypb.StreamHealthResponse{
		TabletAlias:               tablet.Alias,
		Target:                    &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:                   true,
		PrimaryTermStartTimestamp: 0,
		RealtimeStats:             &querypb.RealtimeStats{ReplicationLagSeconds: 1, CpuUsage: 0.2},
	}
	want = &TabletHealth{
		Tablet:               tablet,
		Target:               &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:              true,
		Stats:                &querypb.RealtimeStats{ReplicationLagSeconds: 1, CpuUsage: 0.2},
		PrimaryTermStartTime: 0,
	}
	input <- shr
	result = <-resultChan
	mustMatch(t, want, result, "Wrong TabletHealth data")
	require.NoError(t, checkErrorCounter("k", "s", topodatapb.TabletType_REPLICA, 0))

	// wait for timeout period
	time.Sleep(hc.healthCheckTimeout + 100*time.Millisecond)
	t.Logf(`Sleep(1.1 * timeout)`)
	result = <-resultChan
	assert.False(t, result.Serving, "tabletHealthCheck: %+v; want not serving", result)
	require.NoError(t, checkErrorCounter("k", "s", topodatapb.TabletType_REPLICA, 1))
	assert.True(t, fc.isCanceled(), "StreamHealth should be canceled after timeout, but is not")

	// tablet should be removed from healthy list
	a := hc.GetHealthyTabletStats(&querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA})
	assert.Empty(t, a, "wrong result, expected empty list")

	// repeat the wait. It will timeout one more time trying to get the connection.
	fc.resetCanceledFlag()
	time.Sleep(hc.healthCheckTimeout)

	result = <-resultChan
	assert.False(t, result.Serving, "tabletHealthCheck: %+v; want not serving", result)
	require.NoError(t, checkErrorCounter("k", "s", topodatapb.TabletType_REPLICA, 2))
	assert.True(t, fc.isCanceled(), "StreamHealth should be canceled again after timeout, but is not")

	// send a healthcheck response, it should be serving again
	fc.resetCanceledFlag()
	input <- shr

	// wait for the exponential backoff to wear off and health monitoring to resume.
	result = <-resultChan
	mustMatch(t, want, result, "Wrong TabletHealth data")
}

func TestWaitForAllServingTablets(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	ts := memorytopo.NewServer(ctx, "cell")
	defer ts.Close()
	hc := createTestHc(ctx, ts)
	defer hc.Close()
	tablet := createTestTablet(0, "cell", "a")
	tablet.Type = topodatapb.TabletType_REPLICA
	targets := []*querypb.Target{
		{
			Keyspace:   tablet.Keyspace,
			Shard:      tablet.Shard,
			TabletType: tablet.Type,
		},
	}
	input := make(chan *querypb.StreamHealthResponse)
	createFakeConn(tablet, input)

	// create a channel and subscribe to healthcheck
	resultChan := hc.Subscribe("TestWaitForAllServingTablets")
	hc.AddTablet(tablet)
	// there will be a first result, get and discard it
	<-resultChan
	// empty
	var cancel context.CancelFunc
	ctx, cancel = context.WithTimeout(ctx, 1*time.Second)
	defer cancel()

	err := hc.WaitForAllServingTablets(ctx, targets)
	require.Error(t, err, "error should not be nil")

	shr := &querypb.StreamHealthResponse{
		TabletAlias:               tablet.Alias,
		Target:                    &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:                   true,
		PrimaryTermStartTimestamp: 0,
		RealtimeStats:             &querypb.RealtimeStats{ReplicationLagSeconds: 1, CpuUsage: 0.2},
	}

	input <- shr
	<-resultChan
	// // check it's there

	targets = []*querypb.Target{
		{
			Keyspace:   tablet.Keyspace,
			Shard:      tablet.Shard,
			TabletType: tablet.Type,
		},
	}

	err = hc.WaitForAllServingTablets(ctx, targets)
	require.NoError(t, err, "error should be nil. Targets are found")

	targets = []*querypb.Target{
		{
			Keyspace:   tablet.Keyspace,
			Shard:      tablet.Shard,
			TabletType: tablet.Type,
		},
		{
			Keyspace:   "newkeyspace",
			Shard:      tablet.Shard,
			TabletType: tablet.Type,
		},
	}

	err = hc.WaitForAllServingTablets(ctx, targets)
	assert.Error(t, err, "error should not be nil (there are no tablets on this keyspace")
}

// TestRemoveTablet tests the behavior when a tablet goes away.
func TestRemoveTablet(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	ts := memorytopo.NewServer(ctx, "cell")
	defer ts.Close()
	hc := createTestHc(ctx, ts)
	defer hc.Close()
	tablet := createTestTablet(0, "cell", "a")
	tablet.Type = topodatapb.TabletType_REPLICA
	input := make(chan *querypb.StreamHealthResponse)
	createFakeConn(tablet, input)

	// create a channel and subscribe to healthcheck
	resultChan := hc.Subscribe("TestRemoveTablet")
	hc.AddTablet(tablet)
	// there will be a first result, get and discard it
	<-resultChan

	shrReplica := &querypb.StreamHealthResponse{
		TabletAlias:               tablet.Alias,
		Target:                    &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:                   true,
		PrimaryTermStartTimestamp: 0,
		RealtimeStats:             &querypb.RealtimeStats{ReplicationLagSeconds: 1, CpuUsage: 0.2},
	}
	want := []*TabletHealth{{
		Tablet:               tablet,
		Target:               &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:              true,
		Stats:                &querypb.RealtimeStats{ReplicationLagSeconds: 1, CpuUsage: 0.2},
		PrimaryTermStartTime: 0,
	}}
	input <- shrReplica
	<-resultChan
	// check it's there
	a := hc.GetHealthyTabletStats(&querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA})
	mustMatch(t, want, a, "unexpected result")

	// delete the tablet
	hc.RemoveTablet(tablet)
	a = hc.GetHealthyTabletStats(&querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA})
	assert.Empty(t, a, "wrong result, expected empty list")

	// Now confirm that when a tablet's type changes between when it's added to the
	// cache and when it's removed, that the tablet is entirely removed from the
	// cache since in the secondary maps it's keyed in part by tablet type.
	// Note: we are using GetTabletStats here to check the healthData map (rather
	// than the healthy map that we checked above) because that is the data
	// structure that is used when printing the contents of the healthcheck cache
	// in the /debug/status endpoint and in the SHOW VITESS_TABLETS; SQL command
	// output.

	// Add the tablet back.
	hc.AddTablet(tablet)
	// Receive and discard the initial result as we have not yet sent the first
	// StreamHealthResponse with the dynamic serving and stats information.
	<-resultChan
	// Send the first StreamHealthResponse with the dynamic serving and stats
	// information.
	input <- shrReplica
	<-resultChan
	// Confirm it's there in the cache.
	a = hc.GetTabletStats(&querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA})
	mustMatch(t, want, a, "unexpected result")

	// Change the tablet type to RDONLY.
	tablet.Type = topodatapb.TabletType_RDONLY
	shrRdonly := &querypb.StreamHealthResponse{
		TabletAlias:               tablet.Alias,
		Target:                    &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_RDONLY},
		Serving:                   true,
		PrimaryTermStartTimestamp: 0,
		RealtimeStats:             &querypb.RealtimeStats{ReplicationLagSeconds: 2, CpuUsage: 0.4},
	}

	// Now Replace it, which does a Remove and Add. The tablet should be removed
	// from the cache and all its maps even though the tablet type had changed
	// in-between the initial Add and Remove.
	hc.ReplaceTablet(tablet, tablet)
	// Receive and discard the initial result as we have not yet sent the first
	// StreamHealthResponse with the dynamic serving and stats information.
	<-resultChan
	// Confirm that the old entry is gone.
	a = hc.GetTabletStats(&querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA})
	assert.Empty(t, a, "wrong result, expected empty list")
	// Send the first StreamHealthResponse with the dynamic serving and stats
	// information.
	input <- shrRdonly
	<-resultChan
	// Confirm that the new entry is there in the cache.
	want = []*TabletHealth{{
		Tablet:               tablet,
		Target:               &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_RDONLY},
		Serving:              true,
		Stats:                &querypb.RealtimeStats{ReplicationLagSeconds: 2, CpuUsage: 0.4},
		PrimaryTermStartTime: 0,
	}}
	a = hc.GetTabletStats(&querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_RDONLY})
	mustMatch(t, want, a, "unexpected result")

	// Delete the tablet, confirm again that it's gone in both tablet type
	// forms.
	hc.RemoveTablet(tablet)
	a = hc.GetTabletStats(&querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA})
	assert.Empty(t, a, "wrong result, expected empty list")
	a = hc.GetTabletStats(&querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_RDONLY})
	assert.Empty(t, a, "wrong result, expected empty list")
}

// TestStaleUpdateFromCanceledCheckConn checks that a replaced tablet's
// canceled checkConn cannot remove its healthy replacement from the routing
// list with a final, stale updateHealth(Serving: false).
func TestStaleUpdateFromCanceledCheckConn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		ts := memorytopo.NewServer(ctx, "cell")
		t.Cleanup(func() { ts.Close() })
		hc := createTestHc(ctx, ts)
		t.Cleanup(func() { hc.Close() })

		target := &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA}

		// The tablet before the restart, with its stream gated on cancellation.
		oldTablet := createTestTablet(0, "cell", "a")
		oldTablet.Type = topodatapb.TabletType_REPLICA
		oldInput := make(chan *querypb.StreamHealthResponse)
		oldConn := createFakeConn(oldTablet, oldInput)
		oldConn.releaseOnCancel = make(chan struct{})
		releaseOldConn := sync.OnceFunc(func() { close(oldConn.releaseOnCancel) })
		t.Cleanup(releaseOldConn)

		// The same tablet after the restart: same alias, new ports.
		newTablet := createTestTablet(0, "cell", "a")
		newTablet.Type = topodatapb.TabletType_REPLICA
		newTablet.PortMap["vt"] = 5
		newTablet.PortMap["grpc"] = 6
		newInput := make(chan *querypb.StreamHealthResponse)
		createFakeConn(newTablet, newInput)

		shr := &querypb.StreamHealthResponse{
			TabletAlias:   oldTablet.Alias,
			Target:        target,
			Serving:       true,
			RealtimeStats: &querypb.RealtimeStats{ReplicationLagSeconds: 1, CpuUsage: 0.2},
		}

		hc.AddTablet(oldTablet)
		oldInput <- shr
		synctest.Wait()
		require.Len(t, hc.GetHealthyTabletStats(target), 1, "tablet should be healthy before the restart")

		// The topology watcher notices the restarted tablet and replaces it.
		// The old checkConn goroutine is canceled but stays parked inside its
		// stream, before it runs its error path.
		hc.ReplaceTablet(oldTablet, newTablet)

		// The new connection reports Serving: true; the tablet becomes healthy.
		newInput <- shr
		synctest.Wait()
		require.Len(t, hc.GetHealthyTabletStats(target), 1, "tablet should be healthy again after the replace")

		// Release the canceled goroutine. Its stream now returns an error and
		// the checkConn error path issues the final stale
		// updateHealth(Serving: false) — after the replacement connection has
		// already reported healthy.
		releaseOldConn()
		synctest.Wait()

		// The healthcheck cache (healthData) shows a serving tablet with a
		// live stream, so the healthy (routing) list must include it as well.
		healthy := hc.GetHealthyTabletStats(target)
		require.Len(t, healthy, 1,
			"tablet is serving and streaming health but missing from the healthy list: stale update from the canceled checkConn poisoned the healthy list")
		assert.True(t, healthy[0].Serving)
	})
}

// TestStaleDeleteFromReplacedCheckConn covers replacement survival after a stale error.
func TestStaleDeleteFromReplacedCheckConn(t *testing.T) {
	for _, tc := range []struct {
		name          string
		tabletType    topodatapb.TabletType
		changeAddress bool
	}{
		{name: "replica at new address", tabletType: topodatapb.TabletType_REPLICA, changeAddress: true},
		{name: "primary at new address", tabletType: topodatapb.TabletType_PRIMARY, changeAddress: true},
		{name: "same tablet record", tabletType: topodatapb.TabletType_REPLICA},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				ts := memorytopo.NewServer(ctx, "cell")
				t.Cleanup(func() { ts.Close() })
				hc := createTestHc(ctx, ts)
				t.Cleanup(func() { hc.Close() })

				target := &querypb.Target{Keyspace: "k", Shard: "s", TabletType: tc.tabletType}
				oldTablet := createTestTablet(0, "cell", "a")
				oldTablet.Type = tc.tabletType
				oldInput := make(chan *querypb.StreamHealthResponse)
				oldConn := createFakeConn(oldTablet, oldInput)
				oldConn.releaseOnCallbackError = make(chan struct{})
				releaseOldConn := sync.OnceFunc(func() { close(oldConn.releaseOnCallbackError) })
				t.Cleanup(releaseOldConn)

				response := func(alias *topodatapb.TabletAlias, lag uint32) *querypb.StreamHealthResponse {
					return &querypb.StreamHealthResponse{
						TabletAlias:               alias,
						Target:                    target,
						Serving:                   true,
						PrimaryTermStartTimestamp: 10,
						RealtimeStats:             &querypb.RealtimeStats{ReplicationLagSeconds: lag},
					}
				}
				hc.AddTablet(oldTablet)
				oldInput <- response(oldTablet.Alias, 1)
				synctest.Wait()
				require.Len(t, hc.GetHealthyTabletStats(target), 1)
				oldHealthCheck := hc.registeredHealthCheck(oldTablet.Alias)
				require.NotNil(t, oldHealthCheck)

				oldInput <- response(&topodatapb.TabletAlias{Cell: "cell", Uid: 1}, 1)
				require.ErrorContains(t, <-oldConn.cbErrCh, "health stats mismatch")

				newTablet := createTestTablet(0, "cell", "a")
				newTablet.Type = tc.tabletType
				if tc.changeAddress {
					newTablet.PortMap["vt"] = 5
					newTablet.PortMap["grpc"] = 6
				} else {
					newTablet = oldTablet
				}
				newInput := make(chan *querypb.StreamHealthResponse)
				createFakeConn(newTablet, newInput)
				hc.ReplaceTablet(oldTablet, newTablet)
				newInput <- response(newTablet.Alias, 1)
				synctest.Wait()
				require.Len(t, hc.GetHealthyTabletStats(target), 1)

				replacement := hc.registeredHealthCheck(newTablet.Alias)
				require.NotNil(t, replacement)
				require.NotSame(t, oldHealthCheck, replacement)

				releaseOldConn()
				synctest.Wait()
				oldHealth := oldHealthCheck.SimpleCopy()
				require.ErrorIs(t, oldHealth.LastError, context.Canceled)
				assert.Nil(t, oldHealth.Conn)

				registered := hc.registeredHealthCheck(newTablet.Alias)
				require.Same(t, replacement, registered, "stale mismatch deregistered the replacement")
				require.NoError(t, replacement.ctx.Err(), "stale mismatch canceled the replacement")
				require.Len(t, hc.GetTabletStats(target), 1)
				require.Len(t, hc.GetHealthyTabletStats(target), 1)

				newInput <- response(newTablet.Alias, 2)
				synctest.Wait()
				stats := hc.GetTabletStats(target)
				require.Len(t, stats, 1)
				assert.EqualValues(t, 2, stats[0].Stats.ReplicationLagSeconds)
			})
		})
	}
}

// When an external primary failover is performed,
// the demoted primary will advertise itself as a `PRIMARY`
// tablet until it recognizes that it was demoted,
// and until all in-flight operations have either finished
// (successfully or unsuccessfully, see `--shutdown-grace-period` flag).
//
// During this time, operations like `RemoveTablet` should not lead
// to multiple tablets becoming valid targets for `PRIMARY`.
func TestRemoveTabletDuringExternalReparenting(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	// reset error counters
	hcErrorCounters.ResetAll()
	ts := memorytopo.NewServer(ctx, "cell")
	defer ts.Close()
	hc := createTestHc(ctx, ts)
	// close healthcheck
	defer hc.Close()

	firstTablet := createTestTablet(0, "cell", "a")
	firstTablet.Type = topodatapb.TabletType_PRIMARY

	secondTablet := createTestTablet(1, "cell", "b")
	secondTablet.Type = topodatapb.TabletType_REPLICA

	thirdTablet := createTestTablet(2, "cell", "c")
	thirdTablet.Type = topodatapb.TabletType_REPLICA

	firstTabletHealthStream := make(chan *querypb.StreamHealthResponse)
	firstTabletConn := createFakeConn(firstTablet, firstTabletHealthStream)
	firstTabletConn.errCh = make(chan error)

	secondTabletHealthStream := make(chan *querypb.StreamHealthResponse)
	secondTabletConn := createFakeConn(secondTablet, secondTabletHealthStream)
	secondTabletConn.errCh = make(chan error)

	thirdTabletHealthStream := make(chan *querypb.StreamHealthResponse)
	thirdTabletConn := createFakeConn(thirdTablet, thirdTabletHealthStream)
	thirdTabletConn.errCh = make(chan error)

	resultChan := hc.Subscribe("TestRemoveTabletDuringExternalReparenting")

	hc.AddTablet(firstTablet)
	<-resultChan

	hc.AddTablet(secondTablet)
	<-resultChan

	hc.AddTablet(thirdTablet)
	<-resultChan

	firstTabletPrimaryTermStartTimestamp := time.Now().Unix() - 10

	firstTabletHealthStream <- &querypb.StreamHealthResponse{
		TabletAlias: firstTablet.Alias,
		Target:      &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_PRIMARY},
		Serving:     true,

		PrimaryTermStartTimestamp: firstTabletPrimaryTermStartTimestamp,
		RealtimeStats:             &querypb.RealtimeStats{ReplicationLagSeconds: 0, CpuUsage: 0.5},
	}
	<-resultChan

	secondTabletHealthStream <- &querypb.StreamHealthResponse{
		TabletAlias: secondTablet.Alias,
		Target:      &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:     true,

		PrimaryTermStartTimestamp: 0,
		RealtimeStats:             &querypb.RealtimeStats{ReplicationLagSeconds: 1, CpuUsage: 0.5},
	}
	<-resultChan

	thirdTabletHealthStream <- &querypb.StreamHealthResponse{
		TabletAlias: thirdTablet.Alias,
		Target:      &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:     true,

		PrimaryTermStartTimestamp: 0,
		RealtimeStats:             &querypb.RealtimeStats{ReplicationLagSeconds: 1, CpuUsage: 0.5},
	}
	<-resultChan

	secondTabletPrimaryTermStartTimestamp := time.Now().Unix()

	// Simulate a failover
	firstTabletHealthStream <- &querypb.StreamHealthResponse{
		TabletAlias: firstTablet.Alias,
		Target:      &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_PRIMARY},
		Serving:     true,

		PrimaryTermStartTimestamp: firstTabletPrimaryTermStartTimestamp,
		RealtimeStats:             &querypb.RealtimeStats{ReplicationLagSeconds: 0, CpuUsage: 0.5},
	}
	<-resultChan

	secondTabletHealthStream <- &querypb.StreamHealthResponse{
		TabletAlias: secondTablet.Alias,
		Target:      &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_PRIMARY},
		Serving:     true,

		PrimaryTermStartTimestamp: secondTabletPrimaryTermStartTimestamp,
		RealtimeStats:             &querypb.RealtimeStats{ReplicationLagSeconds: 0, CpuUsage: 0.5},
	}
	<-resultChan

	hc.RemoveTablet(thirdTablet)

	// `secondTablet` should be the primary now
	expectedTabletStats := []*TabletHealth{{
		Tablet:               secondTablet,
		Target:               &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_PRIMARY},
		Serving:              true,
		Stats:                &querypb.RealtimeStats{ReplicationLagSeconds: 0, CpuUsage: 0.5},
		PrimaryTermStartTime: secondTabletPrimaryTermStartTimestamp,
	}}

	actualTabletStats := hc.GetHealthyTabletStats(&querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_PRIMARY})
	mustMatch(t, expectedTabletStats, actualTabletStats, "unexpected result")
}

// TestGetHealthyTablets tests the functionality of GetHealthyTabletStats.
func TestGetHealthyTablets(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	ts := memorytopo.NewServer(ctx, "cell")
	defer ts.Close()
	hc := createTestHc(ctx, ts)
	defer hc.Close()
	tablet := createTestTablet(0, "cell", "a")
	tablet.Type = topodatapb.TabletType_REPLICA
	input := make(chan *querypb.StreamHealthResponse)
	createFakeConn(tablet, input)

	// create a channel and subscribe to healthcheck
	resultChan := hc.Subscribe("TestGetHealthyTablets")
	hc.AddTablet(tablet)
	// there will be a first result, get and discard it
	<-resultChan
	// empty
	a := hc.GetHealthyTabletStats(&querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_PRIMARY})
	assert.Empty(t, a, "wrong result, expected empty list")

	shr := &querypb.StreamHealthResponse{
		TabletAlias:               tablet.Alias,
		Target:                    &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:                   true,
		PrimaryTermStartTimestamp: 0,
		RealtimeStats:             &querypb.RealtimeStats{ReplicationLagSeconds: 1, CpuUsage: 0.2},
	}
	want := []*TabletHealth{{
		Tablet:               tablet,
		Target:               &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:              true,
		Stats:                &querypb.RealtimeStats{ReplicationLagSeconds: 1, CpuUsage: 0.2},
		PrimaryTermStartTime: 0,
	}}
	input <- shr
	<-resultChan
	// check it's there
	a = hc.GetHealthyTabletStats(&querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA})
	mustMatch(t, want, a, "unexpected result")

	// update health with a change that won't change health array
	shr = &querypb.StreamHealthResponse{
		TabletAlias:               tablet.Alias,
		Target:                    &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:                   true,
		PrimaryTermStartTimestamp: 0,
		RealtimeStats:             &querypb.RealtimeStats{ReplicationLagSeconds: 2, CpuUsage: 0.2},
	}
	input <- shr
	// wait for result before checking
	<-resultChan
	// check it's there
	a = hc.GetHealthyTabletStats(&querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA})
	mustMatch(t, want, a, "unexpected result")

	// update stats with a change that will change health array
	shr = &querypb.StreamHealthResponse{
		TabletAlias:               tablet.Alias,
		Target:                    &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:                   true,
		PrimaryTermStartTimestamp: 0,
		RealtimeStats:             &querypb.RealtimeStats{ReplicationLagSeconds: 35, CpuUsage: 0.2},
	}
	want = []*TabletHealth{{
		Tablet:               tablet,
		Target:               &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:              true,
		Stats:                &querypb.RealtimeStats{ReplicationLagSeconds: 35, CpuUsage: 0.2},
		PrimaryTermStartTime: 0,
	}}
	input <- shr
	// wait for result before checking
	<-resultChan
	// check it's there
	a = hc.GetHealthyTabletStats(&querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA})
	mustMatch(t, want, a, "unexpected result")

	// Grow the lag 1s per update, less than 3% each time, past a 2m high
	// watermark. Each update must refresh the healthy list, so the tablet
	// shows its latest lag and leaves the list once that lag is above 2m.
	prevHighLag := GetHighReplicationLagMinServing()
	t.Cleanup(func() { SetHighReplicationLagMinServing(prevHighLag) })
	SetHighReplicationLagMinServing(2 * time.Minute)
	replicaTarget := &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA}
	for lag := uint32(36); lag <= 125; lag++ {
		input <- &querypb.StreamHealthResponse{
			TabletAlias:   tablet.Alias,
			Target:        replicaTarget,
			Serving:       true,
			RealtimeStats: &querypb.RealtimeStats{ReplicationLagSeconds: lag, CpuUsage: 0.2},
		}
		<-resultChan
		a = hc.GetHealthyTabletStats(replicaTarget)
		if lag > 120 {
			assert.Empty(t, a, "tablet with %ds of lag must not be healthy", lag)
			continue
		}
		require.Len(t, a, 1, "tablet with %ds of lag must be healthy", lag)
		assert.Equal(t, lag, a[0].Stats.ReplicationLagSeconds,
			"healthy list has %ds of lag, want %ds", a[0].Stats.ReplicationLagSeconds, lag)
	}

	// Send the 35s update again so the steps below start from the list they expect.
	input <- shr
	<-resultChan
	a = hc.GetHealthyTabletStats(replicaTarget)
	mustMatch(t, want, a, "unexpected result")

	// add a second tablet
	tablet2 := createTestTablet(11, "cell", "host2")
	tablet2.Type = topodatapb.TabletType_REPLICA
	input2 := make(chan *querypb.StreamHealthResponse)
	createFakeConn(tablet2, input2)
	hc.AddTablet(tablet2)
	// there will be a first result, get and discard it
	<-resultChan

	shr2 := &querypb.StreamHealthResponse{
		TabletAlias:               tablet2.Alias,
		Target:                    &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:                   true,
		PrimaryTermStartTimestamp: 0,
		RealtimeStats:             &querypb.RealtimeStats{ReplicationLagSeconds: 10, CpuUsage: 0.2},
	}
	want2 := []*TabletHealth{{
		Tablet:               tablet,
		Target:               &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:              true,
		Stats:                &querypb.RealtimeStats{ReplicationLagSeconds: 35, CpuUsage: 0.2},
		PrimaryTermStartTime: 0,
	}, {
		Tablet:               tablet2,
		Target:               &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:              true,
		Stats:                &querypb.RealtimeStats{ReplicationLagSeconds: 10, CpuUsage: 0.2},
		PrimaryTermStartTime: 0,
	}}
	input2 <- shr2
	// wait for result
	<-resultChan
	a = hc.GetHealthyTabletStats(&querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA})
	assert.Len(t, a, 2, "Wrong number of results")
	if a[0].Tablet.Alias.Uid == 11 {
		a[0], a[1] = a[1], a[0]
	}
	mustMatch(t, want2, a, "unexpected result")

	shr2 = &querypb.StreamHealthResponse{
		TabletAlias:               tablet2.Alias,
		Target:                    &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:                   false,
		PrimaryTermStartTimestamp: 0,
		RealtimeStats:             &querypb.RealtimeStats{ReplicationLagSeconds: 10, CpuUsage: 0.2},
	}
	input2 <- shr2
	// wait for result
	<-resultChan
	a = hc.GetHealthyTabletStats(&querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA})
	assert.Len(t, a, 1, "Wrong number of results")

	// second tablet turns into a primary
	shr2 = &querypb.StreamHealthResponse{
		TabletAlias: tablet2.Alias,
		Target:      &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_PRIMARY},
		Serving:     true,

		PrimaryTermStartTimestamp: 10,

		RealtimeStats: &querypb.RealtimeStats{ReplicationLagSeconds: 0, CpuUsage: 0.2},
	}
	input2 <- shr2
	// wait for result
	<-resultChan
	// check we only have 1 healthy replica left
	a = hc.GetHealthyTabletStats(&querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA})
	mustMatch(t, want, a, "unexpected result")

	want2 = []*TabletHealth{{
		Tablet:               tablet2,
		Target:               &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_PRIMARY},
		Serving:              true,
		Stats:                &querypb.RealtimeStats{ReplicationLagSeconds: 0, CpuUsage: 0.2},
		PrimaryTermStartTime: 10,
	}}
	// check we have a primary now
	a = hc.GetHealthyTabletStats(&querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_PRIMARY})
	mustMatch(t, want2, a, "unexpected result")

	// reparent: old replica goes into primary
	shr = &querypb.StreamHealthResponse{
		TabletAlias:               tablet.Alias,
		Target:                    &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_PRIMARY},
		Serving:                   true,
		PrimaryTermStartTimestamp: 20,
		RealtimeStats:             &querypb.RealtimeStats{ReplicationLagSeconds: 0, CpuUsage: 0.2},
	}
	input <- shr
	<-resultChan
	want = []*TabletHealth{{
		Tablet:               tablet,
		Target:               &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_PRIMARY},
		Serving:              true,
		Stats:                &querypb.RealtimeStats{ReplicationLagSeconds: 0, CpuUsage: 0.2},
		PrimaryTermStartTime: 20,
	}}

	// check we lost all replicas, and primary is new one
	a = hc.GetHealthyTabletStats(&querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA})
	assert.Empty(t, a, "Wrong number of results")
	a = hc.GetHealthyTabletStats(&querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_PRIMARY})
	mustMatch(t, want, a, "unexpected result")

	// old primary sending an old ping should be ignored
	input2 <- shr2
	<-resultChan
	a = hc.GetHealthyTabletStats(&querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_PRIMARY})
	mustMatch(t, want, a, "unexpected result")
}

func TestPrimaryInOtherCell(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	ts := memorytopo.NewServer(ctx, "cell1", "cell2")
	defer ts.Close()
	hc := NewHealthCheck(ctx, 1*time.Millisecond, time.Hour, ts, "cell1", "cell1, cell2", nil)
	defer hc.Close()

	// add a tablet as primary in different cell
	tablet := createTestTablet(1, "cell2", "host1")
	tablet.Type = topodatapb.TabletType_PRIMARY
	input := make(chan *querypb.StreamHealthResponse)
	fc := createFakeConn(tablet, input)
	// create a channel and subscribe to healthcheck
	resultChan := hc.Subscribe("TestPrimaryInOtherCell")
	hc.AddTablet(tablet)
	// should get a result, but this will hang if multi-cell logic is broken
	// so wait and timeout
	ticker := time.NewTicker(1 * time.Second)
	select {
	case err := <-fc.cbErrCh:
		require.Failf(t, "Unexpected error", "%v", err)
	case <-resultChan:
	case <-ticker.C:
		require.Fail(t, "Timed out waiting for HealthCheck update")
	}

	shr := &querypb.StreamHealthResponse{
		TabletAlias:               tablet.Alias,
		Target:                    &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_PRIMARY},
		Serving:                   true,
		PrimaryTermStartTimestamp: 20,
		RealtimeStats:             &querypb.RealtimeStats{ReplicationLagSeconds: 0, CpuUsage: 0.2},
	}
	want := &TabletHealth{
		Tablet:               tablet,
		Target:               &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_PRIMARY},
		Serving:              true,
		Stats:                &querypb.RealtimeStats{ReplicationLagSeconds: 0, CpuUsage: 0.2},
		PrimaryTermStartTime: 20,
	}

	input <- shr
	ticker = time.NewTicker(1 * time.Second)
	select {
	case err := <-fc.cbErrCh:
		require.Failf(t, "Unexpected error", "%v", err)
	case got := <-resultChan:
		// check that we DO receive health check update for PRIMARY in other cell
		mustMatch(t, want, got, "Wrong TabletHealth data")
	case <-ticker.C:
		require.Fail(t, "Timed out waiting for HealthCheck update")
	}

	// check that PRIMARY tablet from other cell IS in healthy tablet list
	a := hc.GetHealthyTabletStats(&querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_PRIMARY})
	require.Len(t, a, 1)
	mustMatch(t, want, a[0], "Expecting healthy primary")
}

// TestLoadTabletsTrigger tests that we send the correct information on the load tablets trigger.
func TestLoadTabletsTrigger(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	// create a health check instance.
	hc := NewHealthCheck(ctx, time.Hour, time.Hour, nil, "", "", nil)
	defer hc.Close()

	ks := "keyspace"
	shard := "shard"
	// Add a tablet to the topology.
	tablet1 := &topodatapb.Tablet{
		Alias: &topodatapb.TabletAlias{
			Cell: "zone-1",
			Uid:  100,
		},
		Type:     topodatapb.TabletType_REPLICA,
		Hostname: "host1",
		PortMap: map[string]int32{
			"grpc": 123,
		},
		Keyspace: ks,
		Shard:    shard,
	}

	// We want to run updateHealth with a previous target that always
	// makes it trigger load Tablets.
	prevTarget := &querypb.Target{
		Keyspace:   ks,
		Shard:      shard,
		TabletType: topodatapb.TabletType_PRIMARY,
	}
	hc.AddTablet(tablet1)

	thc := hc.registeredHealthCheck(tablet1.Alias)
	require.NotNil(t, thc)

	numTriggers := 10
	for range numTriggers {
		// Since the previous target was a primary, and there are no other
		// primary tablets for the given keyspace shard, we will see the healtcheck
		// send on the loadTablets trigger. We just want to verify the information
		// there is correct.
		hc.updateHealth(thc, prevTarget, false, false)
	}

	ch := hc.GetLoadTabletsTrigger()
	require.Len(t, ch, numTriggers)
	for range numTriggers {
		// Read from the channel and verify we indeed have the right values.
		kss := <-ch
		require.Equal(t, ks, kss.Keyspace)
		require.Equal(t, shard, kss.Shard)
	}
	require.Empty(t, ch)
}

func TestReplicaInOtherCell(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	ts := memorytopo.NewServer(ctx, "cell1", "cell2")
	defer ts.Close()
	hc := NewHealthCheck(ctx, 1*time.Millisecond, time.Hour, ts, "cell1", "cell1, cell2", nil)
	defer hc.Close()

	// add a tablet as replica
	local := createTestTablet(1, "cell1", "host1")
	local.Type = topodatapb.TabletType_REPLICA
	input := make(chan *querypb.StreamHealthResponse)
	fc := createFakeConn(local, input)
	// create a channel and subscribe to healthcheck
	resultChan := hc.Subscribe("TestReplicaInOtherCell")
	hc.AddTablet(local)

	ticker := time.NewTicker(1 * time.Second)
	select {
	case err := <-fc.cbErrCh:
		require.Failf(t, "Unexpected error", "%v", err)
	case <-resultChan:
	case <-ticker.C:
		require.Fail(t, "Timed out waiting for HealthCheck update")
	}

	shr := &querypb.StreamHealthResponse{
		TabletAlias:               local.Alias,
		Target:                    &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:                   true,
		PrimaryTermStartTimestamp: 0,
		RealtimeStats:             &querypb.RealtimeStats{ReplicationLagSeconds: 10, CpuUsage: 0.2},
	}
	want := &TabletHealth{
		Tablet:               local,
		Target:               &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:              true,
		Stats:                &querypb.RealtimeStats{ReplicationLagSeconds: 10, CpuUsage: 0.2},
		PrimaryTermStartTime: 0,
	}

	input <- shr
	ticker = time.NewTicker(1 * time.Second)
	select {
	case err := <-fc.cbErrCh:
		require.Failf(t, "Unexpected error", "%v", err)
	case got := <-resultChan:
		// check that we DO receive health check update for REPLICA in other cell
		mustMatch(t, want, got, "Wrong TabletHealth data")
	case <-ticker.C:
		require.Fail(t, "Timed out waiting for HealthCheck update")
	}

	// add a tablet as replica in different cell
	remote := createTestTablet(2, "cell2", "host2")
	remote.Type = topodatapb.TabletType_REPLICA
	input2 := make(chan *querypb.StreamHealthResponse)
	fc2 := createFakeConn(remote, input2)
	// create a channel and subscribe to healthcheck
	resultChan2 := hc.Subscribe("TestReplicaInOtherCell")
	hc.AddTablet(remote)
	// should get a result, but this will hang if multi-cell logic is broken
	// so wait and timeout
	ticker = time.NewTicker(1 * time.Second)
	select {
	case err := <-fc2.cbErrCh:
		require.Failf(t, "Unexpected error", "%v", err)
	case <-resultChan2:
	case <-ticker.C:
		require.Fail(t, "Timed out waiting for HealthCheck update")
	}

	shr2 := &querypb.StreamHealthResponse{
		TabletAlias:               remote.Alias,
		Target:                    &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:                   true,
		PrimaryTermStartTimestamp: 0,
		RealtimeStats:             &querypb.RealtimeStats{ReplicationLagSeconds: 10, CpuUsage: 0.2},
	}
	want2 := &TabletHealth{
		Tablet:               remote,
		Target:               &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:              true,
		Stats:                &querypb.RealtimeStats{ReplicationLagSeconds: 10, CpuUsage: 0.2},
		PrimaryTermStartTime: 0,
	}

	input2 <- shr2
	ticker = time.NewTicker(1 * time.Second)
	select {
	case err := <-fc.cbErrCh:
		require.Failf(t, "Unexpected error", "%v", err)
	case got := <-resultChan2:
		// check that we DO receive health check update for REPLICA in other cell
		mustMatch(t, want2, got, "Wrong TabletHealth data")
	case <-ticker.C:
		require.Fail(t, "Timed out waiting for HealthCheck update")
	}

	// check that only REPLICA tablet from cell1 is in healthy tablet list
	a := hc.GetHealthyTabletStats(&querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA})
	require.Len(t, a, 1)
	mustMatch(t, want, a[0], "Expecting healthy local replica")
}

func TestCellAliases(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	ts := memorytopo.NewServer(ctx, "cell1", "cell2")
	defer ts.Close()
	hc := NewHealthCheck(ctx, 1*time.Millisecond, time.Hour, ts, "cell1", "cell1, cell2", nil)
	defer hc.Close()

	cellsAlias := &topodatapb.CellsAlias{
		Cells: []string{"cell1", "cell2"},
	}
	require.NoError(t, ts.CreateCellsAlias(t.Context(), "region1", cellsAlias), "failed to create cell alias")
	defer deleteCellsAlias(t, ts, "region1")

	// add a tablet as replica in diff cell, same region
	tablet := createTestTablet(1, "cell2", "host2")
	tablet.Type = topodatapb.TabletType_REPLICA
	input := make(chan *querypb.StreamHealthResponse)
	fc := createFakeConn(tablet, input)
	// create a channel and subscribe to healthcheck
	resultChan := hc.Subscribe("TestCellAliases")
	hc.AddTablet(tablet)
	// should get a result, but this will hang if cell alias logic is broken
	// so wait and timeout
	ticker := time.NewTicker(1 * time.Second)
	select {
	case err := <-fc.cbErrCh:
		require.Failf(t, "Unexpected error", "%v", err)
	case <-resultChan:
	case <-ticker.C:
		require.Fail(t, "Timed out waiting for HealthCheck update")
	}

	shr := &querypb.StreamHealthResponse{
		TabletAlias:               tablet.Alias,
		Target:                    &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:                   true,
		PrimaryTermStartTimestamp: 0,
		RealtimeStats:             &querypb.RealtimeStats{ReplicationLagSeconds: 10, CpuUsage: 0.2},
	}
	want := []*TabletHealth{{
		Tablet:               tablet,
		Target:               &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		Serving:              true,
		Stats:                &querypb.RealtimeStats{ReplicationLagSeconds: 10, CpuUsage: 0.2},
		PrimaryTermStartTime: 0,
	}}

	input <- shr
	ticker = time.NewTicker(1 * time.Second)
	select {
	case err := <-fc.cbErrCh:
		require.Failf(t, "Unexpected error", "%v", err)
	case <-resultChan:
	case <-ticker.C:
		require.Fail(t, "Timed out waiting for HealthCheck update")
	}

	// check it's there
	a := hc.GetHealthyTabletStats(&querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA})
	mustMatch(t, want, a, "Wrong TabletHealth data")
}

func TestHealthCheckChecksGrpcPort(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	ts := memorytopo.NewServer(ctx, "cell")
	defer ts.Close()
	hc := createTestHc(ctx, ts)
	defer hc.Close()

	tablet := createTestTablet(0, "cell", "a")
	tablet.PortMap["grpc"] = 0
	resultChan := hc.Subscribe("TestHealthCheckChecksGrpcPort")

	// AddTablet should not add the tablet because port is 0
	hc.AddTablet(tablet)

	select {
	case result := <-resultChan:
		assert.Nil(t, result, "healthCheck received result: %v", result)
	case <-time.After(2 * time.Millisecond):
		// No response after timeout. Success.
	}
}

func TestTemplate(t *testing.T) {
	defer utils.EnsureNoLeaks(t)
	TabletURLTemplateString = "http://{{.GetTabletHostPort}}"
	ParseTabletURLTemplateFromFlag()

	tablet := topo.NewTablet(0, "cell", "a")
	ts := []*TabletHealth{
		{
			Tablet:               tablet,
			Target:               &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
			Serving:              false,
			Stats:                &querypb.RealtimeStats{ReplicationLagSeconds: 1, CpuUsage: 0.3},
			PrimaryTermStartTime: 0,
		},
	}
	tcs := &TabletsCacheStatus{
		Cell:         "cell",
		Target:       &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		TabletsStats: ts,
	}
	templ := template.New("")
	templ, err := templ.Parse(healthCheckTemplate)
	require.NoError(t, err, "error parsing template: %v", err)
	wr := &bytes.Buffer{}
	err = templ.Execute(wr, []*TabletsCacheStatus{tcs})
	require.NoError(t, err, "error executing template: %v", err)
}

// TestHealthCheckImplSubscriberName tests that we have the subscirber name in the healthcheck.
func TestHealthCheckImplSubscriberName(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	hc := NewHealthCheck(ctx, 1*time.Millisecond, time.Hour, nil, "", "", nil)
	defer hc.Close()

	subsName := "SubscriberName1"
	subsName2 := "SubscriberName2"
	ch := hc.Subscribe(subsName)
	ch2 := hc.Subscribe(subsName2)

	subsNames := maps.Values(hc.subscribers)
	slices.Sort(subsNames)
	require.Len(t, subsNames, 2, "expected 2 subscribers")
	require.Equal(t, []string{subsName, subsName2}, subsNames, "unexpected subscribers")

	hc.Unsubscribe(ch)
	subsNames = maps.Values(hc.subscribers)
	require.Len(t, subsNames, 1, "expected 1 subscriber")
	require.Equal(t, []string{subsName2}, subsNames, "unexpected subscribers")

	hc.Unsubscribe(ch2)
	subsNames = maps.Values(hc.subscribers)
	require.Empty(t, subsNames, "expected no subscribers")
}

func TestDebugURLFormatting(t *testing.T) {
	defer utils.EnsureNoLeaks(t)
	TabletURLTemplateString = "https://{{.GetHostNameLevel 0}}.bastion.{{.Tablet.Alias.Cell}}.corp"
	ParseTabletURLTemplateFromFlag()

	tablet := topo.NewTablet(0, "cell", "host.dc.domain")
	ts := []*TabletHealth{
		{
			Tablet:               tablet,
			Target:               &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
			Serving:              false,
			Stats:                &querypb.RealtimeStats{ReplicationLagSeconds: 1, CpuUsage: 0.3},
			PrimaryTermStartTime: 0,
		},
	}
	tcs := &TabletsCacheStatus{
		Cell:         "cell",
		Target:       &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA},
		TabletsStats: ts,
	}
	templ := template.New("")
	templ, err := templ.Parse(healthCheckTemplate)
	require.NoError(t, err, "error parsing template")
	wr := &bytes.Buffer{}
	err = templ.Execute(wr, []*TabletsCacheStatus{tcs})
	require.NoError(t, err, "error executing template")
	expectedURL := `"https://host.bastion.cell.corp"`
	require.Contains(t, wr.String(), expectedURL, "output missing formatted URL")
}

// TestConcurrentUpdates tests that concurrent updates from the HealthCheck implementation aren't dropped.
// Added in response to https://github.com/vitessio/vitess/issues/17629.
func TestConcurrentUpdates(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	// reset error counters
	hcErrorCounters.ResetAll()
	ts := memorytopo.NewServer(ctx, "cell")
	defer ts.Close()
	hc := createTestHc(ctx, ts)
	// close healthcheck
	defer hc.Close()

	// Subscribe to the healthcheck
	// Make the receiver keep track of the updates received.
	ch := hc.Subscribe("TestConcurrentUpdates")
	var totalCount atomic.Int32
	go func() {
		for range ch {
			totalCount.Add(1)
			// Simulate a somewhat slow consumer.
			time.Sleep(100 * time.Millisecond)
		}
	}()

	// Run multiple updates really quickly
	// one after the other.
	totalUpdates := 10
	for range totalUpdates {
		hc.broadcast(&TabletHealth{})
	}
	// Unsubscribe from the healthcheck
	// and verify we process all the updates eventually.
	hc.Unsubscribe(ch)
	defer close(ch)
	require.Eventuallyf(t, func() bool {
		return totalUpdates == int(totalCount.Load())
	}, 5*time.Second, 100*time.Millisecond, "expected all updates to be processed")
}

// TestHealthCheckBufferFull tests that we print the stack trace when the buffer gets full.
func TestHealthCheckBufferFull(t *testing.T) {
	origPrintStack := printStack
	defer func() {
		printStack = origPrintStack
		hcChannelFullCounter.Reset()
	}()

	ctx := utils.LeakCheckContext(t)
	hcChannelFullCounter.Reset()
	// Create a new healthcheck.
	hc := NewHealthCheck(ctx, time.Hour, time.Hour, nil, "", "", nil)
	defer hc.Close()

	// Create a subscriber
	ch := hc.Subscribe("TestHealthCheckBufferFull")
	defer hc.Unsubscribe(ch)

	// Send many broadcasting updates that the user doesn't consume.
	// See that we print the stack trace.
	var printStackCalled atomic.Bool
	printStack = func() {
		printStackCalled.Store(true)
	}
	hcUpdateCount := 2050
	for range hcUpdateCount {
		hc.broadcast(&TabletHealth{Tablet: topo.NewTablet(0, "cell", "host")})
	}

	// Check in the end that we have the print stack called.
	require.True(t, printStackCalled.Load(), "expected printStack to be called")
	require.Greater(t, int(hcChannelFullCounter.Get()), 1, "expected hcChannelFullCounter to be greater than 1")
}

func tabletDialer(ctx context.Context, tablet *topodatapb.Tablet, _ grpcclient.FailFast) (queryservice.QueryService, error) {
	connMapMu.Lock()
	defer connMapMu.Unlock()

	key := TabletToMapKey(tablet)
	if qs, ok := connMap[key]; ok {
		return qs, nil
	}
	return nil, fmt.Errorf("tablet %v not found", key)
}

func createTestHc(ctx context.Context, ts *topo.Server) *HealthCheckImpl {
	return NewHealthCheck(ctx, 1*time.Millisecond, time.Hour, ts, "cell", "", nil)
}

type fakeConn struct {
	queryservice.QueryService
	tablet *topodatapb.Tablet
	// If fixedResult is set, the channels are not used.
	fixedResult *querypb.StreamHealthResponse
	// hcChan should be an unbuffered channel which holds the tablet's next health response.
	hcChan chan *querypb.StreamHealthResponse
	// errCh is either an unbuffered channel which holds the stream error to return, or nil.
	errCh chan error
	// cbErrCh is a channel which receives errors returned from the supplied callback.
	cbErrCh chan error
	// releaseOnCancel, if non-nil, parks a canceled stream until the channel
	// is closed and then makes it return ctx.Err() like a real gRPC stream,
	// instead of returning nil right away.
	releaseOnCancel        chan struct{}
	releaseOnCallbackError chan struct{}

	mu       sync.Mutex
	canceled bool
}

func createFakeConn(tablet *topodatapb.Tablet, c chan *querypb.StreamHealthResponse) *fakeConn {
	connMapMu.Lock()
	defer connMapMu.Unlock()
	key := TabletToMapKey(tablet)
	conn := &fakeConn{
		QueryService: fakes.ErrorQueryService,
		tablet:       tablet,
		hcChan:       c,
		cbErrCh:      make(chan error, 1),
	}
	connMap[key] = conn
	return conn
}

// StreamHealth implements queryservice.QueryService.
func (fc *fakeConn) StreamHealth(ctx context.Context, callback func(shr *querypb.StreamHealthResponse) error) error {
	if fc.fixedResult != nil {
		return callback(fc.fixedResult)
	}
	for {
		select {
		case shr := <-fc.hcChan:
			if err := callback(shr); err != nil {
				if err == io.EOF {
					return nil
				}
				select {
				case fc.cbErrCh <- err:
				case <-ctx.Done():
				}
				if fc.releaseOnCallbackError != nil {
					<-fc.releaseOnCallbackError
				}
				return err
			}
		case err := <-fc.errCh:
			return err
		case <-ctx.Done():
			fc.mu.Lock()
			fc.canceled = true
			fc.mu.Unlock()
			if fc.releaseOnCancel != nil {
				<-fc.releaseOnCancel
				return ctx.Err()
			}
			return nil
		}
	}
}

func (fc *fakeConn) isCanceled() bool {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	return fc.canceled
}

func (fc *fakeConn) resetCanceledFlag() {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	fc.canceled = false
}

func checkErrorCounter(keyspace, shard string, tabletType topodatapb.TabletType, want int64) error {
	statsKey := []string{keyspace, shard, topoproto.TabletTypeLString(tabletType)}
	name := strings.Join(statsKey, ".")
	got, ok := hcErrorCounters.Counts()[name]
	if !ok {
		return errors.New("hcErrorCounters not correctly initialized")
	}
	if got != want {
		return fmt.Errorf("wrong value for hcErrorCounters got = %v, want = %v", got, want)
	}
	return nil
}

func createFixedHealthConn(tablet *topodatapb.Tablet, fixedResult *querypb.StreamHealthResponse) *fakeConn {
	key := TabletToMapKey(tablet)
	conn := &fakeConn{
		QueryService: fakes.ErrorQueryService,
		tablet:       tablet,
		fixedResult:  fixedResult,
	}
	connMapMu.Lock()
	defer connMapMu.Unlock()
	connMap[key] = conn
	return conn
}

func createTestTablet(uid uint32, cell, host string) *topodatapb.Tablet {
	tablet := topo.NewTablet(uid, cell, host)
	tablet.PortMap["vt"] = 1
	tablet.PortMap["grpc"] = 2
	tablet.Keyspace = "k"
	tablet.Shard = "s"
	return tablet
}

var mustMatch = utils.MustMatchFn(".Conn" /* ignored fields*/)

func deleteCellsAlias(t *testing.T, ts *topo.Server, alias string) {
	if err := ts.DeleteCellsAlias(t.Context(), alias); err != nil {
		t.Logf("DeleteCellsAlias(%s) failed: %v", alias, err)
	}
}

// TestGetHealthyTabletStatsDoesNotBlockOnHealthCheckLock verifies that routing
// reads do not wait on hc.mu, which health updates hold while recomputing the
// healthy lists (including topo lookups for cell aliases).
func TestGetHealthyTabletStatsDoesNotBlockOnHealthCheckLock(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	ts := memorytopo.NewServer(ctx, "cell")
	defer ts.Close()
	hc := createTestHc(ctx, ts)
	defer hc.Close()

	tablet := createTestTablet(0, "cell", "a")
	tablet.Type = topodatapb.TabletType_PRIMARY
	input := make(chan *querypb.StreamHealthResponse)
	createFakeConn(tablet, input)
	hc.AddTablet(tablet)
	input <- &querypb.StreamHealthResponse{
		TabletAlias:               tablet.Alias,
		Target:                    &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_PRIMARY},
		Serving:                   true,
		PrimaryTermStartTimestamp: 10,
		RealtimeStats:             &querypb.RealtimeStats{},
	}
	target := &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_PRIMARY}
	require.Eventually(t, func() bool {
		return len(hc.GetHealthyTabletStats(target)) == 1
	}, 30*time.Second, time.Millisecond)

	hc.mu.Lock()
	result := make(chan []*TabletHealth, 1)
	go func() { result <- hc.GetHealthyTabletStats(target) }()
	var ths []*TabletHealth
	// assert, not require: a failure must still reach Unlock, or hc.Close deadlocks.
	returned := assert.Eventually(t, func() bool {
		select {
		case ths = <-result:
			return true
		default:
			return false
		}
	}, 30*time.Second, time.Millisecond, "GetHealthyTabletStats blocked while hc.mu was held")
	hc.mu.Unlock()

	require.True(t, returned)
	require.Len(t, ths, 1)
	assert.True(t, topoproto.TabletAliasEqual(tablet.Alias, ths[0].Tablet.Alias))
}

// TestGetHealthyTabletStatsReturnsCopy pins that callers own the result. The
// published list is shared by lock-free readers, and the gateway shuffles the
// result and runs slices.DeleteFunc on it.
func TestGetHealthyTabletStatsReturnsCopy(t *testing.T) {
	bhc := newBenchHealthCheck(t, 3)
	target := &querypb.Target{Keyspace: "k", Shard: "s", TabletType: topodatapb.TabletType_REPLICA}

	clear(bhc.hc.GetHealthyTabletStats(target))

	ths := bhc.hc.GetHealthyTabletStats(target)
	require.Len(t, ths, 3)
	for _, th := range ths {
		require.NotNil(t, th)
	}
}

// TestGetHealthyTabletStatsDuringHealthUpdates runs lock-free readers against the
// primary replacement and replica recompute publish paths, so -race covers them.
func TestGetHealthyTabletStatsDuringHealthUpdates(t *testing.T) {
	bhc := newBenchHealthCheck(t, 3)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var empty atomic.Int64
	var wg sync.WaitGroup
	for _, tabletType := range []topodatapb.TabletType{topodatapb.TabletType_PRIMARY, topodatapb.TabletType_REPLICA} {
		target := &querypb.Target{Keyspace: "k", Shard: "s", TabletType: tabletType}
		for range 4 {
			wg.Go(func() {
				for ctx.Err() == nil {
					ths := bhc.hc.GetHealthyTabletStats(target)
					if len(ths) == 0 {
						empty.Add(1)
					}
					for _, th := range ths {
						_ = th.Stats.ReplicationLagSeconds
					}
				}
			})
		}
	}
	for n := range uint32(2000) {
		require.True(t, bhc.send(ctx, int(n)%len(bhc.tablets), n%5))
	}
	cancel()
	wg.Wait()
	assert.Zero(t, empty.Load(), "a reader saw an empty healthy list")
}

// pausingFilter is a TabletFilter that pauses the topology watcher once, right before
// it calls the healthcheck about a tablet.
type pausingFilter struct {
	once   sync.Once
	paused chan struct{}
	resume chan struct{}
}

func (f *pausingFilter) IsIncluded(*topodatapb.Tablet) bool {
	f.once.Do(func() {
		close(f.paused)
		<-f.resume
	})
	return true
}

// TestHealthCheckCloseDuringTopologyUpdate verifies that Close doesn't deadlock with a topology
// watcher that is about to report a change, and that subscribers don't hear about that change.
func TestHealthCheckCloseDuringTopologyUpdate(t *testing.T) {
	for _, tc := range []struct {
		name string
		// known is whether the healthcheck has the tablet before the change.
		known  bool
		change func(ctx context.Context, ts *topo.Server, tablet *topodatapb.Tablet) error
	}{
		{
			name: "add tablet",
			change: func(ctx context.Context, ts *topo.Server, tablet *topodatapb.Tablet) error {
				return ts.CreateTablet(ctx, tablet)
			},
		},
		{
			name:  "remove tablet",
			known: true,
			change: func(ctx context.Context, ts *topo.Server, tablet *topodatapb.Tablet) error {
				return ts.DeleteTablet(ctx, tablet.Alias)
			},
		},
		{
			name:  "replace tablet",
			known: true,
			change: func(ctx context.Context, ts *topo.Server, tablet *topodatapb.Tablet) error {
				_, err := ts.UpdateTabletFields(ctx, tablet.Alias, func(tablet *topodatapb.Tablet) error {
					tablet.PortMap["grpc"]++
					return nil
				})
				return err
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			ts := memorytopo.NewServer(ctx, "cell")
			t.Cleanup(ts.Close)
			hc := createTestHc(ctx, ts)

			// Replace the watcher with one that hasn't started yet, so that the
			// first thing it does on its goroutine is to report the change.
			hc.topoWatchers[0].Stop()
			tw := NewTopologyWatcher(ctx, ts, hc, nil, "cell", time.Hour, true)
			hc.topoWatchers = []*TopologyWatcher{tw}

			tablet := createTestTablet(0, "cell", "a")
			createFakeConn(tablet, make(chan *querypb.StreamHealthResponse))
			if tc.known {
				require.NoError(t, ts.CreateTablet(ctx, tablet))
				tw.loadTablets()
				require.NotNil(t, hc.registeredHealthCheck(tablet.Alias))
			}
			require.NoError(t, tc.change(ctx, ts, tablet))

			updates := hc.Subscribe(t.Name())
			filter := &pausingFilter{paused: make(chan struct{}), resume: make(chan struct{})}
			tw.tabletFilter = filter
			tw.Start()
			<-filter.paused

			closed := make(chan error, 1)
			go func() { closed <- hc.Close() }()
			// Stop cancels this context, then waits for the watcher.
			<-tw.ctx.Done()
			close(filter.resume)

			select {
			case err := <-closed:
				require.NoError(t, err)
			case <-time.After(30 * time.Second):
				require.FailNow(t, "Close deadlocked with the topology watcher")
			}

			update, open := <-updates
			assert.Nil(t, update, "subscriber received an update after Close started")
			assert.False(t, open, "Close left the subscriber's channel open")
		})
	}
}
