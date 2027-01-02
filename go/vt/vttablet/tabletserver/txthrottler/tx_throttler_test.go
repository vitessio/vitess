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

package txthrottler

// Commands to generate the mocks for this test.
//go:generate mockgen -destination mock_healthcheck_test.go -package txthrottler -mock_names "HealthCheck=MockHealthCheck" vitess.io/vitess/go/vt/discovery HealthCheck
//go:generate mockgen -destination mock_throttler_test.go -package txthrottler vitess.io/vitess/go/vt/throttler Throttler

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"vitess.io/vitess/go/vt/discovery"
	"vitess.io/vitess/go/vt/throttler"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/tabletenv"

	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
)

func TestDisabledThrottler(t *testing.T) {
	cfg := tabletenv.NewDefaultConfig()
	cfg.EnableTxThrottler = false
	env := tabletenv.NewEnv(vtenv.NewTestEnv(), cfg, t.Name())
	throttler := NewTxThrottler(env, nil)
	throttler.InitDBConfig(&querypb.Target{
		Keyspace: "keyspace",
		Shard:    "shard",
	})
	require.NoError(t, throttler.Open())
	assert.False(t, throttler.Throttle(0, "some-workload"))
	throttlerImpl, _ := throttler.(*txThrottler)
	assert.Zero(t, throttlerImpl.throttlerRunning.Get())
	throttler.Close()
}

func TestEnabledThrottler(t *testing.T) {
	ctx := t.Context()
	mockCtrl := gomock.NewController(t)
	defer mockCtrl.Finish()

	defer resetTxThrottlerFactories()
	ts := memorytopo.NewServer(ctx, "cell1", "cell2")

	mockHealthCheck := NewMockHealthCheck(mockCtrl)
	hcCall1 := mockHealthCheck.EXPECT().Subscribe("TxThrottler")
	hcCall1.Do(func(string) {})
	hcCall2 := mockHealthCheck.EXPECT().RegisterStats()
	hcCall2.Do(func() {})
	hcCall2.After(hcCall1)
	hcCall3 := mockHealthCheck.EXPECT().Close()
	hcCall3.After(hcCall2)
	healthCheckFactory = func(ctx context.Context, topoServer *topo.Server, cell, keyspace, shard string, cellsToWatch []string) (discovery.HealthCheck, error) {
		return mockHealthCheck, nil
	}

	mockThrottler := NewMockThrottler(mockCtrl)
	throttlerFactory = func(name, unit string, threadCount int, maxRate int64, maxReplicationLagConfig throttler.MaxReplicationLagModuleConfig) (throttler.Throttler, error) {
		assert.Equal(t, 1, threadCount)
		return mockThrottler, nil
	}

	var calls []*gomock.Call

	call := mockThrottler.EXPECT().UpdateConfiguration(gomock.Any(), true /* copyZeroValues */)
	calls = append(calls, call)

	// 1
	call = mockThrottler.EXPECT().Throttle(0)
	call.Return(0 * time.Second)
	calls = append(calls, call)

	tabletStats := &discovery.TabletHealth{
		Target: &querypb.Target{
			Cell:       "cell1",
			TabletType: topodatapb.TabletType_REPLICA,
		},
	}

	call = mockThrottler.EXPECT().RecordReplicationLag(gomock.Any(), tabletStats)
	calls = append(calls, call)

	// 2
	call = mockThrottler.EXPECT().Throttle(0)
	call.Return(1 * time.Second)
	calls = append(calls, call)

	// 3
	// Nothing gets mocked here because the order of evaluation in txThrottler.Throttle() evaluates first
	// whether the priority allows for throttling or not, so no need to mock calls in mockThrottler.Throttle()

	// 4
	// Nothing gets mocked here because the order of evaluation in txThrottlerStateImpl.Throttle() evaluates first
	// whether there is lag or not, so no call to the underlying mockThrottler is issued.

	call = mockThrottler.EXPECT().Close()
	calls = append(calls, call)

	for i := 1; i < len(calls); i++ {
		calls[i].After(calls[i-1])
	}

	cfg := tabletenv.NewDefaultConfig()
	cfg.EnableTxThrottler = true
	cfg.TxThrottlerTabletTypes = &topoproto.TabletTypeListFlag{topodatapb.TabletType_REPLICA}

	env := tabletenv.NewEnv(vtenv.NewTestEnv(), cfg, t.Name())
	throttler := NewTxThrottler(env, ts)
	throttlerImpl, _ := throttler.(*txThrottler)
	assert.NotNil(t, throttlerImpl)
	throttler.InitDBConfig(&querypb.Target{
		Cell:     "cell1",
		Keyspace: "keyspace",
		Shard:    "shard",
	})

	require.NoError(t, throttlerImpl.Open())
	throttlerStateImpl, ok := throttlerImpl.state.(*txThrottlerStateImpl)
	assert.True(t, ok)
	assert.Equal(t, map[topodatapb.TabletType]bool{topodatapb.TabletType_REPLICA: true}, throttlerStateImpl.tabletTypes)
	assert.Equal(t, int64(1), throttlerImpl.throttlerRunning.Get())

	// Stop the go routine that keeps updating the cached  shard's max lag to prevent it from changing the value in a
	// way that will interfere with how we manipulate that value in our tests to evaluate different cases:
	throttlerStateImpl.done <- true

	// 1 should not throttle due to return value of underlying Throttle(), despite high lag
	throttlerStateImpl.maxLag.Store(20)
	assert.False(t, throttlerImpl.Throttle(100, "some-workload"))
	assert.Equal(t, int64(1), throttlerImpl.requestsTotal.Counts()["some-workload"])
	assert.Zero(t, throttlerImpl.requestsThrottled.Counts()["some-workload"])

	throttlerImpl.state.StatsUpdate(tabletStats) // This calls replication lag thing
	assert.Equal(t, map[string]int64{"cell1.REPLICA": 1}, throttlerImpl.healthChecksReadTotal.Counts())
	assert.Equal(t, map[string]int64{"cell1.REPLICA": 1}, throttlerImpl.healthChecksRecordedTotal.Counts())
	rdonlyTabletStats := &discovery.TabletHealth{
		Target: &querypb.Target{
			Cell:       "cell2",
			TabletType: topodatapb.TabletType_RDONLY,
		},
	}
	// This call should not be forwarded to the go/vt/throttlerImpl.Throttler object.
	throttlerImpl.state.StatsUpdate(rdonlyTabletStats)
	assert.Equal(t, map[string]int64{"cell1.REPLICA": 1, "cell2.RDONLY": 1}, throttlerImpl.healthChecksReadTotal.Counts())
	assert.Equal(t, map[string]int64{"cell1.REPLICA": 1}, throttlerImpl.healthChecksRecordedTotal.Counts())

	// 2 should throttle due to return value of underlying Throttle(), high lag & priority = 100
	assert.True(t, throttlerImpl.Throttle(100, "some-workload"))
	assert.Equal(t, int64(2), throttlerImpl.requestsTotal.Counts()["some-workload"])
	assert.Equal(t, int64(1), throttlerImpl.requestsThrottled.Counts()["some-workload"])

	// 3 should not throttle despite return value of underlying Throttle() and high lag, due to priority = 0
	assert.False(t, throttlerImpl.Throttle(0, "some-workload"))
	assert.Equal(t, int64(3), throttlerImpl.requestsTotal.Counts()["some-workload"])
	assert.Equal(t, int64(1), throttlerImpl.requestsThrottled.Counts()["some-workload"])

	// 4 should not throttle despite return value of underlying Throttle() and priority = 100, due to low lag
	throttlerStateImpl.maxLag.Store(1)
	assert.False(t, throttler.Throttle(100, "some-workload"))
	assert.Equal(t, int64(4), throttlerImpl.requestsTotal.Counts()["some-workload"])
	assert.Equal(t, int64(1), throttlerImpl.requestsThrottled.Counts()["some-workload"])

	throttler.Close()
	assert.Zero(t, throttlerImpl.throttlerRunning.Get())
}

// TestUpdateMaxLagTickerLowTargetLag verifies that a target replication lag of 1
// second, which passes config verification, does not make the updateMaxLag
// goroutine build a time.NewTicker with a non-positive interval and panic the
// tablet. The old code computed TargetReplicationLagSec/2, which rounds down to 0
// for a target of 1.
func TestUpdateMaxLagTickerLowTargetLag(t *testing.T) {
	ctx := t.Context()
	mockCtrl := gomock.NewController(t)
	defer mockCtrl.Finish()

	defer resetTxThrottlerFactories()
	ts := memorytopo.NewServer(ctx, "cell1")

	mockHealthCheck := NewMockHealthCheck(mockCtrl)
	mockHealthCheck.EXPECT().Subscribe("TxThrottler").AnyTimes()
	mockHealthCheck.EXPECT().RegisterStats().AnyTimes()
	mockHealthCheck.EXPECT().Close().AnyTimes()
	healthCheckFactory = func(ctx context.Context, topoServer *topo.Server, cell, keyspace, shard string, cellsToWatch []string) (discovery.HealthCheck, error) {
		return mockHealthCheck, nil
	}

	mockThrottler := NewMockThrottler(mockCtrl)
	mockThrottler.EXPECT().UpdateConfiguration(gomock.Any(), true /* copyZeroValues */).AnyTimes()
	mockThrottler.EXPECT().MaxLag(gomock.Any()).Return(uint32(0)).AnyTimes()
	mockThrottler.EXPECT().Close().AnyTimes()
	throttlerFactory = func(name, unit string, threadCount int, maxRate int64, maxReplicationLagConfig throttler.MaxReplicationLagModuleConfig) (throttler.Throttler, error) {
		return mockThrottler, nil
	}

	cfg := tabletenv.NewDefaultConfig()
	cfg.EnableTxThrottler = true
	cfg.TxThrottlerTabletTypes = &topoproto.TabletTypeListFlag{topodatapb.TabletType_REPLICA}
	// A target replication lag of 1s is accepted by Verify (it only rejects < 1).
	cfg.TxThrottlerConfig.Get().TargetReplicationLagSec = 1

	env := tabletenv.NewEnv(vtenv.NewTestEnv(), cfg, t.Name())
	throttler := NewTxThrottler(env, ts)
	throttlerImpl, ok := throttler.(*txThrottler)
	require.True(t, ok)
	throttler.InitDBConfig(&querypb.Target{
		Cell:     "cell1",
		Keyspace: "keyspace",
		Shard:    "shard",
	})

	// Open starts the updateMaxLag goroutine, which builds the ticker immediately.
	// Close blocks until that goroutine has terminated, so a non-positive ticker
	// interval panics within this test rather than being lost in a background crash.
	require.NoError(t, throttlerImpl.Open())
	throttler.Close()
	assert.Zero(t, throttlerImpl.throttlerRunning.Get())
}

// fakeHealthCheck is a healthcheck whose updates are sent by the test. Like the real
// one, it closes its subscriber channel when it is closed.
type fakeHealthCheck struct {
	discovery.HealthCheck
	cells  []string
	ch     chan *discovery.TabletHealth
	closed bool
}

func (hc *fakeHealthCheck) Subscribe(string) chan *discovery.TabletHealth { return hc.ch }

func (hc *fakeHealthCheck) RegisterStats() {}

func (hc *fakeHealthCheck) Close() error {
	hc.closed = true
	close(hc.ch)
	return nil
}

// newCellsRefreshEnv must be called outside of the synctest bubble, because the stats of
// an Env start a goroutine that never exits.
func newCellsRefreshEnv(t *testing.T) tabletenv.Env {
	cfg := tabletenv.NewDefaultConfig()
	cfg.EnableTxThrottler = true
	return tabletenv.NewEnv(vtenv.NewTestEnv(), cfg, t.Name())
}

// cellsRefreshTest is an open throttler that finds its cells in the topology.
// It must be used in a synctest bubble, and the fields that aren't atomic must only be
// read after synctest.Wait().
type cellsRefreshTest struct {
	throttler *txThrottler

	// healthChecks has every healthcheck that the throttler created, oldest first.
	healthChecks []*fakeHealthCheck
	// failHealthCheck makes the creation of a healthcheck fail.
	failHealthCheck atomic.Bool
	// recorded counts the replication lag records that reached the throttler.
	recorded int
	// throttlerClosed is set when the wrapped throttler is closed.
	throttlerClosed bool
}

func newCellsRefreshTest(t *testing.T, env tabletenv.Env, topoServer *topo.Server) *cellsRefreshTest {
	test := &cellsRefreshTest{}

	t.Cleanup(resetTxThrottlerFactories)
	healthCheckFactory = func(ctx context.Context, topoServer *topo.Server, cell, keyspace, shard string, cellsToWatch []string) (discovery.HealthCheck, error) {
		if test.failHealthCheck.Load() {
			return nil, errors.New("can't create the healthcheck")
		}
		hc := &fakeHealthCheck{cells: cellsToWatch, ch: make(chan *discovery.TabletHealth, 1)}
		test.healthChecks = append(test.healthChecks, hc)
		return hc, nil
	}

	mockThrottler := NewMockThrottler(gomock.NewController(t))
	mockThrottler.EXPECT().UpdateConfiguration(gomock.Any(), true /* copyZeroValues */).AnyTimes()
	mockThrottler.EXPECT().MaxLag(gomock.Any()).Return(uint32(0)).AnyTimes()
	mockThrottler.EXPECT().RecordReplicationLag(gomock.Any(), gomock.Any()).Do(func(time.Time, *discovery.TabletHealth) { test.recorded++ }).AnyTimes()
	mockThrottler.EXPECT().Close().Do(func() { test.throttlerClosed = true }).AnyTimes()
	throttlerFactory = func(name, unit string, threadCount int, maxRate int64, maxReplicationLagConfig throttler.MaxReplicationLagModuleConfig) (throttler.Throttler, error) {
		return mockThrottler, nil
	}

	test.throttler = NewTxThrottler(env, topoServer).(*txThrottler)
	test.throttler.InitDBConfig(&querypb.Target{
		Cell:     "cell1",
		Keyspace: "keyspace",
		Shard:    "shard",
	})
	require.NoError(t, test.throttler.Open())
	t.Cleanup(test.throttler.Close)
	return test
}

// waitForRefresh advances the fake clock past the next refresh of the cells.
func (test *cellsRefreshTest) waitForRefresh() {
	time.Sleep(test.throttler.config.TxThrottlerTopoRefreshInterval)
	synctest.Wait()
}

// requireLagRecorded sends an update to the newest healthcheck and requires that it
// reaches the wrapped throttler.
func (test *cellsRefreshTest) requireLagRecorded(t *testing.T, msg string) {
	t.Helper()
	before := test.recorded
	test.healthChecks[len(test.healthChecks)-1].ch <- &discovery.TabletHealth{
		Target: &querypb.Target{Cell: "cell1", TabletType: topodatapb.TabletType_REPLICA},
	}
	synctest.Wait()
	require.Equal(t, before+1, test.recorded, msg)
}

// TestLagRecordedAfterCellsRefresh verifies that the throttler still records
// replication lag after it refreshed its cells from the topology, both when the cells
// changed and when the topology couldn't be read.
func TestLagRecordedAfterCellsRefresh(t *testing.T) {
	t.Run("cells changed", func(t *testing.T) {
		env := newCellsRefreshEnv(t)
		synctest.Test(t, func(t *testing.T) {
			ts := memorytopo.NewServer(t.Context(), "cell1", "cell2")
			test := newCellsRefreshTest(t, env, ts)
			test.requireLagRecorded(t, "lag must be recorded before the refresh")

			// Refresh twice, because the throttler must survive more than one change.
			for _, cell := range []string{"cell3", "cell4"} {
				require.NoError(t, ts.CreateCellInfo(t.Context(), cell, &topodatapb.CellInfo{}))
				test.waitForRefresh()
				test.requireLagRecorded(t, "lag must be recorded after adding "+cell)
			}

			require.Len(t, test.healthChecks, 3)
			assert.True(t, test.healthChecks[0].closed)
			assert.True(t, test.healthChecks[1].closed)
			assert.False(t, test.healthChecks[2].closed)
			assert.Equal(t, []string{"cell1", "cell2", "cell3", "cell4"}, test.healthChecks[2].cells)
		})
	})

	t.Run("topology read failed", func(t *testing.T) {
		env := newCellsRefreshEnv(t)
		synctest.Test(t, func(t *testing.T) {
			ts, factory := memorytopo.NewServerAndFactory(t.Context(), "cell1", "cell2")
			test := newCellsRefreshTest(t, env, ts)
			test.requireLagRecorded(t, "lag must be recorded before the refresh")

			factory.SetError(errors.New("topology is unavailable"))
			test.waitForRefresh()
			test.requireLagRecorded(t, "lag must be recorded after a failed topology read")

			factory.SetError(nil)
			test.waitForRefresh()
			test.requireLagRecorded(t, "lag must be recorded after the topology recovered")

			// The cells never changed, so the first healthcheck must still be in use.
			require.Len(t, test.healthChecks, 1)
			assert.False(t, test.healthChecks[0].closed)
		})
	})
}

// TestCellsRefreshRetriesHealthCheck verifies that the next refresh starts a
// healthcheck if the previous one had to close the old healthcheck but couldn't start
// a new one.
func TestCellsRefreshRetriesHealthCheck(t *testing.T) {
	env := newCellsRefreshEnv(t)
	synctest.Test(t, func(t *testing.T) {
		ts := memorytopo.NewServer(t.Context(), "cell1", "cell2")
		test := newCellsRefreshTest(t, env, ts)

		require.NoError(t, ts.CreateCellInfo(t.Context(), "cell3", &topodatapb.CellInfo{}))
		test.failHealthCheck.Store(true)
		test.waitForRefresh()
		require.Len(t, test.healthChecks, 1)
		require.True(t, test.healthChecks[0].closed)

		test.failHealthCheck.Store(false)
		test.waitForRefresh()
		require.Len(t, test.healthChecks, 2)
		test.requireLagRecorded(t, "lag must be recorded after the retry")
	})
}

// blockingFactory is a topology whose directory listings wait for unblock while block
// is set.
type blockingFactory struct {
	topo.Factory
	block   atomic.Bool
	unblock chan struct{}
}

func (f *blockingFactory) Create(cell, serverAddr, root string) (topo.Conn, error) {
	conn, err := f.Factory.Create(cell, serverAddr, root)
	return &blockingConn{Conn: conn, factory: f}, err
}

type blockingConn struct {
	topo.Conn
	factory *blockingFactory
}

func (c *blockingConn) ListDir(ctx context.Context, dirPath string, full bool) ([]topo.DirEntry, error) {
	if c.factory.block.Load() {
		<-c.factory.unblock
	}
	return c.Conn.ListDir(ctx, dirPath, full)
}

// TestCloseDuringCellsRefresh verifies that Close waits for a refresh that is still
// reading the topology. Otherwise the refresh could replace the healthcheck after Close
// returned, and nothing would ever close the replacement.
func TestCloseDuringCellsRefresh(t *testing.T) {
	env := newCellsRefreshEnv(t)
	synctest.Test(t, func(t *testing.T) {
		_, memoryFactory := memorytopo.NewServerAndFactory(t.Context(), "cell1", "cell2")
		factory := &blockingFactory{Factory: memoryFactory, unblock: make(chan struct{})}
		ts, err := topo.NewWithFactory(factory, "" /* serverAddress */, "" /* root */)
		require.NoError(t, err)
		test := newCellsRefreshTest(t, env, ts)

		factory.block.Store(true)
		test.waitForRefresh()

		closed := make(chan struct{})
		go func() {
			defer close(closed)
			test.throttler.Close()
		}()
		synctest.Wait()
		assert.False(t, test.healthChecks[0].closed, "the healthcheck must not be closed during a refresh")
		assert.False(t, test.throttlerClosed, "the throttler must not be closed during a refresh")

		close(factory.unblock)
		<-closed
		synctest.Wait()
		assert.True(t, test.throttlerClosed)
		for i, hc := range test.healthChecks {
			assert.True(t, hc.closed, "healthcheck %d was never closed", i)
		}
	})
}

func TestFetchKnownCells(t *testing.T) {
	ctx := t.Context()
	{
		ts := memorytopo.NewServer(ctx, "cell1", "cell2")
		cells := fetchKnownCells(t.Context(), ts, &querypb.Target{Cell: "cell1"})
		assert.Equal(t, []string{"cell1", "cell2"}, cells)
	}
	{
		ts := memorytopo.NewServer(ctx)
		cells := fetchKnownCells(t.Context(), ts, &querypb.Target{Cell: "cell1"})
		assert.Equal(t, []string{"cell1"}, cells)
	}
}

func TestDryRunThrottler(t *testing.T) {
	cfg := tabletenv.NewDefaultConfig()
	env := tabletenv.NewEnv(vtenv.NewTestEnv(), cfg, t.Name())

	testCases := []struct {
		Name                           string
		txThrottlerStateShouldThrottle bool
		throttlerDryRun                bool
		expectedResult                 bool
	}{
		{Name: "Real run throttles when txThrottlerStateImpl says it should", txThrottlerStateShouldThrottle: true, throttlerDryRun: false, expectedResult: true},
		{Name: "Real run does not throttle when txThrottlerStateImpl says it should not", txThrottlerStateShouldThrottle: false, throttlerDryRun: false, expectedResult: false},
		{Name: "Dry run does not throttle when txThrottlerStateImpl says it should", txThrottlerStateShouldThrottle: true, throttlerDryRun: true, expectedResult: false},
		{Name: "Dry run does not throttle when txThrottlerStateImpl says it should not", txThrottlerStateShouldThrottle: false, throttlerDryRun: true, expectedResult: false},
	}

	for _, aTestCase := range testCases {
		theTestCase := aTestCase

		t.Run(theTestCase.Name, func(t *testing.T) {
			aTxThrottler := &txThrottler{
				config: &tabletenv.TabletConfig{
					EnableTxThrottler: true,
					TxThrottlerDryRun: theTestCase.throttlerDryRun,
				},
				state:             &mockTxThrottlerState{shouldThrottle: theTestCase.txThrottlerStateShouldThrottle},
				throttlerRunning:  env.Exporter().NewGauge("TransactionThrottlerRunning", "transaction throttler running state"),
				requestsTotal:     env.Exporter().NewCountersWithSingleLabel("TransactionThrottlerRequests", "transaction throttler requests", "workload"),
				requestsThrottled: env.Exporter().NewCountersWithSingleLabel("TransactionThrottlerThrottled", "transaction throttler requests throttled", "workload"),
			}

			assert.Equal(t, theTestCase.expectedResult, aTxThrottler.Throttle(100, "some-workload"))
		})
	}
}

type mockTxThrottlerState struct {
	shouldThrottle bool
}

func (t *mockTxThrottlerState) deallocateResources() {
}

func (t *mockTxThrottlerState) StatsUpdate(tabletStats *discovery.TabletHealth) {
}

func (t *mockTxThrottlerState) throttle() bool {
	return t.shouldThrottle
}
