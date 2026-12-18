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

package maintained

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/mysql/sqlerror"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/base"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/throttlerapp"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/vstreamer"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/vstreamer/testenv"
)

// exporters numbers test exporters. servenv.NewExporter returns the same
// counters for a name it has seen, so a test that runs again in the same
// process (go test -count) would see its last run's counts.
var exporters atomic.Int64

// testExporter returns an exporter whose name starts with name and is new
// in this process.
func testExporter(name string) *servenv.Exporter {
	return servenv.NewExporter(fmt.Sprintf("%s%d", name, exporters.Add(1)), "Tablet")
}

// newStatsEngine returns an open engine with cfg, its stats exported under
// name, streaming from streamer.
func newStatsEngine(t *testing.T, name string, cfg Config, streamer Streamer, m Maintainer) *Engine {
	t.Helper()
	e, err := NewEngine(cfg, streamer, env.TabletEnv.Config().DB.FilteredWithDB(), testenv.DBName, sqlparser.NewTestParser())
	require.NoError(t, err)
	e.ExportStats(testExporter(name))
	e.Register(m)
	e.Open(topodatapb.TabletType_PRIMARY)
	t.Cleanup(e.Close)
	return e
}

func statusOf(e *Engine, key Key) Status {
	for _, s := range e.Status() {
		if s.Key == key.String() {
			return s
		}
	}
	return Status{}
}

// TestEngineMissingTable checks that an instance of a table that doesn't
// exist waits quietly for it: its seed is retried, but counted and logged as
// failed only once, and it serves once the table is created.
func TestEngineMissingTable(t *testing.T) {
	t.Cleanup(func() { exec(t, "drop table if exists mt10") })
	cfg := testConfig()
	cfg.MinRetryDelay, cfg.MaxRetryDelay = 10*time.Millisecond, 50*time.Millisecond
	e := newStatsEngine(t, "MaintainedMissingTableTest", cfg, vse, &rowCountMaintainer{})
	key := rowCountSpec{table: "mt10"}.Key()
	require.NoError(t, e.Add(rowCountSpec{table: "mt10"}))
	waitFor(t, e, key, func(s Status) bool { return s.Reason == ReasonTableMissing && s.Failures >= 3 })
	assert.Contains(t, statusOf(e, key).LastErr, "doesn't exist")
	assert.EqualValues(t, 1, e.stats.seedFailures.Get())

	exec(t, "create table mt10 (id bigint primary key)", "insert into mt10 values (1)")
	waitServing(t, e, key)
}

// TestEngineUnsupported checks that a seed that fails with UnsupportedError,
// even wrapped, is retried only every MaxReseedDelay.
func TestEngineUnsupported(t *testing.T) {
	exec(t, "create table mt11 (id bigint primary key)")
	t.Cleanup(func() { exec(t, "drop table if exists mt11") })
	cfg := testConfig()
	cfg.MaxReseedDelay = time.Hour
	var seeds atomic.Int32
	e := newStatsEngine(t, "MaintainedUnsupportedTest", cfg, vse, &rowCountMaintainer{seedHook: func(context.Context, *SeedSource) error {
		seeds.Add(1)
		return vterrors.Wrap(UnsupportedError(errors.New("too many buckets")), "table mt11")
	}})
	key := rowCountSpec{table: "mt11"}.Key()
	require.NoError(t, e.Add(rowCountSpec{table: "mt11"}))
	waitReason(t, e, key, ReasonUnsupported)
	time.Sleep(300 * time.Millisecond)
	s := statusOf(e, key)
	assert.Equal(t, 1, s.Failures)
	assert.NotEmpty(t, s.NextSeed)
	assert.EqualValues(t, 1, seeds.Load())
	assert.EqualValues(t, 1, e.stats.seedFailures.Get())
}

// purgingStreamer fails its first stream as MySQL does when the binary logs
// it needs are purged, then streams normally.
type purgingStreamer struct {
	inner  Streamer
	failed atomic.Bool
}

func (p *purgingStreamer) StreamInProcess(ctx context.Context, start replication.Position, filter *binlogdatapb.Filter,
	app throttlerapp.Name, send vstreamer.InProcessSendFunc, options *binlogdatapb.VStreamOptions,
) error {
	if !p.failed.Swap(true) {
		err := sqlerror.NewSQLError(sqlerror.ERMasterFatalReadingBinlog, sqlerror.SSUnknownSQLState,
			"Cannot replicate because the source purged required binary logs.")
		return vterrors.Wrapf(err, "stream (at source tablet) error @ %v", start)
	}
	return p.inner.StreamInProcess(ctx, start, filter, app, send, options)
}

// TestEngineBinlogsPurged checks that a stream that can't continue because
// the binary logs are purged reseeds its members after the first failure,
// rather than retrying MaxStreamFailures times.
func TestEngineBinlogsPurged(t *testing.T) {
	exec(t, "create table mt12 (id bigint primary key)", "insert into mt12 values (1)")
	t.Cleanup(func() { exec(t, "drop table if exists mt12") })
	cfg := testConfig()
	cfg.MaxStreamFailures = 100
	e := newStatsEngine(t, "MaintainedBinlogsPurgedTest", cfg, &purgingStreamer{inner: vse}, &rowCountMaintainer{})
	key := rowCountSpec{table: "mt12"}.Key()
	require.NoError(t, e.Add(rowCountSpec{table: "mt12"}))
	deadline := time.Now().Add(30 * time.Second)
	for e.stats.invalidations.Counts()[string(ReasonBinlogsPurged)] == 0 {
		require.True(t, time.Now().Before(deadline), "never invalidated: %+v", e.Status())
		time.Sleep(10 * time.Millisecond)
	}
	exec(t, "insert into mt12 values (2)")
	waitCaughtUp(t, e, key, currentPosition(t))
	n, err := e.AppliedPosition(key)
	require.NoError(t, err)
	assert.False(t, n.IsZero())
}

// TestEngineSeedWaitsForThrottler checks that a seed doesn't start while the
// throttler refuses it, that the instance's status says it is throttled, and
// that the seed runs once the throttler lets it.
func TestEngineSeedWaitsForThrottler(t *testing.T) {
	exec(t, "create table mt13 (id bigint primary key)", "insert into mt13 values (1)")
	t.Cleanup(func() { exec(t, "drop table if exists mt13") })
	var seeds atomic.Int32
	e, err := NewEngine(testConfig(), vse, env.TabletEnv.Config().DB.FilteredWithDB(), testenv.DBName, sqlparser.NewTestParser())
	require.NoError(t, err)
	e.ExportStats(testExporter("MaintainedThrottlerTest"))
	// A client without a throttler refuses only this app.
	e.SetThrottler(throttle.NewBackgroundClient(nil, throttlerapp.MaintainedStateName, base.UndefinedScope))
	e.throttleApp = throttlerapp.TestingAlwaysThrottledName
	e.Register(&rowCountMaintainer{seedHook: func(context.Context, *SeedSource) error {
		seeds.Add(1)
		return nil
	}})
	e.Open(topodatapb.TabletType_PRIMARY)
	t.Cleanup(e.Close)
	key := rowCountSpec{table: "mt13"}.Key()
	require.NoError(t, e.Add(rowCountSpec{table: "mt13"}))

	waitFor(t, e, key, func(s Status) bool { return s.Throttled })
	time.Sleep(600 * time.Millisecond)
	assert.Zero(t, seeds.Load())
	assert.EqualValues(t, 1, e.stats.seedsThrottled.Get())
	assert.Equal(t, StateSeeding.String(), statusOf(e, key).State)

	e.mu.Lock()
	e.throttleApp = throttlerapp.MaintainedStateName
	e.mu.Unlock()
	waitServing(t, e, key)
	assert.False(t, statusOf(e, key).Throttled)
	assert.EqualValues(t, 1, seeds.Load())
}

// throttlingStreamer passes its streams to inner, but has the throttler refuse
// every app the throttler doesn't exempt, as it would while a replica lags.
type throttlingStreamer struct {
	inner Streamer
	apps  sync.Map
}

func (p *throttlingStreamer) StreamInProcess(ctx context.Context, start replication.Position, filter *binlogdatapb.Filter,
	app throttlerapp.Name, send vstreamer.InProcessSendFunc, options *binlogdatapb.VStreamOptions,
) error {
	p.apps.Store(app, true)
	if !throttlerapp.ExemptFromChecks(app.String()) {
		app = throttlerapp.TestingAlwaysThrottledName
	}
	return p.inner.StreamInProcess(ctx, start, filter, app, send, options)
}

// TestEngineStreamNotThrottled checks that the engine's stream keeps going
// while the throttler refuses everything it doesn't exempt.
func TestEngineStreamNotThrottled(t *testing.T) {
	exec(t, "create table mt30 (id bigint primary key)", "insert into mt30 values (1)")
	t.Cleanup(func() { exec(t, "drop table if exists mt30") })
	ts := &throttlingStreamer{inner: vse}
	e := newStatsEngine(t, "MaintainedStreamNotThrottledTest", testConfig(), ts, &rowCountMaintainer{})
	key := rowCountSpec{table: "mt30"}.Key()
	require.NoError(t, e.Add(rowCountSpec{table: "mt30"}))
	waitServing(t, e, key)
	exec(t, "insert into mt30 values (2)")
	waitCaughtUp(t, e, key, currentPosition(t))
	_, ok := ts.apps.Load(throttlerapp.MaintainedStateStreamName)
	assert.True(t, ok)
}
