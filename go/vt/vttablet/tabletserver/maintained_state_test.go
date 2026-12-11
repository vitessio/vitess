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

package tabletserver

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/fakesqldb"
	"vitess.io/vitess/go/stats"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/maintained"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/tabletenv"
)

// testMaintained records the state manager's calls to the maintained-state
// engine.
type testMaintained struct {
	calls []string
}

func (m *testMaintained) Open(tabletType topodatapb.TabletType) {
	m.calls = append(m.calls, "open "+tabletType.String())
}

func (m *testMaintained) Close() { m.calls = append(m.calls, "close") }

func TestStateManagerMaintained(t *testing.T) {
	sm := newTestStateManager()
	defer sm.StopService()
	m := &testMaintained{}
	sm.maintained = m

	require.NoError(t, sm.SetServingType(topodatapb.TabletType_PRIMARY, testNow, StateServing, ""))
	require.NoError(t, sm.SetServingType(topodatapb.TabletType_REPLICA, testNow, StateServing, ""))
	require.NoError(t, sm.SetServingType(topodatapb.TabletType_REPLICA, testNow, StateNotServing, ""))
	require.NoError(t, sm.SetServingType(topodatapb.TabletType_RDONLY, testNow, StateServing, ""))
	require.NoError(t, sm.SetServingType(topodatapb.TabletType_RDONLY, testNow, StateNotConnected, ""))
	assert.Equal(t, []string{
		"open PRIMARY",
		// Opening for a new type reseeds; the engine closes itself first.
		"open REPLICA",
		"close",
		"open RDONLY",
		"close",
	}, m.calls)
}

func newMaintainedTestServer(t *testing.T) *TabletServer {
	t.Helper()
	db := fakesqldb.New(t)
	t.Cleanup(db.Close)
	cfg := tabletenv.NewDefaultConfig()
	cfg.DB = newDBConfigs(db)
	srvTopoCounts := stats.NewCountersWithSingleLabel("", "Resilient srvtopo server operations", "type")
	return NewTabletServer(t.Context(), vtenv.NewTestEnv(), "MaintainedStateTest", cfg, memorytopo.NewServer(t.Context(), ""), &topodatapb.TabletAlias{}, srvTopoCounts)
}

func TestInitMaintainedState(t *testing.T) {
	t.Run("off", func(t *testing.T) {
		tsv := newMaintainedTestServer(t)
		require.NoError(t, tsv.initMaintainedState(maintainedStateFlags{cfg: maintained.DefaultConfig()}))
		assert.Nil(t, tsv.maintained)
		assert.Nil(t, tsv.sm.maintained)
	})
	t.Run("invalid", func(t *testing.T) {
		tsv := newMaintainedTestServer(t)
		cfg := maintained.DefaultConfig()
		cfg.MaxConcurrentSeeds = 0
		err := tsv.initMaintainedState(maintainedStateFlags{enabled: true, cfg: cfg})
		require.ErrorContains(t, err, "max concurrent seeds")
		assert.Nil(t, tsv.maintained)
		assert.Nil(t, tsv.sm.maintained)
	})
	t.Run("on", func(t *testing.T) {
		tsv := newMaintainedTestServer(t)
		require.NoError(t, tsv.initMaintainedState(maintainedStateFlags{enabled: true, cfg: maintained.DefaultConfig()}))
		require.NotNil(t, tsv.maintained)
		assert.Equal(t, maintainedEngine(tsv.maintained), tsv.sm.maintained)

		w := httptest.NewRecorder()
		maintainedStatusHandler(tsv.maintained, w, httptest.NewRequest(http.MethodGet, "/debug/maintained", nil))
		assert.Equal(t, http.StatusOK, w.Code)
		assert.JSONEq(t, "[]", w.Body.String())
	})
}
