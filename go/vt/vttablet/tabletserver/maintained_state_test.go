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
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/fakesqldb"
	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/vt/mysqlctl"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	vttimepb "vitess.io/vitess/go/vt/proto/vttime"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/maintained"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/maintained/checksum"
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
	t.Run("checksum tables without the engine", func(t *testing.T) {
		tsv := newMaintainedTestServer(t)
		err := tsv.initMaintainedState(maintainedStateFlags{cfg: maintained.DefaultConfig(), checksumTables: []string{"t1"}})
		require.ErrorContains(t, err, "requires --maintained-state")
		assert.Nil(t, tsv.maintained)
	})
	t.Run("checksum tables", func(t *testing.T) {
		tsv := newMaintainedTestServer(t)
		require.NoError(t, tsv.initMaintainedState(maintainedStateFlags{enabled: true, cfg: maintained.DefaultConfig(), checksumTables: []string{"t1", " t2", ""}}))
		var keys []string
		for _, s := range tsv.maintained.Status() {
			keys = append(keys, s.Key)
		}
		assert.Equal(t, []string{"checksum/t1", "checksum/t2"}, keys)

		tsv = newMaintainedTestServer(t)
		require.NoError(t, tsv.initMaintainedState(maintainedStateFlags{enabled: true, cfg: maintained.DefaultConfig(), checksumTables: []string{"t1:1000"}}))
		for _, bad := range []string{"t1:", "t1:0", "t1:x", ":10"} {
			err := newMaintainedTestServer(t).initMaintainedState(maintainedStateFlags{enabled: true, cfg: maintained.DefaultConfig(), checksumTables: []string{bad}})
			require.Error(t, err, bad)
		}

		err := newMaintainedTestServer(t).initMaintainedState(maintainedStateFlags{enabled: true, cfg: maintained.DefaultConfig(), checksumTables: []string{"t1", "t1"}})
		require.Error(t, err)
	})
	t.Run("checksum tables of a keyspace", func(t *testing.T) {
		// A tablet keeps the tables of its own keyspace and the unqualified
		// ones, and not another keyspace's.
		tsv := newMaintainedTestServer(t)
		flags := maintainedStateFlags{
			enabled:        true,
			cfg:            maintained.DefaultConfig(),
			checksumTables: []string{"commerce.product", "customer.customer:1000", "customer.corder", "audit"},
			keyspace:       "customer",
		}
		require.NoError(t, tsv.initMaintainedState(flags))
		var keys []string
		for _, s := range tsv.maintained.Status() {
			keys = append(keys, s.Key)
		}
		assert.Equal(t, []string{"checksum/audit", "checksum/corder", "checksum/customer"}, keys)

		// The same table, qualified and not, is one instance twice.
		flags.checksumTables = []string{"customer.t1", "t1"}
		err := newMaintainedTestServer(t).initMaintainedState(flags)
		require.Error(t, err)
	})
	t.Run("checkpoint dir", func(t *testing.T) {
		t.Setenv("VTDATAROOT", t.TempDir())
		off := maintainedStateFlags{cfg: maintained.DefaultConfig()}
		assert.Empty(t, off.checkpointDir(7))
		on := maintainedStateFlags{cfg: maintained.DefaultConfig(), checkpoints: true}
		assert.Equal(t, filepath.Join(mysqlctl.TabletDir(7), "maintained-state"), on.checkpointDir(7))
		on.cfg.CheckpointDir = "/elsewhere"
		assert.Equal(t, "/elsewhere", on.checkpointDir(7))

		// The engine creates the directory, owner only.
		dir := filepath.Join(t.TempDir(), "cp")
		flags := maintainedStateFlags{enabled: true, cfg: maintained.DefaultConfig()}
		flags.cfg.CheckpointDir = dir
		require.NoError(t, newMaintainedTestServer(t).initMaintainedState(flags))
		fi, err := os.Stat(dir)
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0o700), fi.Mode().Perm())
	})
	t.Run("on", func(t *testing.T) {
		tsv := newMaintainedTestServer(t)
		require.NoError(t, tsv.initMaintainedState(maintainedStateFlags{enabled: true, cfg: maintained.DefaultConfig()}))
		require.NotNil(t, tsv.maintained)
		assert.Equal(t, maintainedEngine(tsv.maintained), tsv.sm.maintained)

		w := httptest.NewRecorder()
		tsv.maintained.ServeStatus(w, httptest.NewRequest(http.MethodGet, "/debug/maintained", nil))
		assert.Equal(t, http.StatusOK, w.Code)
		assert.JSONEq(t, "[]", w.Body.String())
	})
}

func TestTabletServerMaintainedCapture(t *testing.T) {
	tsv := newMaintainedTestServer(t)
	require.NoError(t, tsv.initMaintainedState(maintainedStateFlags{cfg: maintained.DefaultConfig()}))
	_, err := tsv.MaintainedCapture(t.Context(), &tabletmanagerdatapb.MaintainedCaptureRequest{Key: "checksum/t1"})
	require.ErrorContains(t, err, "maintained state is off")
	assert.Equal(t, vtrpcpb.Code_FAILED_PRECONDITION, vterrors.Code(err))

	tsv = newMaintainedTestServer(t)
	require.NoError(t, tsv.initMaintainedState(maintainedStateFlags{enabled: true, cfg: maintained.DefaultConfig(), checksumTables: []string{"t1"}}))
	for _, tc := range []struct {
		req  *tabletmanagerdatapb.MaintainedCaptureRequest
		code vtrpcpb.Code
	}{
		{&tabletmanagerdatapb.MaintainedCaptureRequest{Key: "checksum"}, vtrpcpb.Code_INVALID_ARGUMENT},
		{&tabletmanagerdatapb.MaintainedCaptureRequest{Key: "checksum/t1", Position: "bogus"}, vtrpcpb.Code_INVALID_ARGUMENT},
		{&tabletmanagerdatapb.MaintainedCaptureRequest{Key: "checksum/t1", Timeout: &vttimepb.Duration{Nanos: -1}}, vtrpcpb.Code_INVALID_ARGUMENT},
		{&tabletmanagerdatapb.MaintainedCaptureRequest{Key: "checksum/nope"}, vtrpcpb.Code_NOT_FOUND},
	} {
		_, err := tsv.MaintainedCapture(t.Context(), tc.req)
		assert.Equal(t, tc.code, vterrors.Code(err), "%v: %v", tc.req, err)
	}
}

func TestParseChecksumTable(t *testing.T) {
	for _, tc := range []struct {
		entry    string
		spec     checksum.Spec
		keyspace string
	}{
		{"t1", checksum.Spec{Table: "t1"}, ""},
		{"t1 : 1000", checksum.Spec{Table: "t1", BucketWidth: 1000}, ""},
		{"commerce.t1", checksum.Spec{Table: "t1"}, "commerce"},
		{" commerce . t1:10", checksum.Spec{Table: "t1", BucketWidth: 10}, "commerce"},
		{"t1:#1024", checksum.Spec{Table: "t1", HashBuckets: 1024}, ""},
		{"commerce.t1: #2", checksum.Spec{Table: "t1", HashBuckets: 2}, "commerce"},
	} {
		spec, keyspace, err := parseChecksumTable(tc.entry)
		require.NoError(t, err, tc.entry)
		assert.Equal(t, tc.spec, spec, tc.entry)
		assert.Equal(t, tc.keyspace, keyspace, tc.entry)
	}
	for _, bad := range []string{".t1", "ks.", "ks.:10", "t1:#", "t1:#1", "t1:#4097", "t1:#x", "t1:#-5"} {
		_, _, err := parseChecksumTable(bad)
		assert.Error(t, err, bad)
	}
}

func TestMaintainedCaptureHandler(t *testing.T) {
	tsv := newMaintainedTestServer(t)
	require.NoError(t, tsv.initMaintainedState(maintainedStateFlags{enabled: true, cfg: maintained.DefaultConfig(), checksumTables: []string{"t1"}}))
	for _, tc := range []struct {
		query string
		code  int
	}{
		{"", http.StatusBadRequest},
		{"key=checksum", http.StatusBadRequest},
		{"key=checksum/t1/x/y", http.StatusBadRequest},
		{"key=checksum/t1&timeout=bogus", http.StatusBadRequest},
		{"key=checksum/t1&position=bogus", http.StatusBadRequest},
		{"key=checksum/nope", http.StatusNotFound},
		// The engine was never opened, so t1 isn't serving.
		{"key=checksum/t1", http.StatusServiceUnavailable},
		{"key=checksum/t1&timeout=10ms&position=MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5", http.StatusServiceUnavailable},
	} {
		t.Run(tc.query, func(t *testing.T) {
			w := httptest.NewRecorder()
			tsv.maintained.ServeCapture(w, httptest.NewRequest(http.MethodGet, "/debug/maintained/capture?"+tc.query, nil))
			assert.Equal(t, tc.code, w.Code, w.Body.String())
		})
	}
}
