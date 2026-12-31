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

package srvtopo

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"maps"
	"reflect"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/safehtml/template"

	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/vt/key"
	"vitess.io/vitess/go/vt/log/logtest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
)

// TestGetSrvKeyspace will test we properly return updated SrvKeyspace.
func TestGetSrvKeyspace(t *testing.T) {
	ctx := t.Context()
	ts, factory := memorytopo.NewServerAndFactory(ctx, "test_cell")
	srvTopoCacheTTL = 200 * time.Millisecond
	srvTopoCacheRefresh = 80 * time.Millisecond
	defer func() {
		srvTopoCacheTTL = 1 * time.Second
		srvTopoCacheRefresh = 1 * time.Second
	}()

	counts := stats.NewCountersWithSingleLabel("", "Resilient srvtopo server operations", "type")
	rs := NewResilientServer(ctx, ts, counts)

	// Ask for a not-yet-created keyspace
	_, err := rs.GetSrvKeyspace(t.Context(), "test_cell", "test_ks")
	require.Truef(t, topo.IsErrType(err, topo.NoNode), "expected topo.NoNode error, got: %v", err)

	// Wait until the cached error expires.
	time.Sleep(srvTopoCacheRefresh + 10*time.Millisecond)

	// Set SrvKeyspace with value
	want := &topodatapb.SrvKeyspace{}
	err = ts.UpdateSrvKeyspace(t.Context(), "test_cell", "test_ks", want)
	require.NoError(t, err, "UpdateSrvKeyspace(test_cell, test_ks, %s) failed", want)

	// wait until we get the right value
	var got *topodatapb.SrvKeyspace
	expiry := time.Now().Add(srvTopoCacheRefresh - 20*time.Millisecond)
	for {
		ctx, cancel := context.WithCancel(t.Context())
		got, err = rs.GetSrvKeyspace(ctx, "test_cell", "test_ks")
		cancel()

		require.NoError(t, err)
		if proto.Equal(want, got) {
			break
		}
		if time.Now().After(expiry) {
			require.Failf(t, "timeout", "GetSrvKeyspace() timeout = %+v, want %+v", got, want)
		}
		time.Sleep(2 * time.Millisecond)
	}

	// Update the value and check it again to verify that the watcher
	// is still up and running
	want = &topodatapb.SrvKeyspace{Partitions: []*topodatapb.SrvKeyspace_KeyspacePartition{{ServedType: topodatapb.TabletType_REPLICA}}}
	err = ts.UpdateSrvKeyspace(t.Context(), "test_cell", "test_ks", want)
	require.NoError(t, err, "UpdateSrvKeyspace(test_cell, test_ks, %s) failed", want)

	// Wait a bit to give the watcher enough time to update the value.
	time.Sleep(10 * time.Millisecond)
	got, err = rs.GetSrvKeyspace(t.Context(), "test_cell", "test_ks")
	require.NoError(t, err)
	require.True(t, proto.Equal(want, got), "GetSrvKeyspace() = %+v, want %+v", got, want)

	// make sure the HTML template works
	funcs := map[string]any{}
	maps.Copy(funcs, StatusFuncs)
	templ := template.New("").Funcs(funcs)
	templ, err = templ.Parse(TopoTemplate)
	require.NoError(t, err)
	wr := &bytes.Buffer{}
	if err := templ.Execute(wr, rs.CacheStatus()); err != nil {
		require.NoError(t, err)
	}

	// Now delete the SrvKeyspace, wait until we get the error.
	if err := ts.DeleteSrvKeyspace(t.Context(), "test_cell", "test_ks"); err != nil {
		require.NoError(t, err)
	}
	expiry = time.Now().Add(5 * time.Second)
	for {
		_, err = rs.GetSrvKeyspace(t.Context(), "test_cell", "test_ks")
		if topo.IsErrType(err, topo.NoNode) {
			break
		}
		if time.Now().After(expiry) {
			require.Fail(t, "timeout waiting for no keyspace error")
		}
		time.Sleep(time.Millisecond)
	}

	// Now send an updated real value, see it come through.
	keyRange, err := key.ParseShardingSpec("-")
	if err != nil || len(keyRange) != 1 {
		require.Failf(t, "ParseShardingSpec failed", "Expected non error and only one element. Got err: %v, len(%v)", err, len(keyRange))
	}

	want = &topodatapb.SrvKeyspace{
		Partitions: []*topodatapb.SrvKeyspace_KeyspacePartition{
			{
				ServedType: topodatapb.TabletType_PRIMARY,
				ShardReferences: []*topodatapb.ShardReference{
					{
						Name:     "-",
						KeyRange: keyRange[0],
					},
				},
			},
		},
	}

	err = ts.UpdateSrvKeyspace(t.Context(), "test_cell", "test_ks", want)
	require.NoError(t, err, "UpdateSrvKeyspace(test_cell, test_ks, %s) failed", want)
	expiry = time.Now().Add(5 * time.Second)
	updateTime := time.Now()
	for {
		got, err = rs.GetSrvKeyspace(t.Context(), "test_cell", "test_ks")
		if err == nil && proto.Equal(want, got) {
			break
		}
		if time.Now().After(expiry) {
			require.Fail(t, "timeout waiting for new keyspace value")
		}
		time.Sleep(time.Millisecond)
	}

	// Now simulate a topo service error and see that the last value is
	// cached for at least half of the expected ttl.
	errorTestStart := time.Now()
	errorReqsBefore := counts.Counts()[errorCategory]
	forceErr := topo.NewError(topo.Timeout, "test topo error")
	logs := logtest.Capture(t, slog.LevelInfo)
	factory.SetError(forceErr)

	expiry = time.Now().Add(srvTopoCacheTTL / 2)
	for {
		got, err = rs.GetSrvKeyspace(t.Context(), "test_cell", "test_ks")
		if err != nil || !proto.Equal(want, got) {
			// On a slow test machine it is possible that we never end up
			// verifying the value is cached because it could take too long to
			// even get into this loop... so log this as an informative message
			// but don't fail the test
			if time.Now().After(expiry) {
				t.Logf("test execution was too slow -- caching was not verified")
				break
			}

			assert.Failf(t, "keyspace not cached", "expected keyspace to be cached for at least %s seconds, got error %v", time.Since(updateTime), err)
		}

		if time.Now().After(expiry) {
			break
		}

		time.Sleep(time.Millisecond)
	}

	// Now wait for the TTL to expire and we should get the expected error
	expiry = time.Now().Add(1 * time.Second)
	for {
		_, err = rs.GetSrvKeyspace(t.Context(), "test_cell", "test_ks")
		if err != nil || err == forceErr {
			break
		}

		if time.Now().After(expiry) {
			require.Fail(t, "timed out waiting for error to be returned")
		}
		time.Sleep(time.Millisecond)
	}
	record := logs.Wait(t, "ResilientWatch stream failed")
	assert.Equal(t, "ERROR", record["level"])
	assert.Equal(t, "test_cell", record["cell"])
	assert.Equal(t, "test_ks", record["keyspace"])
	assert.Equal(t, forceErr.Error(), record["error"])

	// Clear the error away and check that the cached error is still returned
	// until the refresh interval elapses
	factory.SetError(nil)
	_, err = rs.GetSrvKeyspace(t.Context(), "test_cell", "test_ks")
	if err == nil || err != forceErr {
		assert.Fail(t, "expected error to be cached")
	}

	// Now sleep for the rest of the interval and we should get the value again
	time.Sleep(srvTopoCacheRefresh)
	got, err = rs.GetSrvKeyspace(t.Context(), "test_cell", "test_ks")
	require.NoError(t, err)
	assert.True(t, proto.Equal(want, got), "expected value to be restored, got %v", got)

	// Now sleep for the full TTL before setting the error again to test
	// that even when there is no activity on the key, it is still cached
	// for the full configured TTL.
	time.Sleep(srvTopoCacheTTL)
	forceErr = topo.NewError(topo.Interrupted, "another test topo error")
	factory.SetError(forceErr)

	expiry = time.Now().Add(srvTopoCacheTTL / 2)
	for {
		_, err = rs.GetSrvKeyspace(t.Context(), "test_cell", "test_ks")
		require.NoError(t, err)
		if time.Now().After(expiry) {
			break
		}
		time.Sleep(time.Millisecond)
	}

	// Wait again until the TTL expires and we get the error
	expiry = time.Now().Add(time.Second)
	for {
		_, err = rs.GetSrvKeyspace(t.Context(), "test_cell", "test_ks")
		if err != nil {
			if err == forceErr {
				break
			}
			require.Failf(t, "unexpected error", "expected %v got %v", forceErr, err)
		}

		if time.Now().After(expiry) {
			require.Fail(t, "timed out waiting for error")
		}
		time.Sleep(time.Millisecond)
	}

	factory.SetError(nil)

	// Check that the expected number of errors were counted during the
	// interval
	errorReqs := counts.Counts()[errorCategory]
	expectedErrors := int64(time.Since(errorTestStart) / srvTopoCacheRefresh)
	if errorReqs-errorReqsBefore > expectedErrors {
		assert.Failf(t, "too many error requests", "expected <= %v error requests got %d", expectedErrors, errorReqs-errorReqsBefore)
	}

	// Check that the watch now works to update the value
	want = &topodatapb.SrvKeyspace{}
	err = ts.UpdateSrvKeyspace(t.Context(), "test_cell", "test_ks", want)
	require.NoError(t, err, "UpdateSrvKeyspace(test_cell, test_ks, %s) failed", want)
	expiry = time.Now().Add(5 * time.Second)
	for {
		got, err = rs.GetSrvKeyspace(t.Context(), "test_cell", "test_ks")
		if err == nil && proto.Equal(want, got) {
			break
		}
		if time.Now().After(expiry) {
			require.Fail(t, "timeout waiting for new keyspace value")
		}
		time.Sleep(time.Millisecond)
	}

	// Now test with a new error in which the topo service is locked during
	// the test which prevents all queries from proceeding.
	forceErr = errors.New("test topo error with factory locked")
	factory.SetError(forceErr)
	factory.Lock()
	go func() {
		time.Sleep(srvTopoCacheRefresh * 2)
		factory.Unlock()
	}()

	expiry = time.Now().Add(srvTopoCacheTTL / 2)
	for {
		got, err = rs.GetSrvKeyspace(t.Context(), "test_cell", "test_ks")
		if err != nil || !proto.Equal(want, got) {
			// On a slow test machine it is possible that we never end up
			// verifying the value is cached because it could take too long to
			// even get into this loop... so log this as an informative message
			// but don't fail the test
			if time.Now().After(expiry) {
				t.Logf("test execution was too slow -- caching was not verified")
				break
			}

			assert.Failf(t, "keyspace not cached", "expected keyspace to be cached for at least %s seconds, got error %v", time.Since(updateTime), err)
		}

		if time.Now().After(expiry) {
			break
		}

		time.Sleep(time.Millisecond)
	}

	// Clear the error, wait for things to proceed again
	factory.SetError(nil)
	time.Sleep(srvTopoCacheTTL)

	got, err = rs.GetSrvKeyspace(t.Context(), "test_cell", "test_ks")
	require.NoError(t, err)
	assert.True(t, proto.Equal(want, got), "expected error to clear, got %v", got)

	// Force another error and lock the topo. Then wait for the TTL to
	// expire and verify that the context timeout unblocks the request.

	// TODO(deepthi): Commenting out this test until we fix https://github.com/vitessio/vitess/issues/6134

	/*
		forceErr = fmt.Errorf("force long test error")
		factory.SetError(forceErr)
		factory.Lock()

		time.Sleep(*srvTopoCacheTTL)

		timeoutCtx, cancel := context.WithTimeout(t.Context(), *srvTopoCacheRefresh*2) //nolint
		defer cancel()
		_, err = rs.GetSrvKeyspace(timeoutCtx, "test_cell", "test_ks")
		wantErr := "timed out waiting for keyspace"
		require.EqualError(t, err, wantErr)
		factory.Unlock()
	*/
}

// TestSrvKeyspaceCachedError will test we properly re-try to query
// the topo server upon failure.
func TestSrvKeyspaceCachedError(t *testing.T) {
	ctx := t.Context()
	ts := memorytopo.NewServer(ctx, "test_cell")
	srvTopoCacheTTL = 100 * time.Millisecond
	srvTopoCacheRefresh = 40 * time.Millisecond
	defer func() {
		srvTopoCacheTTL = 1 * time.Second
		srvTopoCacheRefresh = 1 * time.Second
	}()
	counts := stats.NewCountersWithSingleLabel("", "Resilient srvtopo server operations", "type")
	rs := NewResilientServer(ctx, ts, counts)

	// Ask for an unknown keyspace, should get an error.
	_, err := rs.GetSrvKeyspace(ctx, "test_cell", "unknown_ks")
	require.Error(t, err, "First GetSrvKeyspace didn't return an error")
	entry := rs.SrvKeyspaceWatcher.rw.getEntry(&srvKeyspaceKey{"test_cell", "unknown_ks"})
	if err != entry.lastError {
		assert.Fail(t, "Error wasn't saved properly")
	}

	time.Sleep(srvTopoCacheTTL + 10*time.Millisecond)
	// Ask again with a different context, should get an error and
	// save that context.
	_, err2 := rs.GetSrvKeyspace(ctx, "test_cell", "unknown_ks")
	require.Error(t, err2, "Second GetSrvKeyspace didn't return an error")
	if err2 != entry.lastError {
		assert.Fail(t, "Error wasn't saved properly")
	}
}

// TestGetSrvKeyspaceCreated will test we properly get the initial
// value if the SrvKeyspace already exists.
func TestGetSrvKeyspaceCreated(t *testing.T) {
	ctx := t.Context()
	ts := memorytopo.NewServer(ctx, "test_cell")
	defer ts.Close()
	counts := stats.NewCountersWithSingleLabel("", "Resilient srvtopo server operations", "type")
	rs := NewResilientServer(ctx, ts, counts)

	// Set SrvKeyspace with value.
	want := &topodatapb.SrvKeyspace{}
	err := ts.UpdateSrvKeyspace(t.Context(), "test_cell", "test_ks", want)
	require.NoError(t, err, "UpdateSrvKeyspace(test_cell, test_ks, %s) failed", want)

	// Wait until we get the right value.
	expiry := time.Now().Add(5 * time.Second)
	for {
		got, err := rs.GetSrvKeyspace(t.Context(), "test_cell", "test_ks")
		switch {
		case topo.IsErrType(err, topo.NoNode):
			// keep trying
		case err == nil:
			// we got a value, see if it's good
			if proto.Equal(want, got) {
				return
			}
		default:
			require.NoError(t, err)
		}
		if time.Now().After(expiry) {
			require.Failf(t, "timeout", "GetSrvKeyspace() timeout = %+v, want %+v", got, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestWatchSrvVSchema(t *testing.T) {
	srvTopoCacheRefresh = 10 * time.Millisecond
	ctx := t.Context()
	ts := memorytopo.NewServer(ctx, "test_cell")
	counts := stats.NewCountersWithSingleLabel("", "Resilient srvtopo server operations", "type")
	rs := NewResilientServer(ctx, ts, counts)

	// mu protects watchValue and watchErr.
	mu := sync.Mutex{}
	var watchValue *vschemapb.SrvVSchema
	var watchErr error
	rs.WatchSrvVSchema(ctx, "test_cell", func(v *vschemapb.SrvVSchema, e error) bool {
		mu.Lock()
		defer mu.Unlock()
		watchValue = v
		watchErr = e
		return true
	})
	get := func() (*vschemapb.SrvVSchema, error) {
		mu.Lock()
		defer mu.Unlock()
		return watchValue, watchErr
	}

	// WatchSrvVSchema won't return until it gets the initial value,
	// which is not there, so we should get watchErr=topo.ErrNoNode.
	_, err := get()
	require.Truef(t, topo.IsErrType(err, topo.NoNode), "expected topo.NoNode error, got: %v", err)

	// Save a value, wait for it.
	newValue := &vschemapb.SrvVSchema{
		Keyspaces: map[string]*vschemapb.Keyspace{
			"ks1": {},
		},
	}
	if err := ts.UpdateSrvVSchema(ctx, "test_cell", newValue); err != nil {
		require.NoError(t, err)
	}
	start := time.Now()
	for {
		if v, err := get(); err == nil && proto.Equal(newValue, v) {
			break
		}
		if time.Since(start) > 5*time.Second {
			require.Fail(t, "timed out waiting for new SrvVschema")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Update value, wait for it.
	updatedValue := &vschemapb.SrvVSchema{
		Keyspaces: map[string]*vschemapb.Keyspace{
			"ks2": {},
		},
	}
	if err := ts.UpdateSrvVSchema(ctx, "test_cell", updatedValue); err != nil {
		require.NoError(t, err)
	}
	start = time.Now()
	for {
		if v, err := get(); err == nil && proto.Equal(updatedValue, v) {
			break
		}
		if time.Since(start) > 5*time.Second {
			require.Fail(t, "timed out waiting for updated SrvVschema")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Delete the value, wait for topo.ErrNoNode
	if err := ts.DeleteSrvVSchema(ctx, "test_cell"); err != nil {
		require.NoError(t, err)
	}
	start = time.Now()
	for {
		if _, err := get(); topo.IsErrType(err, topo.NoNode) {
			break
		}
		if time.Since(start) > 5*time.Second {
			require.Fail(t, "timed out waiting for deleted SrvVschema")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestWatchSrvVSchemaSurvivesCellRepoint verifies that a listener-only
// SrvVSchema watch, like the one vtgate registers, is started again on the new
// connection when a cell's CellInfo is re-pointed and topo.Server closes the
// old connection. The backends end the old watch with an error that is not
// topo.Interrupted, and the resilient watcher retries on it. A watch that ends
// silently, or with Interrupted, would leave the listener with the last
// SrvVSchema it saw until the process restarts.
func TestWatchSrvVSchemaSurvivesCellRepoint(t *testing.T) {
	srvTopoCacheRefresh = 10 * time.Millisecond
	t.Cleanup(func() { srvTopoCacheRefresh = 1 * time.Second })
	ctx := t.Context()
	ts, factory := memorytopo.NewServerAndFactory(ctx, "test_cell")
	counts := stats.NewCountersWithSingleLabel("", "Resilient srvtopo server operations", "type")
	rs := NewResilientServer(ctx, ts, counts)

	initial := &vschemapb.SrvVSchema{
		Keyspaces: map[string]*vschemapb.Keyspace{
			"ks1": {},
		},
	}
	require.NoError(t, ts.UpdateSrvVSchema(ctx, "test_cell", initial))

	var mu sync.Mutex
	var got *vschemapb.SrvVSchema
	rs.WatchSrvVSchema(ctx, "test_cell", func(v *vschemapb.SrvVSchema, err error) bool {
		mu.Lock()
		defer mu.Unlock()
		if err == nil {
			got = v
		}
		return true
	})
	watches := func() int64 {
		return factory.GetCallStats().Counts()["Watch"]
	}
	require.EqualValues(t, 1, watches())

	// Re-point the cell, then read from it. Any read of the cell after the
	// re-point replaces the cached connection and closes the old one; in
	// vtgate that is the next SrvKeyspace read. memorytopo ignores Root, so
	// the re-point only replaces the connection, which is all this test
	// needs: the watch must be started again on the replacement.
	require.NoError(t, ts.UpdateCellInfoFields(ctx, "test_cell", func(ci *topodatapb.CellInfo) error {
		ci.Root = "/other"
		return nil
	}))
	_, err := rs.GetSrvKeyspaceNames(ctx, "test_cell", false)
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		return watches() >= 2
	}, 30*time.Second, 10*time.Millisecond, "the SrvVSchema watch was not started again after the cell was re-pointed")

	// The listener still sees changes made after the re-point.
	updated := &vschemapb.SrvVSchema{
		Keyspaces: map[string]*vschemapb.Keyspace{
			"ks2": {},
		},
	}
	require.NoError(t, ts.UpdateSrvVSchema(ctx, "test_cell", updated))
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return proto.Equal(updated, got)
	}, 30*time.Second, 10*time.Millisecond, "the listener did not receive the SrvVSchema written after the re-point")
}

// TestWatchSrvVSchemaStopsAfterServerClose verifies that closing the
// topo.Server under a listener-only SrvVSchema watch ends the watch for good.
// The backends end the watch with topo.ConnectionClosed, which the resilient
// watcher retries, and the retry must then stop on the closed server instead
// of reaching its global connection, which Close has set to nil.
func TestWatchSrvVSchemaStopsAfterServerClose(t *testing.T) {
	srvTopoCacheRefresh = 10 * time.Millisecond
	t.Cleanup(func() { srvTopoCacheRefresh = 1 * time.Second })
	ctx := t.Context()
	ts, factory := memorytopo.NewServerAndFactory(ctx, "test_cell")
	counts := stats.NewCountersWithSingleLabel("", "Resilient srvtopo server operations", "type")
	rs := NewResilientServer(ctx, ts, counts)

	require.NoError(t, ts.UpdateSrvVSchema(ctx, "test_cell", &vschemapb.SrvVSchema{
		Keyspaces: map[string]*vschemapb.Keyspace{
			"ks1": {},
		},
	}))
	rs.WatchSrvVSchema(ctx, "test_cell", func(v *vschemapb.SrvVSchema, err error) bool {
		return true
	})
	watches := func() int64 {
		return factory.GetCallStats().Counts()["Watch"]
	}
	require.EqualValues(t, 1, watches())
	errorsBefore := counts.Counts()[errorCategory]

	ts.Close()

	// Two errors: the watch ending with ConnectionClosed, then the retry it
	// scheduled failing with Interrupted on the closed server. Listeners are
	// not told about either, because a SrvVSchema is still cached.
	require.Eventually(t, func() bool {
		return counts.Counts()[errorCategory] >= errorsBefore+2
	}, 30*time.Second, 10*time.Millisecond, "the watch did not end and get retried after Close")

	// Give the watcher many refresh intervals to retry. Before the fix, the
	// first retry dereferenced the closed server's nil global connection and
	// crashed the test binary. A retry that fails with anything but
	// Interrupted would be retried again, every refresh interval, so the
	// error count must stop growing too.
	errorsAfter := counts.Counts()[errorCategory]
	assert.Never(t, func() bool {
		return watches() > 1 || counts.Counts()[errorCategory] > errorsAfter
	}, 2*time.Second, 10*time.Millisecond, "the SrvVSchema watch was retried on a closed topo server")
}

func TestGetSrvKeyspaceNames(t *testing.T) {
	ctx := t.Context()
	ts, factory := memorytopo.NewServerAndFactory(ctx, "test_cell")

	time.Sleep(1 * time.Second)

	srvTopoCacheTTL = 100 * time.Millisecond
	srvTopoCacheRefresh = 40 * time.Millisecond
	defer func() {
		srvTopoCacheTTL = 1 * time.Second
		srvTopoCacheRefresh = 1 * time.Second
	}()
	counts := stats.NewCountersWithSingleLabel("", "Resilient srvtopo server operations", "type")
	rs := NewResilientServer(ctx, ts, counts)

	// Set SrvKeyspace with value
	want := &topodatapb.SrvKeyspace{}
	err := ts.UpdateSrvKeyspace(t.Context(), "test_cell", "test_ks", want)
	require.NoError(t, err, "UpdateSrvKeyspace(test_cell, test_ks, %s) failed", want)

	err = ts.UpdateSrvKeyspace(t.Context(), "test_cell", "test_ks2", want)
	require.NoError(t, err, "UpdateSrvKeyspace(test_cell, test_ks2, %s) failed", want)

	names, err := rs.GetSrvKeyspaceNames(ctx, "test_cell", false)
	require.NoError(t, err)
	wantNames := []string{"test_ks", "test_ks2"}

	assert.Equalf(t, wantNames, names, "GetSrvKeyspaceNames got %v want %v", names, wantNames)

	forceErr := errors.New("force test error")
	logs := logtest.Capture(t, slog.LevelInfo)
	factory.SetError(forceErr)

	// Lock the topo for half the duration of the cache TTL to ensure our
	// requests aren't blocked
	factory.Lock()
	go func() {
		time.Sleep(srvTopoCacheTTL / 2)
		factory.Unlock()
	}()

	// Check that we get the cached value until at least the refresh interval
	// elapses but before the TTL expires
	start := time.Now()
	for {
		names, err = rs.GetSrvKeyspaceNames(ctx, "test_cell", false)
		require.NoError(t, err)

		assert.Equalf(t, wantNames, names, "GetSrvKeyspaceNames got %v want %v", names, wantNames)

		if time.Since(start) >= srvTopoCacheRefresh+10*time.Millisecond {
			break
		}

		time.Sleep(time.Millisecond)
	}

	// Now wait for it to expire from cache
	for {
		_, err = rs.GetSrvKeyspaceNames(ctx, "test_cell", false)
		if err != nil {
			break
		}

		time.Sleep(2 * time.Millisecond)

		if time.Since(start) > 2*time.Second {
			require.Fail(t, "expected error after TTL expires")
		}
	}

	if err != forceErr {
		assert.Failf(t, "unexpected error", "got error %v want %v", err, forceErr)
	}
	record := logs.Wait(t, "ResilientQuery failed (cached value still considered valid)")
	assert.Equal(t, "WARN", record["level"])
	assert.Equal(t, "test_cell", record["cell"])
	assert.Equal(t, "force test error", record["error"])
	assert.Equal(t, "UNKNOWN", record["error_code"])
	assert.Equal(t, []any{"test_ks", "test_ks2"}, record["cached_value"])

	// Now, since the TTL has expired, check that when we ask for stale
	// info, we'll get it.
	_, err = rs.GetSrvKeyspaceNames(ctx, "test_cell", true)
	require.NoError(t, err)

	// Now, wait long enough that with a stale ask, we'll get an error
	time.Sleep(srvTopoCacheRefresh*2 + 2*time.Millisecond)
	_, err = rs.GetSrvKeyspaceNames(ctx, "test_cell", true)
	if err != forceErr {
		require.Fail(t, "expected an error if asking for really stale cache data")
	}

	// Check that we only checked the topo service 1 or 2 times during the
	// period where we got the cached error.
	cachedReqs, ok := counts.Counts()[cachedCategory]
	assert.True(t, ok && cachedReqs <= 2, "expected <= 2 cached requests got %v", cachedReqs)

	// Clear the error and wait until the cached error state expires
	factory.SetError(nil)

	start = time.Now()
	for {
		names, err = rs.GetSrvKeyspaceNames(ctx, "test_cell", false)
		if err == nil {
			break
		}

		time.Sleep(2 * time.Millisecond)

		if time.Since(start) > 2*time.Second {
			require.Fail(t, "expected error after TTL expires")
		}
	}

	assert.Equalf(t, wantNames, names, "GetSrvKeyspaceNames got %v want %v", names, wantNames)

	errorReqs, ok := counts.Counts()[errorCategory]
	assert.True(t, ok && errorReqs != 0, "expected non-zero error requests got %v", errorReqs)

	// Force another error and lock the topo. Then wait for the TTL to
	// expire and verify that the context timeout unblocks the request.
	forceErr = errors.New("force long test error")
	factory.SetError(forceErr)
	factory.Lock()

	time.Sleep(srvTopoCacheTTL)

	timeoutCtx, timeoutCancel := context.WithTimeout(t.Context(), srvTopoCacheRefresh*2)
	defer timeoutCancel()
	_, err = rs.GetSrvKeyspaceNames(timeoutCtx, "test_cell", false)
	if err != context.DeadlineExceeded {
		assert.Failf(t, "unexpected error", "expected error '%v', got '%v'", context.DeadlineExceeded, err.Error())
	}
	factory.Unlock()
}

// TestGetSrvKeyspaceNamesCachedErrorRecovery tests that when an error is cached,
// the system will still recover and return fresh data when the underlying service
// becomes available again, even within the refresh interval.
// This specifically tests the fix for the issue where cached errors were being
// returned immediately without attempting to get fresh data.
func TestGetSrvKeyspaceNamesCachedErrorRecovery(t *testing.T) {
	ctx := t.Context()
	ts, factory := memorytopo.NewServerAndFactory(ctx, "test_cell")

	// Use short intervals for faster testing
	srvTopoCacheTTL = 200 * time.Millisecond
	srvTopoCacheRefresh = 80 * time.Millisecond
	defer func() {
		srvTopoCacheTTL = 1 * time.Second
		srvTopoCacheRefresh = 1 * time.Second
	}()

	counts := stats.NewCountersWithSingleLabel("", "Resilient srvtopo server operations", "type")
	rs := NewResilientServer(ctx, ts, counts)

	// Phase 1: Setup initial successful state
	// Create keyspaces in topology
	err := ts.UpdateSrvKeyspace(t.Context(), "test_cell", "test_ks1", &topodatapb.SrvKeyspace{})
	require.NoError(t, err, "UpdateSrvKeyspace failed")
	err = ts.UpdateSrvKeyspace(t.Context(), "test_cell", "test_ks2", &topodatapb.SrvKeyspace{})
	require.NoError(t, err, "UpdateSrvKeyspace failed")

	// Make initial successful query to cache the value
	names, err := rs.GetSrvKeyspaceNames(ctx, "test_cell", false)
	require.NoError(t, err)
	expectedNames := []string{"test_ks1", "test_ks2"}
	require.ElementsMatch(t, names, expectedNames, "Initial GetSrvKeyspaceNames returned wrong names")

	// Phase 2: Force an error to get it cached
	testErr := errors.New("test error - service unavailable")
	factory.SetError(testErr)

	// Wait for the cache TTL to expire so the cached value is no longer valid
	// This ensures the next query will get an error (not the cached value)
	time.Sleep(srvTopoCacheTTL + 10*time.Millisecond)

	// This query should fail and cache the error
	_, err = rs.GetSrvKeyspaceNames(ctx, "test_cell", false)
	require.Error(t, err, "GetSrvKeyspaceNames with stale allowed should return error")

	// Phase 3: Service recovers - this is the critical test
	// Clear the error to simulate service recovery
	factory.SetError(nil)

	// We're still within the refresh interval from the error query above
	// we should wait for a fresh query and return success

	// Launch multiple concurrent requests to verify they all succeed
	// This tests that the fix properly handles concurrent access
	const numGoroutines = 10
	var wg sync.WaitGroup
	wg.Add(numGoroutines)

	successCount := int32(0)
	errorCount := int32(0)

	startTime := time.Now()
	for i := range numGoroutines {
		go func(id int) {
			defer wg.Done()

			// Each goroutine tries to get the keyspace names
			names, err := rs.GetSrvKeyspaceNames(ctx, "test_cell", false)

			if err != nil {
				atomic.AddInt32(&errorCount, 1)
				assert.Failf(t, "error after service recovery", "Goroutine %d got error after service recovery: %v", id, err)
			} else if !reflect.DeepEqual(names, expectedNames) {
				assert.Failf(t, "wrong names", "Goroutine %d got wrong names: %v", id, names)
			} else {
				atomic.AddInt32(&successCount, 1)
			}
		}(i)
	}

	// Wait for all goroutines to complete
	wg.Wait()
	elapsed := time.Since(startTime)

	// Verify timing - we should still be within or just past the refresh interval
	// This confirms we're testing the right condition
	if elapsed > srvTopoCacheRefresh*2 {
		t.Logf("Warning: Test took longer than expected (%v), might not be testing the exact scenario", elapsed)
	}

	// All requests should have succeeded
	assert.Positivef(t, successCount, "Expected successful requests after service recovery, got %d errors out of %d requests", errorCount, numGoroutines)
	assert.EqualValuesf(t, numGoroutines, successCount, "Not all requests succeeded after service recovery: %d/%d", successCount, numGoroutines)
}

type watched struct {
	keyspace *topodatapb.SrvKeyspace
	err      error
}

func (w *watched) equals(other *watched) bool {
	if w.keyspace != nil {
		return other.keyspace != nil && proto.Equal(w.keyspace, other.keyspace)
	}
	return w.err == other.err
}

func TestSrvKeyspaceWatcher(t *testing.T) {
	ctx := t.Context()
	ts, factory := memorytopo.NewServerAndFactory(ctx, "test_cell")
	srvTopoCacheTTL = 100 * time.Millisecond
	srvTopoCacheRefresh = 40 * time.Millisecond
	defer func() {
		srvTopoCacheTTL = 1 * time.Second
		srvTopoCacheRefresh = 1 * time.Second
	}()
	counts := stats.NewCountersWithSingleLabel("", "Resilient srvtopo server operations", "type")
	rs := NewResilientServer(ctx, ts, counts)

	var wmu sync.Mutex
	var wseen []watched

	allSeen := func() []watched {
		wmu.Lock()
		defer wmu.Unlock()

		var result []watched
		for _, w := range wseen {
			if len(result) == 0 || !result[len(result)-1].equals(&w) {
				result = append(result, w)
			}
		}
		return result
	}

	waitForEntries := func(entryCount int) []watched {
		var current []watched
		expire := time.Now().Add(5 * time.Second)

		for time.Now().Before(expire) {
			current = allSeen()
			if len(current) >= entryCount {
				return current
			}
			time.Sleep(2 * time.Millisecond)
		}
		require.Failf(t, "missing entries", "Failed to receive %d entries after 5s (got %d entries so far)", entryCount, len(current))
		return nil
	}

	rs.WatchSrvKeyspace(t.Context(), "test_cell", "test_ks", func(keyspace *topodatapb.SrvKeyspace, err error) bool {
		wmu.Lock()
		defer wmu.Unlock()
		wseen = append(wseen, watched{keyspace: keyspace, err: err})
		return true
	})

	seen1 := allSeen()
	assert.Len(t, seen1, 1)
	assert.Nil(t, seen1[0].keyspace)
	assert.True(t, topo.IsErrType(seen1[0].err, topo.NoNode))

	// Set SrvKeyspace with no values
	want := &topodatapb.SrvKeyspace{}
	err := ts.UpdateSrvKeyspace(t.Context(), "test_cell", "test_ks", want)
	require.NoError(t, err)

	seen2 := waitForEntries(2)
	assert.Len(t, seen2, 2)
	assert.NotNil(t, seen2[1].keyspace)
	require.NoError(t, seen2[1].err)
	assert.True(t, proto.Equal(want, seen2[1].keyspace))

	// Now delete the SrvKeyspace, wait until we get the error.
	err = ts.DeleteSrvKeyspace(t.Context(), "test_cell", "test_ks")
	require.NoError(t, err)

	seen3 := waitForEntries(3)
	assert.Len(t, seen3, 3)
	assert.Nil(t, seen3[2].keyspace)
	assert.True(t, topo.IsErrType(seen3[2].err, topo.NoNode))

	keyRange, err := key.ParseShardingSpec("-")
	if err != nil || len(keyRange) != 1 {
		require.Failf(t, "ParseShardingSpec failed", "Expected non error and only one element. Got err: %v, len(%v)", err, len(keyRange))
	}

	for i := range 5 {
		want = &topodatapb.SrvKeyspace{
			Partitions: []*topodatapb.SrvKeyspace_KeyspacePartition{
				{
					ServedType: topodatapb.TabletType_PRIMARY,
					ShardReferences: []*topodatapb.ShardReference{
						{
							// This may not be a valid shard spec, but is fine for unit test purposes
							Name:     strconv.Itoa(i),
							KeyRange: keyRange[0],
						},
					},
				},
			},
		}
		err = ts.UpdateSrvKeyspace(t.Context(), "test_cell", "test_ks", want)
		require.NoError(t, err)
		time.Sleep(100 * time.Millisecond)
	}

	seen4 := waitForEntries(8)
	assert.Len(t, seen4, 8)

	for i := range 5 {
		w := seen4[3+i]
		require.NoError(t, w.err)
	}

	// Now simulate a topo service error
	forceErr := topo.NewError(topo.Timeout, "test topo error")
	factory.SetError(forceErr)

	seen5 := waitForEntries(9)
	assert.Len(t, seen5, 9)
	assert.Nil(t, seen5[8].keyspace)
	assert.True(t, topo.IsErrType(seen5[8].err, topo.Timeout))

	factory.SetError(nil)

	seen6 := waitForEntries(10)
	assert.Len(t, seen6, 10)
	require.NoError(t, seen6[9].err)
	assert.NotNil(t, seen6[9].keyspace)
}

func TestSrvKeyspaceListener(t *testing.T) {
	ctx := t.Context()
	ts := memorytopo.NewServer(ctx, "test_cell")
	srvTopoCacheTTL = 100 * time.Millisecond
	srvTopoCacheRefresh = 40 * time.Millisecond
	defer func() {
		srvTopoCacheTTL = 1 * time.Second
		srvTopoCacheRefresh = 1 * time.Second
	}()

	counts := stats.NewCountersWithSingleLabel("", "Resilient srvtopo server operations", "type")
	rs := NewResilientServer(ctx, ts, counts)

	cancelCtx, cancelFunc := context.WithCancel(t.Context())
	var callbackCount atomic.Int32

	// adding listener will perform callback.
	rs.WatchSrvKeyspace(ctx, "test_cell", "test_ks", func(srvKs *topodatapb.SrvKeyspace, err error) bool {
		callbackCount.Add(1)
		select {
		case <-cancelCtx.Done():
			return false
		default:
			return true
		}
	})

	// First update (callback - 2)
	want := &topodatapb.SrvKeyspace{}
	err := ts.UpdateSrvKeyspace(ctx, "test_cell", "test_ks", want)
	require.NoError(t, err)

	// Next callback to remove from listener
	cancelFunc()

	// multi updates thereafter
	for range 5 {
		want = &topodatapb.SrvKeyspace{}
		err = ts.UpdateSrvKeyspace(ctx, "test_cell", "test_ks", want)
		require.NoError(t, err)
		time.Sleep(100 * time.Millisecond)
	}

	// only 3 times the callback called for the listener
	assert.EqualValues(t, 3, callbackCount.Load())
}
