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

package consultopo

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/consul/api/v2"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/topo"
)

// TestWatchPollTimeout verifies that when the Consul server stops answering a watch's long polls, the watch
// reports topo.Timeout once a poll outlives twice the poll duration, although the watch's own ctx is still
// live: the poll's deadline is the heartbeat that detects a dead connection, so its expiry must be reported
// as a timeout rather than as the transport error it also is.
func TestWatchPollTimeout(t *testing.T) {
	originalWatchPollDuration := watchPollDuration
	t.Cleanup(func() { watchPollDuration = originalWatchPollDuration })
	watchPollDuration = 50 * time.Millisecond

	// A Consul that answers the initial read and never answers a long poll.
	consul := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("index") != "" {
			<-r.Context().Done()
			return
		}
		w.Header().Set("X-Consul-Index", "5")
		w.Header().Set("X-Consul-KnownLeader", "true")
		w.Header().Set("X-Consul-LastContact", "0")
		_ = json.NewEncoder(w).Encode([]*api.KVPair{{
			Key:         "root/file",
			Value:       []byte("contents"),
			CreateIndex: 5,
			ModifyIndex: 5,
		}})
	}))
	t.Cleanup(consul.Close)

	cfg := api.DefaultConfig()
	cfg.Address = strings.TrimPrefix(consul.URL, "http://")
	client, err := api.NewClient(cfg)
	require.NoError(t, err)
	s := &Server{
		client: client,
		kv:     client.KV(),
		root:   "root",
		locks:  make(map[string]*lockInstance),
	}
	t.Cleanup(s.Close)

	current, changes, err := s.Watch(t.Context(), "file")
	require.NoError(t, err)
	require.Equal(t, "contents", string(current.Contents))

	var got *topo.WatchData
	require.Eventually(t, func() bool {
		select {
		case got = <-changes:
			return true
		default:
			return false
		}
	}, 30*time.Second, 10*time.Millisecond, "the watch did not report the stalled poll")
	require.NotNil(t, got)
	require.True(t, topo.IsErrType(got.Err, topo.Timeout), "expected a topo.Timeout error, got %v", got.Err)
}

// newHangingConsul returns a fake Consul that answers the initial read of
// root/file and never answers a long poll, so that a watch sits in a poll
// until something ends it. The returned channel receives one value for each
// long poll the fake receives.
func newHangingConsul(t *testing.T) (*Server, <-chan struct{}) {
	polls := make(chan struct{}, 10)
	consul := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("index") != "" {
			polls <- struct{}{}
			<-r.Context().Done()
			return
		}
		w.Header().Set("X-Consul-Index", "5")
		w.Header().Set("X-Consul-KnownLeader", "true")
		w.Header().Set("X-Consul-LastContact", "0")
		_ = json.NewEncoder(w).Encode([]*api.KVPair{{
			Key:         "root/file",
			Value:       []byte("contents"),
			CreateIndex: 5,
			ModifyIndex: 5,
		}})
	}))
	t.Cleanup(consul.Close)

	cfg := api.DefaultConfig()
	cfg.Address = strings.TrimPrefix(consul.URL, "http://")
	client, err := api.NewClient(cfg)
	require.NoError(t, err)
	return &Server{
		client: client,
		kv:     client.KV(),
		root:   "root",
		locks:  make(map[string]*lockInstance),
		closed: make(chan struct{}),
	}, polls
}

// requireClosedError requires err to be topo.ConnectionClosed, and not
// topo.Interrupted, which srvtopo would treat as its own cancellation and not
// retry.
func requireClosedError(t *testing.T, err error, what string) {
	t.Helper()
	require.True(t, topo.IsErrType(err, topo.ConnectionClosed), "%s: unexpected error %v", what, err)
	require.False(t, topo.IsErrType(err, topo.Interrupted), "%s: a closed connection must not look like a cancelled watch, got %v", what, err)
}

// TestWatchEndsOnClose verifies that closing the server ends a watch that is
// in the middle of a long poll: the poll is cancelled, the watch sends
// topo.ConnectionClosed and closes its channel. Before, Close set the client
// to nil and the watch's next poll dereferenced it.
func TestWatchEndsOnClose(t *testing.T) {
	s, polls := newHangingConsul(t)

	current, changes, err := s.Watch(t.Context(), "file")
	require.NoError(t, err)
	require.Equal(t, "contents", string(current.Contents))

	// Wait for the watch to be inside its long poll before closing, so that
	// the test exercises the cancellation of an in-flight poll.
	select {
	case <-polls:
	case <-time.After(30 * time.Second):
		t.Fatal("the watch did not start a long poll within 30s")
	}

	s.Close()

	select {
	case wd, ok := <-changes:
		require.True(t, ok, "Watch channel closed without a final notification")
		requireClosedError(t, wd.Err, "Watch")
	case <-time.After(30 * time.Second):
		t.Fatal("Watch did not notify within 30s of Close")
	}
	_, ok := <-changes
	require.False(t, ok, "Watch channel should be closed after the final notification")
}

// TestCallsAfterCloseReturnError verifies that a closed server refuses new
// work with topo.ConnectionClosed instead of panicking on a nil client or a
// nil locks map.
func TestCallsAfterCloseReturnError(t *testing.T) {
	s, _ := newHangingConsul(t)
	s.Close()
	s.Close() // idempotent

	ctx := t.Context()
	_, err := s.Create(ctx, "file", []byte("contents"))
	requireClosedError(t, err, "Create")
	_, err = s.Update(ctx, "file", []byte("contents"), ConsulVersion(5))
	requireClosedError(t, err, "Update")
	err = s.Delete(ctx, "file", ConsulVersion(5))
	requireClosedError(t, err, "Delete")
	_, err = s.LockName(ctx, "dir", "contents")
	requireClosedError(t, err, "LockName")
	_, err = s.NewLeaderParticipation("election", "id")
	requireClosedError(t, err, "NewLeaderParticipation")
	_, _, err = s.Get(ctx, "file")
	requireClosedError(t, err, "Get")
	require.ErrorContains(t, err, "root/file", "the error names the full node path")
	_, err = s.List(t.Context(), "")
	requireClosedError(t, err, "List")
	_, err = s.ListDir(t.Context(), "", false)
	requireClosedError(t, err, "ListDir")
	_, _, err = s.Watch(t.Context(), "file")
	requireClosedError(t, err, "Watch")
}
