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

package etcd2topo

import (
	"context"
	"fmt"
	"path"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"

	clientv3 "go.etcd.io/etcd/client/v3"

	"vitess.io/vitess/go/test/utils"
	"vitess.io/vitess/go/testfiles"
	"vitess.io/vitess/go/vt/topo"
)

// TestWatchTopoVersion tests how the topo.Version values work within the etcd2topo
// Watch implementation. Today, those logical versions are based on the key's
// ModRevision value, which is a monotonically increasing int64 value. See
// https://github.com/vitessio/vitess/pull/15847 for additional details and the
// current reasoning behing using ModRevision. This can be changed in the future
// but should be done so intentionally, thus this test ensures we don't change the
// behavior accidentally/uinintentionally.
func TestWatchTopoVersion(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	etcdServerAddr, _ := startEtcd(t, testfiles.GoVtTopoEtcd2topoPort, testfiles.GoVtTopoEtcd2topoPeerPort)
	root := "/vitess/test"
	name := "testkey"
	path := path.Join(root, name)
	value := "testval"
	// We use these two variables to ensure that we receive all of the changes in
	// our watch.
	changesMade := atomic.Int64{} // This is accessed across goroutines
	changesSeen := int64(0)
	client, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{etcdServerAddr},
		DialTimeout: 5 * time.Second,
	})
	require.NoError(t, err)
	serverRunningCh := make(chan struct{})
	server := &Server{
		cli:     client,
		root:    root,
		running: serverRunningCh,
	}
	defer server.Close()

	// Create the key as the vitess topo server requires that it exist before you
	// can watch it (the lower level etcd watch does not require this).
	client.Put(ctx, path, fmt.Sprintf("%s-%d", value, changesMade.Load()))
	changesMade.Add(1)

	var data <-chan *topo.WatchData
	_, data, err = server.Watch(ctx, name)
	require.NoError(t, err, "Server.Watch() error = %v", err)

	// Coordinate between the goroutines on the delete so that we don't miss
	// N changes when restarting the watch.
	token := make(chan struct{})
	defer close(token)

	// Run a goroutine that updates the key we're watching.
	go func() {
		cur := changesMade.Load() + 1
		batchSize := int64(10)
		for i := cur; i <= cur+batchSize; i++ {
			client.Put(ctx, path, fmt.Sprintf("%s-%d", value, i))
			changesMade.Add(1)
			select {
			case <-ctx.Done():
				return
			default:
			}
		}
		// Delete the key to ensure that our version continues to be monotonically
		// increasing.
		client.Delete(ctx, path)
		changesMade.Add(1)
		// Let the main goroutine process the delete and restart the watch before
		// we make more changes.
		token <- struct{}{}
		cur = changesMade.Load() + 1
		for i := cur; i <= cur+batchSize; i++ {
			client.Put(ctx, path, fmt.Sprintf("%s-%d", value, i))
			changesMade.Add(1)
			select {
			case <-ctx.Done():
				return
			default:
			}
		}
	}()

	// When using ModRevision as the logical key version, the Revision is initially
	// 1 as we're at the first change of the keyspace (it has been created). This
	// means that the first time we receive a change in the watch, we should expect
	// the key's topo.Version to be 2 as it's the second change to the keyspace.
	// We start with 1 as we increment this every time we receive a change in the
	// watch.
	expectedVersion := int64(1)

	// Consider the test done when we've been watching the key for 10 seconds. We
	// should receive all of the changes made within 1 second but we allow for a lot
	// of extra time to prevent flakiness when the host is very slow for any reason.
	watchCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for {
		select {
		case <-watchCtx.Done():
			require.Equal(t, changesMade.Load(), changesSeen, "expected %d changes, got %d", changesMade.Load(), changesSeen)
			return // Success, we're done
		case <-ctx.Done():
			require.FailNow(t, "test context cancelled")
		case <-serverRunningCh:
			require.FailNow(t, "topo server is no longer running")
		case wd := <-data:
			changesSeen++
			expectedVersion++
			if wd.Err != nil {
				if topo.IsErrType(wd.Err, topo.NoNode) {
					// This was our delete. We'll restart the watch.
					// Note that the lower level etcd watch doesn't treat delete as
					// any special kind of change/event, it's another change to the
					// key, but our topo server Watch treats this as an implicit end
					// of the watch and it terminates it.
					// We create the key again as the vitess topo server requires
					// that it exist before watching it.
					client.Put(ctx, path, fmt.Sprintf("%s-%d", value, changesMade.Load()))
					changesMade.Add(1)
					_, data, err = server.Watch(ctx, name)
					require.NoError(t, err, "Server.Watch() error = %v", err)
					<-token // Tell the goroutine making changes to continue
					continue
				}
				require.FailNow(t, "unexpected error in watch data", "error: %v", wd.Err)
			}
			gotVersion := int64(wd.Version.(EtcdVersion))
			require.Equal(t, expectedVersion, gotVersion, "expected version %d, got %d", expectedVersion, gotVersion)
		}
	}
}

// requireWatchEndsClosed drains successful updates from a watch and requires
// that it ends with topo.ConnectionClosed and then closes its channel.
// The initial Put may be replayed before the terminal error, as both watches
// start at the inclusive initial revision, so the updates are not counted.
func requireWatchEndsClosed[T any](t *testing.T, changes <-chan T, getErr func(T) error) {
	t.Helper()
	deadline := time.After(30 * time.Second)
	for {
		select {
		case wd, ok := <-changes:
			require.True(t, ok, "watch channel closed without a final notification")
			err := getErr(wd)
			if err == nil {
				continue
			}
			require.True(t, topo.IsErrType(err, topo.ConnectionClosed), "unexpected final error %v", err)
			require.False(t, topo.IsErrType(err, topo.Interrupted), "a closed connection must not look like a cancelled watch, got %v", err)
			_, ok = <-changes
			require.False(t, ok, "watch channel should be closed after the final notification")
			return
		case <-deadline:
			t.Fatal("watch did not end within 30s of Close")
		}
	}
}

// TestWatchEndsOnClose verifies that closing the server ends its watches with
// an error, then closes their channels. srvtopo relies on that final error to
// start a new watch when a cell's connection is replaced; a channel that just
// closes leaves it serving the last value forever. The error is not
// topo.Interrupted, which srvtopo treats as its own cancellation and does not
// retry.
func TestWatchEndsOnClose(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	etcdServerAddr, _ := startEtcd(t, testfiles.GoVtTopoEtcd2topoPort, testfiles.GoVtTopoEtcd2topoPeerPort)
	client, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{etcdServerAddr},
		DialTimeout: 5 * time.Second,
	})
	require.NoError(t, err)
	server := &Server{
		cli:     client,
		root:    "/vitess/test-close",
		running: make(chan struct{}),
	}
	_, err = client.Put(ctx, "/vitess/test-close/dir/key", "value")
	require.NoError(t, err)

	_, changes, err := server.Watch(ctx, "dir/key")
	require.NoError(t, err)
	_, recursiveChanges, err := server.WatchRecursive(ctx, "dir")
	require.NoError(t, err)

	server.Close()

	requireWatchEndsClosed(t, changes, func(wd *topo.WatchData) error { return wd.Err })
	requireWatchEndsClosed(t, recursiveChanges, func(wd *topo.WatchDataRecursive) error { return wd.Err })
}

// fakeKV serves the initial Get of a watch: one key at revision 1.
type fakeKV struct {
	clientv3.KV
}

func (fakeKV) Get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	return &clientv3.GetResponse{
		Header: &etcdserverpb.ResponseHeader{Revision: 1},
		Kvs:    []*mvccpb.KeyValue{{Key: []byte(key), Value: []byte("v0"), ModRevision: 1}},
		Count:  1,
	}, nil
}

// fakeWatcher hands every watch the same channel, which the test feeds.
type fakeWatcher struct {
	clientv3.Watcher
	responses chan clientv3.WatchResponse
}

func (w fakeWatcher) Watch(ctx context.Context, key string, opts ...clientv3.OpOption) clientv3.WatchChan {
	return w.responses
}

// TestWatchCanceledResponseAfterClose verifies that a watch ends with topo.ConnectionClosed when the client
// delivers a final canceled response after Close has closed s.running. Close cancels the client's watch streams
// right after closing s.running, and a goroutine that is busy at that moment, for example blocked on a full
// notifications channel, later finds both s.running and the canceled response ready. Go picks one at random, so
// without the s.running check in the canceled branch about half of the iterations end with the converted error,
// which for the real close is topo.Interrupted.
func TestWatchCanceledResponseAfterClose(t *testing.T) {
	put := func(i int) clientv3.WatchResponse {
		return clientv3.WatchResponse{
			Header: &etcdserverpb.ResponseHeader{Revision: int64(i + 2)},
			Events: []*clientv3.Event{{
				Type: mvccpb.PUT,
				Kv:   &mvccpb.KeyValue{Key: []byte("/root/dir/key"), Value: fmt.Appendf(nil, "v%d", i+1), ModRevision: int64(i + 2)},
			}},
		}
	}
	for _, recursive := range []bool{false, true} {
		t.Run(fmt.Sprintf("recursive=%v", recursive), func(t *testing.T) {
			for range 100 {
				responses := make(chan clientv3.WatchResponse, 20)
				server := &Server{
					cli:     &clientv3.Client{KV: fakeKV{}, Watcher: fakeWatcher{responses: responses}},
					root:    "/root",
					running: make(chan struct{}),
				}
				var buffered func() int
				var finalErr func() error
				if recursive {
					_, changes, err := server.WatchRecursive(t.Context(), "dir")
					require.NoError(t, err)
					buffered = func() int { return len(changes) }
					finalErr = func() error {
						for wd := range changes {
							if wd.Err != nil {
								return wd.Err
							}
						}
						return nil
					}
				} else {
					_, changes, err := server.Watch(t.Context(), "dir/key")
					require.NoError(t, err)
					buffered = func() int { return len(changes) }
					finalErr = func() error {
						for wd := range changes {
							if wd.Err != nil {
								return wd.Err
							}
						}
						return nil
					}
				}

				// Fill the notifications channel, so that the watch goroutine blocks on the next send.
				for i := range 11 {
					responses <- put(i)
				}
				// The watch buffers 10 notifications.
				require.Eventually(t, func() bool { return buffered() == 10 }, 30*time.Second, time.Millisecond)

				// The first step of Close, then the canceled response that closing the client produces.
				close(server.running)
				responses <- clientv3.WatchResponse{Canceled: true}

				err := finalErr()
				require.True(t, topo.IsErrType(err, topo.ConnectionClosed), "expected topo.ConnectionClosed, got %v", err)
			}
		})
	}
}
