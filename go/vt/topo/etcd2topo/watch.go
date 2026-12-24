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

package etcd2topo

import (
	"context"
	"log/slog"
	"path"
	"strings"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"

	"vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vterrors"

	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/topo"
)

// Watch is part of the topo.Conn interface.
func (s *Server) Watch(ctx context.Context, filePath string) (*topo.WatchData, <-chan *topo.WatchData, error) {
	if err := s.checkClosed(filePath); err != nil {
		return nil, nil, err
	}
	// The watch goroutine uses this client rather than s.cli, which Close
	// sets to nil concurrently.
	cli := s.cli
	nodePath := path.Join(s.root, filePath)

	// Get the initial version of the file
	initialCtx, initialCancel := context.WithTimeout(ctx, topo.RemoteOperationTimeout)
	defer initialCancel()
	initial, err := cli.Get(initialCtx, nodePath)
	if err != nil {
		// Generic error.
		return nil, nil, convertError(err, nodePath)
	}

	if len(initial.Kvs) != 1 {
		// Node doesn't exist.
		return nil, nil, topo.NewError(topo.NoNode, nodePath)
	}
	wd := &topo.WatchData{
		Contents: initial.Kvs[0].Value,
		// ModRevision is used for the topo.Version value as we get the new Revision value back
		// when updating the file/key within a transaction in file.go and so this is the opaque
		// version that we can use to enforce serializabile writes for the file/key.
		Version: EtcdVersion(initial.Kvs[0].ModRevision),
	}

	// Create an outer context that will be canceled on return and will cancel all inner watches.
	outerCtx, outerCancel := context.WithCancel(ctx)

	// Create a context, will be used to cancel the watch on retry.
	watchCtx, watchCancel := context.WithCancel(outerCtx)

	// Create the Watcher.  We start watching from the response we
	// got, not from the file original version, as the server may
	// not have that much history.
	watcher := cli.Watch(watchCtx, nodePath, clientv3.WithRev(initial.Header.Revision))
	if watcher == nil {
		watchCancel()
		outerCancel()
		return nil, nil, vterrors.Errorf(vtrpc.Code_INVALID_ARGUMENT, "Watch failed")
	}

	// Create the notifications channel, send updates to it.
	notifications := make(chan *topo.WatchData, 10)
	go func() {
		defer close(notifications)
		defer outerCancel()

		rev := initial.Header.Revision
		var watchRetries int
		for {
			select {
			case <-s.running:
				// The server was closed. Tell the consumer, so that it can
				// watch again on whatever connection replaces this one.
				notifications <- &topo.WatchData{Err: topo.NewError(topo.ConnectionClosed, nodePath)}
				return
			case <-watchCtx.Done():
				// This includes context cancellation errors.
				notifications <- &topo.WatchData{
					Err: convertError(watchCtx.Err(), nodePath),
				}
				return
			case wresp, ok := <-watcher:
				if !ok {
					// Close closes the client, and with it this watcher,
					// right after closing s.running. Prefer the close over a
					// retry on the closed client.
					select {
					case <-s.running:
						notifications <- &topo.WatchData{Err: topo.NewError(topo.ConnectionClosed, nodePath)}
						return
					default:
					}
					if watchRetries > 10 {
						t := time.NewTimer(time.Duration(watchRetries) * time.Second)
						select {
						case <-t.C:
							t.Stop()
						case <-s.running:
							t.Stop()
							continue
						case <-watchCtx.Done():
							t.Stop()
							continue
						}
					}
					watchRetries++
					// Cancel inner context on retry and create new one.
					watchCancel()
					watchCtx, watchCancel = context.WithCancel(ctx)
					newWatcher := cli.Watch(watchCtx, nodePath, clientv3.WithRev(rev))
					if newWatcher == nil {
						log.Warn("watch failed and get a nil channel returned", slog.String("path", nodePath), slog.Int64("revision", rev))
					} else {
						watcher = newWatcher
					}
					continue
				}

				watchRetries = 0

				if wresp.Canceled {
					// Close cancels the client's watch streams right after closing s.running, and the
					// client can deliver that as a final canceled response, whose error converts to
					// topo.Interrupted. Report the close instead, as the !ok branch does.
					select {
					case <-s.running:
						notifications <- &topo.WatchData{Err: topo.NewError(topo.ConnectionClosed, nodePath)}
						return
					default:
					}
					// Final notification.
					notifications <- &topo.WatchData{
						Err: convertError(wresp.Err(), nodePath),
					}
					return
				}

				rev = wresp.Header.GetRevision()

				for _, ev := range wresp.Events {
					switch ev.Type {
					case mvccpb.PUT:
						notifications <- &topo.WatchData{
							Contents: ev.Kv.Value,
							Version:  EtcdVersion(ev.Kv.ModRevision),
						}
					case mvccpb.DELETE:
						// Node is gone, send a final notice.
						notifications <- &topo.WatchData{
							Err: topo.NewError(topo.NoNode, nodePath),
						}
						return
					default:
						notifications <- &topo.WatchData{
							Err: vterrors.Errorf(vtrpc.Code_INTERNAL, "unexpected event received: %v", ev),
						}
						return
					}
				}
			}
		}
	}()

	return wd, notifications, nil
}

// WatchRecursive is part of the topo.Conn interface.
func (s *Server) WatchRecursive(ctx context.Context, dirpath string) ([]*topo.WatchDataRecursive, <-chan *topo.WatchDataRecursive, error) {
	if err := s.checkClosed(dirpath); err != nil {
		return nil, nil, err
	}
	// The watch goroutine uses this client rather than s.cli, which Close
	// sets to nil concurrently.
	cli := s.cli
	nodePath := path.Join(s.root, dirpath)
	if !strings.HasSuffix(nodePath, "/") {
		nodePath = nodePath + "/"
	}

	// Get the initial version of the file
	initial, err := cli.Get(ctx, nodePath, clientv3.WithPrefix())
	if err != nil {
		return nil, nil, convertError(err, nodePath)
	}

	var initialwd []*topo.WatchDataRecursive

	for _, kv := range initial.Kvs {
		var wd topo.WatchDataRecursive
		wd.Path = string(kv.Key)
		wd.Contents = kv.Value
		wd.Version = EtcdVersion(initial.Kvs[0].ModRevision)
		initialwd = append(initialwd, &wd)
	}

	// Create an outer context that will be canceled on return and will cancel all inner watches.
	outerCtx, outerCancel := context.WithCancel(ctx)

	// Create a context, will be used to cancel the watch on retry.
	watchCtx, watchCancel := context.WithCancel(outerCtx)

	// Create the Watcher.  We start watching from the response we
	// got, not from the file original version, as the server may
	// not have that much history.
	watcher := cli.Watch(watchCtx, nodePath, clientv3.WithRev(initial.Header.Revision), clientv3.WithPrefix())
	if watcher == nil {
		watchCancel()
		outerCancel()
		return nil, nil, vterrors.Errorf(vtrpc.Code_INVALID_ARGUMENT, "Watch failed")
	}

	// Create the notifications channel, send updates to it.
	notifications := make(chan *topo.WatchDataRecursive, 10)
	go func() {
		defer close(notifications)
		defer outerCancel()

		rev := initial.Header.Revision
		var watchRetries int
		for {
			select {
			case <-s.running:
				// The server was closed. Tell the consumer, so that it can
				// watch again on whatever connection replaces this one.
				notifications <- &topo.WatchDataRecursive{Err: topo.NewError(topo.ConnectionClosed, nodePath)}
				return
			case <-watchCtx.Done():
				// This includes context cancellation errors.
				notifications <- &topo.WatchDataRecursive{
					Err: convertError(watchCtx.Err(), nodePath),
				}
				return
			case wresp, ok := <-watcher:
				if !ok {
					// Close closes the client, and with it this watcher,
					// right after closing s.running. Prefer the close over a
					// retry on the closed client.
					select {
					case <-s.running:
						notifications <- &topo.WatchDataRecursive{Err: topo.NewError(topo.ConnectionClosed, nodePath)}
						return
					default:
					}
					if watchRetries > 10 {
						select {
						case <-time.After(time.Duration(watchRetries) * time.Second):
						case <-s.running:
							continue
						case <-watchCtx.Done():
							continue
						}
					}
					watchRetries++
					// Cancel inner context on retry and create new one.
					watchCancel()
					watchCtx, watchCancel = context.WithCancel(ctx)

					newWatcher := cli.Watch(watchCtx, nodePath, clientv3.WithRev(rev), clientv3.WithPrefix())
					if newWatcher == nil {
						log.Warn("watch failed and get a nil channel returned", slog.String("path", nodePath), slog.Int64("revision", rev))
					} else {
						watcher = newWatcher
					}
					continue
				}

				watchRetries = 0

				if wresp.Canceled {
					// Close cancels the client's watch streams right after closing s.running, and the
					// client can deliver that as a final canceled response, whose error converts to
					// topo.Interrupted. Report the close instead, as the !ok branch does.
					select {
					case <-s.running:
						notifications <- &topo.WatchDataRecursive{Err: topo.NewError(topo.ConnectionClosed, nodePath)}
						return
					default:
					}
					// Final notification.
					notifications <- &topo.WatchDataRecursive{
						Err: convertError(wresp.Err(), nodePath),
					}
					return
				}

				rev = wresp.Header.GetRevision()

				for _, ev := range wresp.Events {
					switch ev.Type {
					case mvccpb.PUT:
						notifications <- &topo.WatchDataRecursive{
							Path:     string(ev.Kv.Key),
							Contents: ev.Kv.Value,
							Version:  EtcdVersion(ev.Kv.ModRevision),
						}
					case mvccpb.DELETE:
						notifications <- &topo.WatchDataRecursive{
							Path: string(ev.Kv.Key),
							Err:  topo.NewError(topo.NoNode, nodePath),
						}
					}
				}
			}
		}
	}()

	return initialwd, notifications, nil
}
