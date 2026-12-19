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

package consultopo

import (
	"context"
	"path"
	"time"

	"github.com/hashicorp/consul/api/v2"
	"github.com/spf13/pflag"

	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/utils"
)

var watchPollDuration = 30 * time.Second

func init() {
	servenv.RegisterFlagsForTopoBinaries(registerWatchFlags)
}

func registerWatchFlags(fs *pflag.FlagSet) {
	utils.SetFlagDurationVar(fs, &watchPollDuration, "topo-consul-watch-poll-duration", watchPollDuration, "time of the long poll for watch queries.")
}

// Watch is part of the topo.Conn interface.
func (s *Server) Watch(ctx context.Context, filePath string) (*topo.WatchData, <-chan *topo.WatchData, error) {
	// Initial get.
	nodePath := path.Join(s.root, filePath)
	if err := s.checkClosed(nodePath); err != nil {
		return nil, nil, err
	}
	options := &api.QueryOptions{}

	initialCtx, initialCancel := context.WithTimeout(ctx, topo.RemoteOperationTimeout)
	defer initialCancel()

	pair, _, err := s.kv.Get(nodePath, options.WithContext(initialCtx))
	if err != nil {
		return nil, nil, err
	}
	if pair == nil {
		// Node doesn't exist.
		return nil, nil, topo.NewError(topo.NoNode, nodePath)
	}

	// Initial value to return.
	wd := &topo.WatchData{
		Contents: pair.Value,
		Version:  ConsulVersion(pair.ModifyIndex),
	}

	// The polls below run under watchCtx, which ends with the caller's ctx
	// or when the server is closed, so that Close does not leave a poll
	// running for up to the poll duration, nor a watch silently stuck.
	watchCtx, watchCancel := context.WithCancel(ctx)
	go func() {
		select {
		case <-s.closed:
			watchCancel()
		case <-watchCtx.Done():
		}
	}()

	// Create the notifications channel, send updates to it.
	notifications := make(chan *topo.WatchData, 10)
	go func() {
		defer close(notifications)
		defer watchCancel()

		var getCtx context.Context
		// Initialize to no-op function to avoid having to check for nil.
		cancelGetCtx := func() {}

		defer cancelGetCtx()

		for {
			// Wait/poll until we get a new version.
			// Get with a WaitIndex and WaitTime will return
			// the current version at the end of WaitTime
			// if it didn't change. So we just check for that
			// and swallow the notifications when version matches.
			waitIndex := pair.ModifyIndex
			opts := &api.QueryOptions{
				WaitIndex: waitIndex,
				WaitTime:  watchPollDuration,
			}

			// Make a new Context for just this one Get() call.
			// The server should send us something after WaitTime at the latest.
			// If it takes more than 2x that long, assume we've lost contact.
			// This essentially uses WaitTime as a heartbeat interval to detect
			// a dead connection.
			cancelGetCtx()
			getCtx, cancelGetCtx = context.WithTimeout(watchCtx, 2*opts.WaitTime)

			pair, _, err = s.kv.Get(nodePath, opts.WithContext(getCtx))
			if err != nil {
				// Serious error, context timeout/cancelled, or server closed.
				notifications <- &topo.WatchData{
					Err: s.watchEndError(ctx, getCtx, err, nodePath),
				}
				cancelGetCtx()
				return
			}

			// If the node disappeared, pair is nil.
			if pair == nil {
				notifications <- &topo.WatchData{
					Err: topo.NewError(topo.NoNode, nodePath),
				}
				cancelGetCtx()
				return
			}

			// If we got a new value, send it.
			if pair.ModifyIndex != waitIndex {
				notifications <- &topo.WatchData{
					Contents: pair.Value,
					Version:  ConsulVersion(pair.ModifyIndex),
				}
			}

			// See if the watch was canceled or the server closed.
			select {
			case <-watchCtx.Done():
				notifications <- &topo.WatchData{
					Err: s.watchEndError(ctx, watchCtx, watchCtx.Err(), nodePath),
				}
				cancelGetCtx()
				return
			default:
			}
		}
	}()

	return wd, notifications, nil
}

// WatchRecursive is part of the topo.Conn interface.
func (s *Server) WatchRecursive(_ context.Context, path string) ([]*topo.WatchDataRecursive, <-chan *topo.WatchDataRecursive, error) {
	// This isn't implemented yet, but likely can be implemented using List
	// with blocking logic like how we use Get with blocking for regular Watch.
	// See also how https://www.consul.io/docs/dynamic-app-config/watches#keyprefix
	// works under the hood.
	return nil, nil, topo.NewError(topo.NoImplementation, path)
}
