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

package vdiff

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/vtgate/engine"
)

// TestShardStreamerStopsOnCancel tests that a merge sort returns the error of a
// failed shard while another shard has nothing to send.
func TestShardStreamerStopsOnCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		failed := &shardStreamer{result: make(chan *sqltypes.Result), err: errors.New("shard failed")}
		close(failed.result)
		idle := &shardStreamer{result: make(chan *sqltypes.Result)}
		ms := &engine.MergeSort{Primitives: []engine.StreamExecutor{failed, idle}}

		err := ms.TryStreamExecute(t.Context(), nil, nil, true, func(*sqltypes.Result) error { return nil })
		require.EqualError(t, err, "shard failed")
	})
}

// TestShardStreamerKeepsChannel tests that a canceled stream does not take rows
// from the channel of the next diff.
func TestShardStreamerKeepsChannel(t *testing.T) {
	// The streamer's select picks a ready case at random, so try many times.
	for range 100 {
		ctx, cancel := context.WithCancel(t.Context())
		sm := &shardStreamer{result: make(chan *sqltypes.Result, 1)}
		sm.result <- &sqltypes.Result{}
		next := make(chan *sqltypes.Result, 1)
		next <- &sqltypes.Result{}

		err := sm.StreamExecute(ctx, nil, nil, false, false, func(*sqltypes.Result) error {
			cancel()
			sm.result = next
			return nil
		})
		require.ErrorIs(t, err, context.Canceled)
		require.Len(t, next, 1)
	}
}
