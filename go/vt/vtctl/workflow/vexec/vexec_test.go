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

package vexec

import (
	"context"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/key"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"

	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
)

const (
	testCell     = "zone1"
	testKeyspace = "ks"
	testWorkflow = "wf"
)

// slowTopoFactory creates connections to an in-memory topo whose reads each
// take latency.
type slowTopoFactory struct {
	*memorytopo.Factory
	latency time.Duration
}

func (f *slowTopoFactory) Create(cell, serverAddr, root string) (topo.Conn, error) {
	conn, err := f.Factory.Create(cell, serverAddr, root)
	if err != nil {
		return nil, err
	}
	return &slowTopoConn{Conn: conn, latency: f.latency}, nil
}

// slowTopoConn is a connection whose reads each take latency.
type slowTopoConn struct {
	topo.Conn
	latency time.Duration
}

// wait returns after the latency of one read, or when ctx ends.
func (c *slowTopoConn) wait(ctx context.Context) error {
	select {
	case <-time.After(c.latency):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *slowTopoConn) Get(ctx context.Context, filePath string) ([]byte, topo.Version, error) {
	if err := c.wait(ctx); err != nil {
		return nil, nil, err
	}
	return c.Conn.Get(ctx, filePath)
}

func (c *slowTopoConn) List(ctx context.Context, filePathPrefix string) ([]topo.KVInfo, error) {
	if err := c.wait(ctx); err != nil {
		return nil, err
	}
	return c.Conn.List(ctx, filePathPrefix)
}

func (c *slowTopoConn) ListDir(ctx context.Context, dirPath string, full bool) ([]topo.DirEntry, error) {
	if err := c.wait(ctx); err != nil {
		return nil, err
	}
	return c.Conn.ListDir(ctx, dirPath, full)
}

// addShards creates the shards in the test keyspace, each with a primary tablet.
func addShards(t *testing.T, ts *topo.Server, shards []string) {
	t.Helper()
	require.NoError(t, ts.CreateKeyspace(t.Context(), testKeyspace, &topodatapb.Keyspace{}))
	for i, shard := range shards {
		alias := &topodatapb.TabletAlias{Cell: testCell, Uid: uint32(100 + i)}
		require.NoError(t, ts.CreateShard(t.Context(), testKeyspace, shard))
		require.NoError(t, ts.CreateTablet(t.Context(), &topodatapb.Tablet{
			Alias:    alias,
			Keyspace: testKeyspace,
			Shard:    shard,
			Type:     topodatapb.TabletType_PRIMARY,
		}))
		_, err := ts.UpdateShardFields(t.Context(), testKeyspace, shard, func(si *topo.ShardInfo) error {
			si.PrimaryAlias = alias
			return nil
		})
		require.NoError(t, err)
	}
}

// newSlowServer returns a topo server that has the shards in the test keyspace
// and whose reads each take latency.
func newSlowServer(t *testing.T, shards []string, latency time.Duration) *topo.Server {
	t.Helper()
	setupTS, factory := memorytopo.NewServerAndFactory(t.Context(), testCell)
	t.Cleanup(setupTS.Close)
	addShards(t, setupTS, shards)

	ts, err := topo.NewWithFactory(&slowTopoFactory{Factory: factory, latency: latency}, "", "")
	require.NoError(t, err)
	t.Cleanup(ts.Close)
	return ts
}

// newTestVExec returns a VExec for the test workflow.
func newTestVExec(ts *topo.Server) *VExec {
	return NewVExec(testKeyspace, testWorkflow, ts, nil, sqlparser.NewTestParser())
}

// shardRecorder records the shards that its callback runs on.
type shardRecorder struct {
	mu     sync.Mutex
	shards []string
}

func (r *shardRecorder) callback(ctx context.Context, tablet *topo.TabletInfo) (*querypb.QueryResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.shards = append(r.shards, tablet.Shard)
	return &querypb.QueryResult{RowsAffected: 1}, nil
}

// sorted returns the recorded shards in order.
func (r *shardRecorder) sorted() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Sorted(slices.Values(r.shards))
}

// TestCallbackContextManyShards verifies that the time CallbackContext takes to
// find the primaries of a keyspace does not grow by a topo round trip per
// shard, so that it runs the callback on every shard of a large keyspace within
// the deadline that WorkflowDelete and WorkflowUpdate set.
func TestCallbackContextManyShards(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			numShards = 512
			latency   = 70 * time.Millisecond
		)
		shards, err := key.GenerateShardRanges(numShards, 0)
		require.NoError(t, err)
		ts := newSlowServer(t, shards, latency)

		ctx, cancel := context.WithTimeout(t.Context(), 2*topo.RemoteOperationTimeout)
		t.Cleanup(cancel)
		var recorder shardRecorder
		start := time.Now()
		results, err := newTestVExec(ts).CallbackContext(ctx, recorder.callback)
		elapsed := time.Since(start)

		require.NoError(t, err)
		assert.Len(t, results, numShards)
		assert.Equal(t, slices.Sorted(slices.Values(shards)), recorder.sorted())
		assert.Less(t, elapsed, numShards*latency/10)
	})
}

// TestCallbackContextLookupTimeout verifies that CallbackContext runs the
// callback on no shard when finding all the primaries takes longer than twice the
// remote operation timeout, even though each read takes less than that timeout
// and the caller sets no deadline.
func TestCallbackContextLookupTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		shards, err := key.GenerateShardRanges(8*int(topo.DefaultReadConcurrency), 0)
		require.NoError(t, err)
		ts := newSlowServer(t, shards, 4*time.Second)

		var recorder shardRecorder
		start := time.Now()
		results, err := newTestVExec(ts).CallbackContext(t.Context(), recorder.callback)
		elapsed := time.Since(start)

		require.ErrorContains(t, err, context.DeadlineExceeded.Error())
		assert.Empty(t, results)
		assert.Empty(t, recorder.sorted())
		assert.LessOrEqual(t, elapsed, 2*topo.RemoteOperationTimeout)
	})
}

// TestCallbackContextLeftoverShardLock verifies that a shard lock without a shard
// record does not stop CallbackContext from running the callback on every shard
// that has a record.
func TestCallbackContextLeftoverShardLock(t *testing.T) {
	ts := memorytopo.NewServer(t.Context(), testCell)
	t.Cleanup(ts.Close)
	shards := []string{"-40", "40-80", "80-c0", "c0-"}
	addShards(t, ts, shards)
	conn, err := ts.ConnForCell(t.Context(), topo.GlobalCell)
	require.NoError(t, err)
	_, err = conn.Create(t.Context(), "keyspaces/ks/shards/c0-e0/locks/1", nil)
	require.NoError(t, err)

	var recorder shardRecorder
	results, err := newTestVExec(ts).CallbackContext(t.Context(), recorder.callback)
	require.NoError(t, err)
	assert.Len(t, results, len(shards))
	assert.Equal(t, shards, recorder.sorted())
}

// TestCallbackContextIgnoresUntargetedShards verifies that a shard outside the
// shard subset that has no primary does not stop CallbackContext from running the
// callback on the subset.
func TestCallbackContextIgnoresUntargetedShards(t *testing.T) {
	ts := memorytopo.NewServer(t.Context(), testCell)
	t.Cleanup(ts.Close)
	addShards(t, ts, []string{"-40", "40-80", "80-c0", "c0-"})
	_, err := ts.UpdateShardFields(t.Context(), testKeyspace, "40-80", func(si *topo.ShardInfo) error {
		si.PrimaryAlias = nil
		return nil
	})
	require.NoError(t, err)

	vx := newTestVExec(ts)
	vx.SetShardSubset([]string{"c0-", "-40"})
	var recorder shardRecorder
	results, err := vx.CallbackContext(t.Context(), recorder.callback)
	require.NoError(t, err)
	assert.Len(t, results, 2)
	assert.Equal(t, []string{"-40", "c0-"}, recorder.sorted())
}

// TestCallbackContextLookupFailure verifies that CallbackContext runs the
// callback on no shard when the primary of any targeted shard cannot be found.
func TestCallbackContextLookupFailure(t *testing.T) {
	shards := []string{"-40", "40-80", "80-c0", "c0-"}
	testCases := []struct {
		name string

		// shards are the shards in the keyspace.
		shards []string

		// subset is the shard subset of the VExec.
		subset []string

		// setup changes the topo before the lookup.
		setup func(t *testing.T, ts *topo.Server)

		// wantErr is part of the message of the returned error.
		wantErr string

		// wantErrIs, if set, is an error that the returned error wraps.
		wantErrIs error

		// wantNoNode is whether the returned error is a NoNode topo error, which
		// WorkflowUpdate reports as a keyspace that does not exist.
		wantNoNode bool
	}{
		{
			name:   "shard without a primary",
			shards: shards,
			setup: func(t *testing.T, ts *topo.Server) {
				_, err := ts.UpdateShardFields(t.Context(), testKeyspace, "80-c0", func(si *topo.ShardInfo) error {
					si.PrimaryAlias = nil
					return nil
				})
				require.NoError(t, err)
			},
			wantErr:   "no primary found for shard ks/80-c0",
			wantErrIs: ErrNoShardPrimary,
		},
		{
			name:   "primary without a tablet record",
			shards: shards,
			setup: func(t *testing.T, ts *topo.Server) {
				require.NoError(t, ts.DeleteTablet(t.Context(), &topodatapb.TabletAlias{Cell: testCell, Uid: 102}))
			},
			wantErr: "unable to get primary tablet zone1-0000000102 for shard ks/80-c0",
		},
		{
			name:    "subset names an unknown shard",
			shards:  shards,
			subset:  []string{"-40", "-80"},
			wantErr: "shard -80 not found in keyspace ks",
		},
		{
			name:    "keyspace without shards",
			wantErr: "no shards found in keyspace ks",
		},
		{
			name: "keyspace does not exist",
			setup: func(t *testing.T, ts *topo.Server) {
				require.NoError(t, ts.DeleteKeyspace(t.Context(), testKeyspace))
			},
			wantErr:    "node doesn't exist",
			wantNoNode: true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ts := memorytopo.NewServer(t.Context(), testCell)
			t.Cleanup(ts.Close)
			addShards(t, ts, tc.shards)
			if tc.setup != nil {
				tc.setup(t, ts)
			}

			vx := newTestVExec(ts)
			vx.SetShardSubset(tc.subset)
			var recorder shardRecorder
			results, err := vx.CallbackContext(t.Context(), recorder.callback)
			require.ErrorContains(t, err, tc.wantErr)
			if tc.wantErrIs != nil {
				require.ErrorIs(t, err, tc.wantErrIs)
			}
			assert.Equal(t, tc.wantNoNode, topo.IsErrType(err, topo.NoNode))
			assert.Empty(t, results)
			assert.Empty(t, recorder.sorted())
		})
	}
}
