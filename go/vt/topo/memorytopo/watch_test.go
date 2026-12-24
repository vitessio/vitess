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

package memorytopo

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/topo"
)

// TestWatchEndsOnConnClose verifies that closing a connection ends the
// watches started on it with ErrConnectionClosed, then closes their channels,
// as the real backends do. The error is not topo.Interrupted, which srvtopo
// treats as its own cancellation and does not retry.
func TestWatchEndsOnConnClose(t *testing.T) {
	ctx := t.Context()
	_, factory := NewServerAndFactory(ctx, "cell")
	conn, err := factory.Create("cell", "", "")
	require.NoError(t, err)
	_, err = conn.Create(ctx, "dir/file", []byte("contents"))
	require.NoError(t, err)

	_, changes, err := conn.Watch(ctx, "dir/file")
	require.NoError(t, err)
	_, recursiveChanges, err := conn.WatchRecursive(ctx, "dir")
	require.NoError(t, err)

	conn.Close()
	conn.Close() // idempotent

	select {
	case wd, ok := <-changes:
		require.True(t, ok, "Watch channel closed without a final notification")
		require.ErrorIs(t, wd.Err, ErrConnectionClosed)
		require.True(t, topo.IsErrType(wd.Err, topo.ConnectionClosed))
		require.False(t, topo.IsErrType(wd.Err, topo.Interrupted))
	case <-time.After(30 * time.Second):
		t.Fatal("Watch did not notify within 30s of Close")
	}
	_, ok := <-changes
	require.False(t, ok, "Watch channel should be closed after the final notification")

	select {
	case wd, ok := <-recursiveChanges:
		require.True(t, ok, "WatchRecursive channel closed without a final notification")
		require.ErrorIs(t, wd.Err, ErrConnectionClosed)
		require.True(t, topo.IsErrType(wd.Err, topo.ConnectionClosed))
		require.False(t, topo.IsErrType(wd.Err, topo.Interrupted))
	case <-time.After(30 * time.Second):
		t.Fatal("WatchRecursive did not notify within 30s of Close")
	}
	_, ok = <-recursiveChanges
	require.False(t, ok, "WatchRecursive channel should be closed after the final notification")
}
