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

package tabletmanager

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"

	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tmclient"
)

func TestCheckFencingToken(t *testing.T) {
	ctx := t.Context()
	ts := memorytopo.NewServer(ctx, "zone1")
	t.Cleanup(ts.Close)

	tm := &TabletManager{
		TopoServer: ts,
	}

	const scope = "cluster_migrate_fence:commerce"

	// Unfenced callers remain backward-compatible.
	require.NoError(t, tm.checkFencingToken(ctx))

	// First fenced request advances high-water to 3.
	ctx3 := tmclient.WithFencingToken(ctx, scope, 3)
	require.NoError(t, tm.checkFencingToken(ctx3))

	// Same epoch remains valid while caller holds the lock.
	require.NoError(t, tm.checkFencingToken(ctx3))

	// Lower epoch is rejected immediately with Code_ABORTED.
	ctx2 := tmclient.WithFencingToken(ctx, scope, 2)
	err := tm.checkFencingToken(ctx2)
	require.Error(t, err)
	assert.Equal(t, vtrpcpb.Code_ABORTED, vterrors.Code(err))

	// Incoming gRPC metadata carries the token across the wire.
	mdCtx4 := metadata.NewIncomingContext(ctx, metadata.Pairs(
		tmclient.FencingScopeHeader, scope,
		tmclient.FencingEpochHeader, "4",
	))
	require.NoError(t, tm.checkFencingToken(mdCtx4))

	// Now epoch 3 is stale after epoch 4 arrived over gRPC metadata.
	err = tm.checkFencingToken(ctx3)
	require.Error(t, err)
	assert.Equal(t, vtrpcpb.Code_ABORTED, vterrors.Code(err))

	// Simulate a freshly booted or reparented primary with an empty in-memory map
	// after a new operator bumped topo's authoritative fencing epoch to 7.
	require.NoError(t, ts.UpsertMetadata(ctx, scope, "7"))
	freshTM := &TabletManager{
		TopoServer: ts,
	}
	err = freshTM.checkFencingToken(mdCtx4)
	require.Error(t, err)
	assert.Equal(t, vtrpcpb.Code_ABORTED, vterrors.Code(err))

	ctx7 := tmclient.WithFencingToken(ctx, scope, 7)
	require.NoError(t, freshTM.checkFencingToken(ctx7))
}
