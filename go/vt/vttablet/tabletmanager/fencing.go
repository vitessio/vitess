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
	"context"
	"strconv"
	"strings"

	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tmclient"
)

// checkFencingToken enforces server-side monotonic fencing tokens carried in
// ctx (via in-process context or gRPC incoming metadata). Callers that do not
// send a fencing token are unaffected for backward compatibility.
//
// When a token is present, TabletManager first checks its in-memory high-water
// epoch for the token's scope, and then validates against the cluster's global
// topo metadata record (when TopoServer is configured) so even freshly booted
// or newly reparented primaries reject delayed zombie packets whose epoch was
// already superseded by a newer lock holder.
func (tm *TabletManager) checkFencingToken(ctx context.Context) error {
	tok, ok := tmclient.FencingTokenFromContext(ctx)
	if !ok {
		return nil
	}

	tm.fencingMu.Lock()
	cached := tm.fencingEpochs[tok.Scope]
	tm.fencingMu.Unlock()

	if tok.Epoch < cached {
		return vterrors.Errorf(vtrpcpb.Code_ABORTED,
			"fencing token stale for %q: epoch %d < high-water %d", tok.Scope, tok.Epoch, cached)
	}

	highWater := cached
	if tm.TopoServer != nil {
		raw, _, err := tm.TopoServer.GetMetadataWithVersion(ctx, tok.Scope)
		switch {
		case err == nil:
			topoEpoch, parseErr := strconv.ParseUint(strings.TrimSpace(raw), 10, 64)
			if parseErr != nil {
				return vterrors.Wrapf(parseErr, "invalid fencing epoch %q in topo for %q", raw, tok.Scope)
			}
			if topoEpoch > highWater {
				highWater = topoEpoch
			}
		case topo.IsErrType(err, topo.NoNode):
			// No topo high-water recorded yet; fall back to in-memory monotonicity.
		default:
			return vterrors.Wrapf(err, "failed to verify fencing epoch for %q in topo", tok.Scope)
		}
	}

	tm.fencingMu.Lock()
	if tm.fencingEpochs == nil {
		tm.fencingEpochs = make(map[string]uint64)
	}
	if existing := tm.fencingEpochs[tok.Scope]; existing > highWater {
		highWater = existing
	}
	if tok.Epoch < highWater {
		tm.fencingEpochs[tok.Scope] = highWater
		tm.fencingMu.Unlock()
		return vterrors.Errorf(vtrpcpb.Code_ABORTED,
			"fencing token stale for %q: epoch %d < high-water %d", tok.Scope, tok.Epoch, highWater)
	}
	if tok.Epoch > highWater {
		highWater = tok.Epoch
	}
	tm.fencingEpochs[tok.Scope] = highWater
	tm.fencingMu.Unlock()
	return nil
}
