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

package tmclient

import (
	"context"
	"strconv"

	"google.golang.org/grpc/metadata"
)

const (
	// FencingScopeHeader is the gRPC metadata key carrying the monotonic
	// fencing scope (typically a topo metadata key such as
	// "cluster_migrate_fence:<keyspace>").
	FencingScopeHeader = "x-vt-fencing-scope"

	// FencingEpochHeader is the gRPC metadata key carrying the uint64 monotonic
	// fencing epoch allocated under a topo lock.
	FencingEpochHeader = "x-vt-fencing-epoch"
)

// FencingToken identifies a monotonic fencing epoch for a named scope so
// tablets can reject delayed in-flight RPCs from lease-expired zombie callers.
type FencingToken struct {
	// Scope names the fencing domain (and topo metadata key) on the tablet's cluster.
	Scope string

	// Epoch is the strictly increasing fencing token allocated when the caller
	// acquired the governing topology lock.
	Epoch uint64
}

type fencingTokenCtxKey struct{}

// WithFencingToken attaches a monotonic FencingToken to ctx for both in-process
// callers and outgoing gRPC TabletManager RPCs.
func WithFencingToken(ctx context.Context, scope string, epoch uint64) context.Context {
	if scope == "" || epoch == 0 {
		return ctx
	}
	tok := FencingToken{Scope: scope, Epoch: epoch}
	ctx = context.WithValue(ctx, fencingTokenCtxKey{}, tok)
	return metadata.AppendToOutgoingContext(
		ctx,
		FencingScopeHeader, scope,
		FencingEpochHeader, strconv.FormatUint(epoch, 10),
	)
}

// FencingTokenFromContext extracts a FencingToken from ctx, checking the
// in-process context value first and falling back to incoming gRPC metadata.
func FencingTokenFromContext(ctx context.Context) (FencingToken, bool) {
	if ctx == nil {
		return FencingToken{}, false
	}
	if tok, ok := ctx.Value(fencingTokenCtxKey{}).(FencingToken); ok && tok.Scope != "" && tok.Epoch > 0 {
		return tok, true
	}
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return FencingToken{}, false
	}
	scopes := md.Get(FencingScopeHeader)
	epochs := md.Get(FencingEpochHeader)
	if len(scopes) == 0 || len(epochs) == 0 {
		return FencingToken{}, false
	}
	scope := scopes[len(scopes)-1]
	epoch, err := strconv.ParseUint(epochs[len(epochs)-1], 10, 64)
	if err != nil || scope == "" || epoch == 0 {
		return FencingToken{}, false
	}
	return FencingToken{Scope: scope, Epoch: epoch}, true
}
