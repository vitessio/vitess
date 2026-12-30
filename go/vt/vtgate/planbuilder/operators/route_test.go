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

package operators

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/test/vschemawrapper"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vtgate/engine"
	"vitess.io/vitess/go/vt/vtgate/planbuilder/plancontext"
	"vitess.io/vitess/go/vt/vtgate/semantics"
	"vitess.io/vitess/go/vt/vtgate/vindexes"
)

func TestRouteClonePinned(t *testing.T) {
	ks := &vindexes.Keyspace{Name: "ks", Sharded: true}
	route := &Route{
		unaryOperator: newUnaryOp(&Route{Routing: &NoneRouting{keyspace: ks}}),
		Routing:       &ShardedRouting{keyspace: ks, RouteOpCode: engine.Scatter},
		Pinned:        &ShardedRouting{keyspace: ks, RouteOpCode: engine.EqualUnique},
	}

	clone := route.Clone(route.Inputs()).(*Route)
	require.NotSame(t, route.Pinned, clone.Pinned)

	// mutating the clone's pin must not reach through to the original
	clone.Pinned.RouteOpCode = engine.Scatter
	assert.Equal(t, engine.EqualUnique, route.Pinned.RouteOpCode)
}

func TestResetRoutingLogicKeepsPredicatesOnce(t *testing.T) {
	ctx := &plancontext.PlanningContext{
		SemTable: semantics.EmptySemTable(),
		VSchema:  &vschemawrapper.VSchemaWrapper{Env: vtenv.NewTestEnv()},
	}
	seen := []sqlparser.Expr{sqlparser.NewColName("a"), sqlparser.NewColName("b")}
	routing := &ShardedRouting{keyspace: &vindexes.Keyspace{Name: "ks", Sharded: true}, SeenPredicates: seen}

	for range 2 {
		routing = routing.resetRoutingLogic(ctx).(*ShardedRouting)
	}
	assert.Equal(t, seen, routing.SeenPredicates)
}
