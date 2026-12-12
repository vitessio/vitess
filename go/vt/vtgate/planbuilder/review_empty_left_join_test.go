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

package planbuilder

import (
	"testing"

	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/test/vschemawrapper"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vtgate/engine"
)

// TestEmptyLeftJoinPreservesNullableInput checks that later route selection
// cannot drop the nullable input whose columns are still in the projection.
func TestEmptyLeftJoinPreservesNullableInput(t *testing.T) {
	vschema := loadSchema(t, "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(vtenv.NewTestEnv(), vschema, TestBuilder)
	require.NoError(t, err)

	plan, err := TestBuilder("select e.id from user.ref_with_source r left join user.user e on 1=0 left join main.source_of_ref s on s.id=r.id", vw, "user")
	require.NoError(t, err)
	route, ok := plan.Instructions.(*engine.Route)
	require.True(t, ok, "got %T", plan.Instructions)
	require.Equal(t, engine.Reference, route.Opcode)
	require.Equal(t, "user", route.Keyspace.Name)
	require.Contains(t, route.Query, "select e.id")
	require.Contains(t, route.Query, "left join "+"`user`"+" as e on 1 = 0")
}
