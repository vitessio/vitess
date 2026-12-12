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

func TestReferenceLeftJoinLimitedLiteralHashRoute(t *testing.T) {
	vschema := loadSchema(t, "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(vtenv.NewTestEnv(), vschema, TestBuilder)
	require.NoError(t, err)

	plan, err := TestBuilder("select r.id, u.id from ref r left join (select id from user where id=1 limit 1) u on r.id < u.id", vw, "user")
	require.NoError(t, err)
	route, ok := plan.Instructions.(*engine.Route)
	require.True(t, ok, "got %T", plan.Instructions)
	require.Equal(t, engine.EqualUnique, route.Opcode)
	require.Contains(t, route.Query, "left join")
	require.Contains(t, route.Query, "<")
	require.Contains(t, route.Query, "limit 1")
}
