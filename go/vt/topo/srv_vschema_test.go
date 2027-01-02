/*
Copyright 2027 The Vitess Authors.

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

package topo_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
	"vitess.io/vitess/go/vt/topo/memorytopo"
)

// TestUpdateSrvVSchemaFieldsRetriesOnBadVersion verifies that
// UpdateSrvVSchemaFields re-reads the SrvVSchema and retries its update when a
// concurrent writer changes the record between the read and the update.
func TestUpdateSrvVSchemaFieldsRetriesOnBadVersion(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	ts := memorytopo.NewServer(ctx, "cell1")
	require.NoError(t, ts.UpdateSrvVSchema(ctx, "cell1", &vschemapb.SrvVSchema{}))

	calls := 0
	err := ts.UpdateSrvVSchemaFields(ctx, "cell1", func(srvVSchema *vschemapb.SrvVSchema) error {
		calls++
		if calls == 1 {
			// Simulate a concurrent writer updating the SrvVSchema after our
			// initial read, making the pending update fail with BadVersion.
			require.NoError(t, ts.UpdateSrvVSchema(ctx, "cell1", &vschemapb.SrvVSchema{
				RoutingRules: &vschemapb.RoutingRules{Rules: []*vschemapb.RoutingRule{{
					FromTable: "concurrent",
					ToTables:  []string{"other.table"},
				}}},
			}))
		}
		srvVSchema.MirrorRules = &vschemapb.MirrorRules{}
		return nil
	})
	require.NoError(t, err)
	assert.Equal(t, 2, calls)

	got, err := ts.GetSrvVSchema(ctx, "cell1")
	require.NoError(t, err)
	require.Len(t, got.GetRoutingRules().GetRules(), 1)
	assert.Equal(t, "concurrent", got.GetRoutingRules().GetRules()[0].GetFromTable())
	require.NotNil(t, got.GetMirrorRules())
}
