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

package workflow

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/topo/memorytopo"

	querypb "vitess.io/vitess/go/vt/proto/query"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
)

// TestReverseTrafficKeepsOriginalWorkflowFrozenWhenLocksAreLost confirms that
// when ReverseTraffic loses a keyspace lock right after it recreates the
// original workflow's streams, before any journal is written, those streams
// are left frozen, as they were before the switch.
func TestReverseTrafficKeepsOriginalWorkflowFrozenWhenLocksAreLost(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	t.Cleanup(cancel)

	const (
		workflowName       = "wf1"
		tableName          = "t1"
		sourceKeyspaceName = "sourceks"
		targetKeyspaceName = "targetks"
	)
	sourceKeyspace := &testKeyspace{KeyspaceName: sourceKeyspaceName, ShardNames: []string{"0"}}
	targetKeyspace := &testKeyspace{KeyspaceName: targetKeyspaceName, ShardNames: []string{"-80", "80-"}}

	env := newTestEnv(t, ctx, defaultCellName, sourceKeyspace, targetKeyspace)
	t.Cleanup(env.close)
	env.tmc.schema = map[string]*tabletmanagerdatapb.SchemaDefinition{
		tableName: {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{
				Name:   tableName,
				Schema: fmt.Sprintf("CREATE TABLE %s (id BIGINT, name VARCHAR(64), PRIMARY KEY (id))", tableName),
			}},
		},
	}

	// Writes were switched earlier, so ReverseTraffic runs wf1_reverse, whose
	// source keyspace, targetks, holds the original workflow wf1.
	env.tmc.reverse.Store(true)
	env.updateTableRoutingRules(t, ctx, allTabletTypes, []string{tableName},
		sourceKeyspaceName, targetKeyspaceName, targetKeyspaceName)

	// Every statement that targetks's primaries run once wf1's streams are
	// recreated, by tablet UID, in order.
	var mu sync.Mutex
	recorded := make(map[uint32][]string)
	record := func(_ context.Context, tablet *topodatapb.Tablet, query string) {
		mu.Lock()
		defer mu.Unlock()
		recorded[tablet.Alias.Uid] = append(recorded[tablet.Alias.Uid], query)
	}
	var loseLocks sync.Once
	createWFQR := &queryResult{
		query:  "/insert into _vt.vreplication.*",
		result: &querypb.QueryResult{},
		beforeReturnHook: func(ctx context.Context, tablet *topodatapb.Tablet, query string) {
			record(ctx, tablet, query)
			// The keyspace locks are lost once the streams are recreated.
			loseLocks.Do(func() {
				env.topoFactory.AddOperationError(memorytopo.CheckLock, "^keyspaces/",
					errors.New("lock lease expired"))
			})
		},
	}
	// Whatever targetks's primaries run afterwards is accepted and recorded,
	// so that the check below doesn't depend on how wf1 is kept frozen.
	anyQR := &queryResult{
		query:            "/.*",
		result:           &querypb.QueryResult{},
		beforeReturnHook: record,
	}

	env.tmc.expectVRQueryResultOnKeyspaceTablets(sourceKeyspaceName, &queryResult{
		query:  "/select vrepl_id, table_name, lastpk from _vt.copy_state.*",
		result: &querypb.QueryResult{},
	})
	for range targetKeyspace.ShardNames { // Per stream
		env.tmc.expectVRQueryResultOnKeyspaceTablets(targetKeyspaceName, &queryResult{
			query:  "/select val from _vt.resharding_journal.*",
			result: &querypb.QueryResult{},
		})
	}
	for range targetKeyspace.ShardNames { // Per stream
		env.tmc.expectVRQueryResultOnKeyspaceTablets(targetKeyspaceName, &queryResult{
			query:  fmt.Sprintf("LOCK TABLES `%s` READ", tableName),
			result: &querypb.QueryResult{},
		})
	}
	for range targetKeyspace.ShardNames { // Per stream of wf1_reverse
		env.tmc.expectVRQueryResultOnKeyspaceTablets(sourceKeyspaceName, &queryResult{
			query:  "/update _vt.vreplication set state='Stopped', message='stopped for cutover' where id=.*",
			result: &querypb.QueryResult{},
		})
	}
	// Each target shard's primary has one wf1 stream, which is deleted and
	// recreated.
	env.tmc.expectVRQueryResultOnKeyspaceTablets(targetKeyspaceName, &queryResult{
		query: fmt.Sprintf("delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'",
			targetKeyspaceName, workflowName),
		result: &querypb.QueryResult{},
	})
	env.tmc.expectVRQueryResultOnKeyspaceTablets(targetKeyspaceName, createWFQR)
	for range 3 {
		env.tmc.expectVRQueryResultOnKeyspaceTablets(targetKeyspaceName, anyQR)
	}

	_, err := env.ws.WorkflowSwitchTraffic(ctx, &vtctldatapb.WorkflowSwitchTrafficRequest{
		Keyspace:    targetKeyspaceName,
		Workflow:    workflowName,
		Direction:   int32(DirectionBackward),
		TabletTypes: allTabletTypes,
	})
	require.ErrorContains(t, err, "locks were lost")
	require.ErrorContains(t, err, "lock lease expired")

	// Every expected query up to the recreation of wf1's streams ran.
	env.tmc.mu.Lock()
	for tabletID, queries := range env.tmc.vrQueries {
		for _, query := range queries {
			assert.Same(t, anyQR, query, "query %q not run on tablet %d", query.query, tabletID)
		}
	}
	env.tmc.mu.Unlock()

	// wf1's streams were recreated on each target shard's primary, no journal
	// was created, and the last statement there that sets wf1's message left
	// it frozen.
	mu.Lock()
	defer mu.Unlock()
	require.Len(t, recorded, len(targetKeyspace.ShardNames))
	frozenMessage := fmt.Sprintf("'%s'", Frozen)
	wf1Filter := regexp.MustCompile(fmt.Sprintf(`workflow\s*=\s*'%s'`, workflowName))
	setMessage := regexp.MustCompile(`message\s*=\s*'([^']*)'`)
	for tabletID, queries := range recorded {
		require.True(t, strings.HasPrefix(queries[0], "insert into _vt.vreplication"),
			"tablet %d: %s", tabletID, queries[0])
		frozen := strings.Contains(queries[0], frozenMessage)
		for _, query := range queries[1:] {
			assert.NotContains(t, query, "insert into _vt.resharding_journal", "tablet %d", tabletID)
			if !wf1Filter.MatchString(query) {
				continue
			}
			if match := setMessage.FindStringSubmatch(query); match != nil {
				frozen = match[1] == Frozen
			}
		}
		assert.True(t, frozen, "tablet %d: the original workflow's recreated stream is not frozen: %q",
			tabletID, queries)
	}
}
