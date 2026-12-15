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
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/vtenv"

	querypb "vitess.io/vitess/go/vt/proto/query"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
)

// leaseFactory creates memorytopo connections whose locks expire when they are
// not checked for longer than ttl, as with the etcd topo, where a lock's lease
// is renewed only when the lock is checked.
type leaseFactory struct {
	*memorytopo.Factory
	ttl time.Duration
}

func (f *leaseFactory) Create(cell, serverAddr, root string) (topo.Conn, error) {
	conn, err := f.Factory.Create(cell, serverAddr, root)
	if err != nil {
		return nil, err
	}
	return &leaseConn{Conn: conn, ttl: f.ttl}, nil
}

type leaseConn struct {
	topo.Conn
	ttl time.Duration
}

func (c *leaseConn) Lock(
	ctx context.Context, dirPath, contents string,
) (topo.LockDescriptor, error) {
	ld, err := c.Conn.Lock(ctx, dirPath, contents)
	if err != nil {
		return nil, err
	}
	return &leaseLock{LockDescriptor: ld, ttl: c.ttl, renewed: time.Now()}, nil
}

type leaseLock struct {
	topo.LockDescriptor
	ttl time.Duration

	mu      sync.Mutex
	renewed time.Time
}

func (l *leaseLock) Check(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if time.Since(l.renewed) > l.ttl {
		return errors.New("lease expired")
	}
	l.renewed = time.Now()
	return nil
}

// TestMoveTablesCompleteKeepsKeyspaceLocks checks that MoveTablesComplete
// keeps the source and target keyspace locks while it drops the source
// tables. The test topo expires a lock that is not checked within its lease
// TTL, as the etcd topo does, and dropping the first source table takes longer
// than that. Without the locks being kept alive, Complete fails after the
// tables are dropped, when it updates the denied tables, and leaves the
// workflow's streams and routing rules behind.
func TestMoveTablesCompleteKeepsKeyspaceLocks(t *testing.T) {
	const (
		workflowName       = "wf1"
		tableName          = "t1"
		sourceKeyspaceName = "sourceks"
		targetKeyspaceName = "targetks"
		keepAliveInterval  = 100 * time.Millisecond
		// The lease outlasts several missed checks, so a stalled test runner
		// does not lose the lock, and the drop outlasts the lease.
		leaseTTL  = 10 * keepAliveInterval
		dropDelay = 2 * leaseTTL
	)
	defaultInterval := keyspaceLockKeepAliveInterval
	keyspaceLockKeepAliveInterval = keepAliveInterval
	t.Cleanup(func() { keyspaceLockKeepAliveInterval = defaultInterval })
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	t.Cleanup(cancel)

	sourceKeyspace := &testKeyspace{KeyspaceName: sourceKeyspaceName, ShardNames: []string{"0"}}
	targetKeyspace := &testKeyspace{
		KeyspaceName: targetKeyspaceName,
		ShardNames:   []string{"-80", "80-"},
	}
	env := newTestEnv(t, ctx, defaultCellName, sourceKeyspace, targetKeyspace)
	t.Cleanup(env.close)

	// Run the workflow server on a topo server whose locks expire, over the
	// same data as the test environment's.
	factory := &leaseFactory{Factory: env.topoFactory, ttl: leaseTTL}
	leaseTS, err := topo.NewWithFactory(factory, "" /* serverAddress */, "" /* root */)
	require.NoError(t, err)
	t.Cleanup(leaseTS.Close)
	env.ws = NewServer(vtenv.NewTestEnv(), leaseTS, env.tmc)

	env.tmc.schema = map[string]*tabletmanagerdatapb.SchemaDefinition{
		tableName: {
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{
				Name:   tableName,
				Schema: fmt.Sprintf("CREATE TABLE %s (id BIGINT, PRIMARY KEY (id))", tableName),
			}},
		},
	}
	env.tmc.frozen.Store(true)
	env.tmc.expectVRQueryResultOnKeyspaceTablets(sourceKeyspaceName, &queryResult{
		query:  fmt.Sprintf("drop table `vt_%s`.`%s`", sourceKeyspaceName, tableName),
		result: &querypb.QueryResult{},
		// A slow DROP TABLE, which outlasts the locks' lease.
		beforeReturnHook: func(ctx context.Context, _ *topodatapb.Tablet, _ string) {
			select {
			case <-time.After(dropDelay):
			case <-ctx.Done():
			}
		},
	})
	env.tmc.expectVRQueryResultOnKeyspaceTablets(sourceKeyspaceName, &queryResult{
		query: fmt.Sprintf(
			"delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'",
			sourceKeyspaceName, ReverseWorkflowName(workflowName)),
		result: &querypb.QueryResult{},
	})
	env.tmc.expectVRQueryResultOnKeyspaceTablets(targetKeyspaceName, &queryResult{
		query: fmt.Sprintf(
			"delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'",
			targetKeyspaceName, workflowName),
		result: &querypb.QueryResult{},
	})
	// Set up the routing rules as they are after SwitchTraffic.
	env.updateTableRoutingRules(t, ctx, nil, []string{tableName},
		sourceKeyspaceName, targetKeyspaceName, targetKeyspaceName)

	got, err := env.ws.MoveTablesComplete(ctx, &vtctldatapb.MoveTablesCompleteRequest{
		TargetKeyspace: targetKeyspaceName,
		Workflow:       workflowName,
	})
	require.NoError(t, err)
	require.Equal(t, &vtctldatapb.MoveTablesCompleteResponse{
		Summary: fmt.Sprintf("Successfully completed the %s workflow in the %s keyspace",
			workflowName, targetKeyspaceName),
	}, got)

	// The workflow's artifacts, which are removed after the tables are
	// dropped, are gone.
	rr, err := env.ts.GetRoutingRules(ctx)
	require.NoError(t, err)
	require.Empty(t, rr.Rules)
	for _, keyspace := range []*testKeyspace{sourceKeyspace, targetKeyspace} {
		for _, shardName := range keyspace.ShardNames {
			checkDenyList(t, env.ts, keyspace.KeyspaceName, shardName, nil, false)
		}
	}
}
