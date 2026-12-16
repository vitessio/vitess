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
	"sync/atomic"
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

	// hang makes each lock check block until its ctx is done, as with an etcd
	// that doesn't answer, and then until release, which must be set with
	// hang, is closed, so that a test can tell when the check ends. checksHung
	// counts the checks that blocked.
	hang       atomic.Bool
	release    chan struct{}
	checksHung atomic.Int64
}

func (f *leaseFactory) Create(cell, serverAddr, root string) (topo.Conn, error) {
	conn, err := f.Factory.Create(cell, serverAddr, root)
	if err != nil {
		return nil, err
	}
	return &leaseConn{Conn: conn, factory: f}, nil
}

type leaseConn struct {
	topo.Conn
	factory *leaseFactory
}

func (c *leaseConn) Lock(
	ctx context.Context, dirPath, contents string,
) (topo.LockDescriptor, error) {
	ld, err := c.Conn.Lock(ctx, dirPath, contents)
	if err != nil {
		return nil, err
	}
	return &leaseLock{LockDescriptor: ld, factory: c.factory, renewed: time.Now()}, nil
}

type leaseLock struct {
	topo.LockDescriptor
	factory *leaseFactory

	mu      sync.Mutex
	renewed time.Time
}

func (l *leaseLock) Check(ctx context.Context) error {
	if l.factory.hang.Load() {
		l.factory.checksHung.Add(1)
		<-ctx.Done()
		<-l.factory.release
		return ctx.Err()
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if time.Since(l.renewed) > l.factory.ttl {
		return errors.New("lease expired")
	}
	l.renewed = time.Now()
	return nil
}

// TestWorkflowCleanupKeepsKeyspaceLocks checks that MoveTablesComplete and
// MoveTablesCancel keep the source and target keyspace locks while they drop
// tables. The test topo expires a lock that is not checked within its lease
// TTL, as the etcd topo does, and dropping the first table takes longer than
// that. Without the locks being kept alive, the command fails after the tables
// are dropped, when it updates the denied tables, and leaves the workflow's
// streams and routing rules behind.
func TestWorkflowCleanupKeepsKeyspaceLocks(t *testing.T) {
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

	// slowDrop is a DROP TABLE of the table in keyspace that outlasts the
	// locks' lease.
	slowDrop := func(keyspace string) *queryResult {
		return &queryResult{
			query:  fmt.Sprintf("drop table `vt_%s`.`%s`", keyspace, tableName),
			result: &querypb.QueryResult{},
			beforeReturnHook: func(ctx context.Context, _ *topodatapb.Tablet, _ string) {
				select {
				case <-time.After(dropDelay):
				case <-ctx.Done():
				}
			},
		}
	}
	// deleteStreams deletes the workflow's streams in keyspace, which the
	// command does only after it drops the tables.
	deleteStreams := func(keyspace, workflow string) *queryResult {
		return &queryResult{
			query: fmt.Sprintf(
				"delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'",
				keyspace, workflow),
			result: &querypb.QueryResult{},
		}
	}

	testCases := []struct {
		name          string
		sourceQueries []*queryResult
		targetQueries []*queryResult
		// frozen is whether the workflow is frozen, as it is after
		// SwitchTraffic.
		frozen bool
		run    func(t *testing.T, ctx context.Context, env *testEnv)
	}{
		{
			name: "MoveTablesComplete drops the source tables",
			sourceQueries: []*queryResult{
				slowDrop(sourceKeyspaceName),
				deleteStreams(sourceKeyspaceName, ReverseWorkflowName(workflowName)),
			},
			targetQueries: []*queryResult{
				deleteStreams(targetKeyspaceName, workflowName),
			},
			frozen: true,
			run: func(t *testing.T, ctx context.Context, env *testEnv) {
				// Set up the routing rules as they are after SwitchTraffic.
				env.updateTableRoutingRules(t, ctx, nil, []string{tableName},
					sourceKeyspaceName, targetKeyspaceName, targetKeyspaceName)
				got, err := env.ws.MoveTablesComplete(ctx,
					&vtctldatapb.MoveTablesCompleteRequest{
						TargetKeyspace: targetKeyspaceName,
						Workflow:       workflowName,
					})
				require.NoError(t, err)
				require.Equal(t, &vtctldatapb.MoveTablesCompleteResponse{
					Summary: fmt.Sprintf(
						"Successfully completed the %s workflow in the %s keyspace",
						workflowName, targetKeyspaceName),
				}, got)
			},
		},
		{
			name: "MoveTablesCancel drops the target tables",
			sourceQueries: []*queryResult{
				deleteStreams(sourceKeyspaceName, ReverseWorkflowName(workflowName)),
			},
			targetQueries: []*queryResult{
				slowDrop(targetKeyspaceName),
			},
			run: func(t *testing.T, ctx context.Context, env *testEnv) {
				// Set up the routing rules as MoveTables creates them.
				env.updateTableRoutingRules(t, ctx, nil, []string{tableName},
					sourceKeyspaceName, targetKeyspaceName, sourceKeyspaceName)
				// MoveTablesCancel is a WorkflowDelete of a MoveTables workflow.
				got, err := env.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
					Keyspace: targetKeyspaceName,
					Workflow: workflowName,
				})
				require.NoError(t, err)
				require.Equal(t, &vtctldatapb.WorkflowDeleteResponse{
					Summary: fmt.Sprintf(
						"Successfully cancelled the %s workflow in the %s keyspace",
						workflowName, targetKeyspaceName),
					Details: []*vtctldatapb.WorkflowDeleteResponse_TabletInfo{
						{
							Tablet: &topodatapb.TabletAlias{
								Cell: defaultCellName,
								Uid:  startingTargetTabletUID,
							},
							Deleted: true,
						},
						{
							Tablet: &topodatapb.TabletAlias{
								Cell: defaultCellName,
								Uid:  startingTargetTabletUID + tabletUIDStep,
							},
							Deleted: true,
						},
					},
				}, got)
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
			t.Cleanup(cancel)

			sourceKeyspace := &testKeyspace{
				KeyspaceName: sourceKeyspaceName,
				ShardNames:   []string{"0"},
			}
			targetKeyspace := &testKeyspace{
				KeyspaceName: targetKeyspaceName,
				ShardNames:   []string{"-80", "80-"},
			}
			env := newTestEnv(t, ctx, defaultCellName, sourceKeyspace, targetKeyspace)
			t.Cleanup(env.close)

			// Run the workflow server on a topo server whose locks expire,
			// over the same data as the test environment's.
			factory := &leaseFactory{Factory: env.topoFactory, ttl: leaseTTL}
			leaseTS, err := topo.NewWithFactory(factory, "" /* serverAddress */, "" /* root */)
			require.NoError(t, err)
			t.Cleanup(leaseTS.Close)
			env.ws = NewServer(vtenv.NewTestEnv(), leaseTS, env.tmc)

			env.tmc.schema = map[string]*tabletmanagerdatapb.SchemaDefinition{
				tableName: {
					TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{
						Name: tableName,
						Schema: fmt.Sprintf(
							"CREATE TABLE %s (id BIGINT, PRIMARY KEY (id))", tableName),
					}},
				},
			}
			env.tmc.frozen.Store(tc.frozen)
			for _, query := range tc.sourceQueries {
				env.tmc.expectVRQueryResultOnKeyspaceTablets(sourceKeyspaceName, query)
			}
			for _, query := range tc.targetQueries {
				env.tmc.expectVRQueryResultOnKeyspaceTablets(targetKeyspaceName, query)
			}

			tc.run(t, ctx, env)

			// Every expected query ran, so the slow drop outlasted the lease,
			// and the streams, which are deleted after the tables are
			// dropped, are gone.
			env.tmc.mu.Lock()
			for uid, queries := range env.tmc.vrQueries {
				require.Empty(t, queries, "unexecuted queries on tablet %d", uid)
			}
			env.tmc.mu.Unlock()
			// The routing rules, which are deleted after the tables are
			// dropped, are gone too.
			rr, err := env.ts.GetRoutingRules(ctx)
			require.NoError(t, err)
			require.Empty(t, rr.Rules)
		})
	}
}

// TestKeepKeyspaceLocksAliveStopCancelsCheck checks that stop cancels a lock
// check that the topo doesn't answer, rather than wait for it to time out, so
// that a topo outage can't hold up the caller's unlocks.
func TestKeepKeyspaceLocksAliveStopCancelsCheck(t *testing.T) {
	const keyspaceName = "ks"
	defaultInterval := keyspaceLockKeepAliveInterval
	keyspaceLockKeepAliveInterval = 10 * time.Millisecond
	t.Cleanup(func() { keyspaceLockKeepAliveInterval = defaultInterval })
	// A stop that waits for the check, rather than cancel it, waits longer
	// than the test does.
	defaultTimeout := topo.RemoteOperationTimeout
	topo.RemoteOperationTimeout = time.Hour
	t.Cleanup(func() { topo.RemoteOperationTimeout = defaultTimeout })
	// This bounds the hung check, and the cleanup's unlock, which waits for
	// it, if stop doesn't cancel the check.
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	t.Cleanup(cancel)

	_, memoryFactory := memorytopo.NewServerAndFactory(ctx, defaultCellName)
	factory := &leaseFactory{
		Factory: memoryFactory,
		ttl:     time.Hour,
		release: make(chan struct{}),
	}
	ts, err := topo.NewWithFactory(factory, "" /* serverAddress */, "" /* root */)
	require.NoError(t, err)
	t.Cleanup(ts.Close)
	require.NoError(t, ts.CreateKeyspace(ctx, keyspaceName, &topodatapb.Keyspace{}))
	lockCtx, unlock, err := ts.LockKeyspace(ctx, keyspaceName, "test")
	require.NoError(t, err)
	t.Cleanup(func() {
		var err error
		unlock(&err)
		require.NoError(t, err)
	})

	factory.hang.Store(true)
	stop := keepKeyspaceLocksAlive(lockCtx, keyspaceName)
	t.Cleanup(stop)
	// If the test fails before it releases a hung check, release it before
	// the stop and unlock above, which wait for it.
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(factory.release) }) }
	t.Cleanup(release)
	require.Eventually(t, func() bool {
		return factory.checksHung.Load() > 0
	}, 30*time.Second, time.Millisecond, "no lock check started")

	stopped := make(chan struct{})
	go func() {
		stop()
		close(stopped)
	}()
	isStopped := func() bool {
		select {
		case <-stopped:
			return true
		default:
			return false
		}
	}
	// stop waits for the check to end, so the caller's unlocks can't overlap
	// it.
	require.Never(t, isStopped, 200*time.Millisecond, time.Millisecond,
		"stop returned before the lock check ended")
	release()
	require.Eventually(t, isStopped, 30*time.Second, time.Millisecond,
		"stop waited for the hung lock check to time out")
}
