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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/vtenv"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
)

// leaseFactory creates memorytopo connections whose locks expire when they are
// not checked for longer than ttl, or than the TTL that LockWithTTL is given if
// that is shorter, as with the etcd topo, where a lock's lease is renewed only
// when the lock is checked. Checking or releasing an expired lock fails with
// topo.NoNode, as with etcd.
type leaseFactory struct {
	*memorytopo.Factory
	ttl time.Duration

	// onLock, if set, is called with the path of each lock that Lock is asked
	// for, before Lock waits for it. LockWithTTL doesn't call it. It must be
	// set before the run starts.
	onLock func(path string)

	// hang makes each lock check block until its ctx is done, as with an etcd
	// that doesn't answer, and then until release, which must be set with
	// hang, is closed, so that a test can tell when the check ends. checksHung
	// counts the checks that blocked.
	hang       atomic.Bool
	release    chan struct{}
	checksHung atomic.Int64

	// failNextCheck makes the next lock check fail without renewing the lease,
	// as when etcd doesn't answer it in time. That check resets it.
	failNextCheck atomic.Bool

	// lostPath, if set, is the path of a lock whose checks fail as if its lease
	// had expired.
	lostPath atomic.Pointer[string]

	// leasesLost counts the locks whose lease expired while they were held,
	// as a failed check or unlock shows.
	leasesLost atomic.Int64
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
	if c.factory.onLock != nil {
		c.factory.onLock(dirPath)
	}
	ld, err := c.Conn.Lock(ctx, dirPath, contents)
	if err != nil {
		return nil, err
	}
	return newLeaseLock(ld, c.factory, dirPath, c.factory.ttl), nil
}

func (c *leaseConn) LockWithTTL(
	ctx context.Context, dirPath, contents string, ttl time.Duration,
) (topo.LockDescriptor, error) {
	ld, err := c.Conn.LockWithTTL(ctx, dirPath, contents, ttl)
	if err != nil {
		return nil, err
	}
	return newLeaseLock(ld, c.factory, dirPath, min(ttl, c.factory.ttl)), nil
}

type leaseLock struct {
	topo.LockDescriptor
	factory *leaseFactory
	path    string
	ttl     time.Duration

	mu      sync.Mutex
	renewed time.Time
	lost    bool
}

func newLeaseLock(
	ld topo.LockDescriptor, factory *leaseFactory, path string, ttl time.Duration,
) *leaseLock {
	return &leaseLock{
		LockDescriptor: ld, factory: factory, path: path, ttl: ttl, renewed: time.Now(),
	}
}

func (l *leaseLock) Check(ctx context.Context) error {
	if l.factory.hang.Load() {
		l.factory.checksHung.Add(1)
		<-ctx.Done()
		<-l.factory.release
		return ctx.Err()
	}
	if l.factory.failNextCheck.CompareAndSwap(true, false) {
		return topo.NewError(topo.Timeout, "lease")
	}
	if lostPath := l.factory.lostPath.Load(); lostPath != nil && *lostPath == l.path {
		return topo.NewError(topo.NoNode, "lease")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.expired() {
		return topo.NewError(topo.NoNode, "lease")
	}
	l.renewed = time.Now()
	return nil
}

// Unlock fails if the lease expired, as etcd's revoke of an expired lease
// does, but still releases the lock.
func (l *leaseLock) Unlock(ctx context.Context) error {
	l.mu.Lock()
	expired := l.expired()
	l.mu.Unlock()
	if err := l.LockDescriptor.Unlock(ctx); err != nil {
		return err
	}
	if expired {
		return topo.NewError(topo.NoNode, "lease")
	}
	return nil
}

// expired reports whether the lease expired, and counts it the first time.
// l.mu must be held.
func (l *leaseLock) expired() bool {
	if l.lost {
		return true
	}
	if time.Since(l.renewed) <= l.ttl {
		return false
	}
	l.lost = true
	l.factory.leasesLost.Add(1)
	return true
}

// testLogs collects JSON log records.
type testLogs struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

// captureLogs logs JSON records to a testLogs for the rest of the test. It
// replaces the process-wide logger, so it can't be used in parallel tests.
func captureLogs(t *testing.T) *testLogs {
	t.Helper()
	logs := &testLogs{}
	saved := log.SwapLogger(slog.New(slog.NewJSONHandler(logs, nil)))
	t.Cleanup(func() { log.SwapLogger(saved) })
	return logs
}

func (l *testLogs) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

// String returns the records logged so far, one JSON object per line.
func (l *testLogs) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// failedReleases returns the keyspace and the error of each warning that
// unlockKeyspace logged, in order.
func (l *testLogs) failedReleases(t *testing.T) []string {
	t.Helper()
	var releases []string
	for line := range strings.Lines(l.String()) {
		var record struct{ Level, Msg, Keyspace, Error string }
		require.NoError(t, json.Unmarshal([]byte(line), &record))
		if record.Msg == "failed to release the keyspace lock" {
			require.Equal(t, slog.LevelWarn.String(), record.Level)
			releases = append(releases, record.Keyspace+": "+record.Error)
		}
	}
	return releases
}

// TestWorkflowCleanupKeepsKeyspaceLocks checks that MoveTablesComplete,
// MoveTablesCancel and the cancel of a Migrate workflow keep their keyspace
// locks while they drop tables. The test topo expires a lock that is not
// checked within its lease TTL, as the etcd topo does, and dropping the first
// table takes longer than that. Without the locks being kept alive,
// MoveTablesComplete and MoveTablesCancel fail after the tables are dropped,
// when they update the denied tables, and leave the workflow's streams and
// routing rules behind. The Migrate cancel checks no lock after its drops, so
// it would lose its lock silently, which the test topo counts.
//
// It also checks that MoveTablesComplete and MoveTablesCancel keep the source
// keyspace lock while they wait for the target keyspace lock, which another
// action holds for longer than the lease. If the keep-alive's checks stall, so
// that a lock expires, they change nothing when that happens during this wait.
// When it happens while they drop the tables, or while MoveTablesComplete
// refreshes the source tablets after that, they fail at the next denied tables
// update, whose keyspace the error names, and MoveTablesCancel doesn't report a
// missing keyspace. When it happens after the last topo update that checks the
// lock, they, and a Migrate's complete and cancel, finish and log a warning.
//
// It also checks that a multi-tenant MoveTablesCancel keeps its locks while it
// waits for the routing rules lock, which another action holds for longer than
// the lease, that MoveTablesComplete keeps its locks when one of the
// keep-alive's checks fails, and that the dry run of a complete, which takes no
// keyspace locks, does not try to keep any.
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
		// lockHold is how long another action keeps a lock once the run waits
		// for it. It outlasts the leases of the locks that the run holds by then.
		lockHold = 2 * leaseTTL
	)
	defaultInterval := keyspaceLockKeepAliveInterval
	keyspaceLockKeepAliveInterval = keepAliveInterval
	t.Cleanup(func() { keyspaceLockKeepAliveInterval = defaultInterval })

	// factory is the running test case's topo factory.
	var factory *leaseFactory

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
	// slowDropFailedCheck is a slowDrop that makes the first lock check after
	// it starts fail.
	slowDropFailedCheck := func(keyspace string) *queryResult {
		query := slowDrop(keyspace)
		wait := query.beforeReturnHook
		query.beforeReturnHook = func(
			ctx context.Context, tablet *topodatapb.Tablet, sql string,
		) {
			factory.failNextCheck.Store(true)
			wait(ctx, tablet, sql)
		}
		return query
	}
	// deleteStreams deletes the workflow's streams in keyspace.
	deleteStreams := func(keyspace, workflow string) *queryResult {
		return &queryResult{
			query: fmt.Sprintf(
				"delete from _vt.vreplication where db_name = 'vt_%s' and workflow = '%s'",
				keyspace, workflow),
			result: &querypb.QueryResult{},
		}
	}
	// slowDeleteStreams is a deleteStreams that outlasts the locks' lease. It
	// comes after the last topo update that checks the locks.
	slowDeleteStreams := func(keyspace, workflow string) *queryResult {
		query := deleteStreams(keyspace, workflow)
		query.beforeReturnHook = slowDrop(keyspace).beforeReturnHook
		return query
	}
	// drop is a DROP TABLE of the table in keyspace.
	drop := func(keyspace string) *queryResult {
		query := slowDrop(keyspace)
		query.beforeReturnHook = nil
		return query
	}
	// expectWorkflow makes the target tablets report the workflow with
	// workflowType and options.
	expectWorkflow := func(
		env *testEnv, workflowType binlogdatapb.VReplicationWorkflowType, options string,
	) {
		stream := &tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream{
			Id: 1,
			Bls: &binlogdatapb.BinlogSource{
				Keyspace: sourceKeyspaceName,
				Shard:    "0",
				Filter: &binlogdatapb.Filter{
					Rules: []*binlogdatapb.Rule{{Match: tableName}},
				},
			},
		}
		env.tmc.expectReadVReplicationWorkflowRequestOnTargetTablets(
			&readVReplicationWorkflowRequestResponse{
				req: &tabletmanagerdatapb.ReadVReplicationWorkflowRequest{
					Workflow: workflowName,
				},
				res: &tabletmanagerdatapb.ReadVReplicationWorkflowResponse{
					Workflow:     workflowName,
					WorkflowType: workflowType,
					Options:      options,
					Streams: []*tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream{
						stream,
					},
				},
			})
	}
	// lostLock is the failed release of a lock on keyspace that was lost while
	// it was held.
	lostLock := func(keyspace string) string {
		return keyspace + ": node doesn't exist: lease"
	}
	// completeResponse is the response of a complete that finished.
	completeResponse := func() *vtctldatapb.MoveTablesCompleteResponse {
		return &vtctldatapb.MoveTablesCompleteResponse{
			Summary: fmt.Sprintf("Successfully completed the %s workflow in the %s keyspace",
				workflowName, targetKeyspaceName),
		}
	}
	// cancelResponse is the response of a MoveTablesCancel that deleted the
	// workflow's streams on each target tablet.
	cancelResponse := func() *vtctldatapb.WorkflowDeleteResponse {
		return &vtctldatapb.WorkflowDeleteResponse{
			Summary: fmt.Sprintf("Successfully cancelled the %s workflow in the %s keyspace",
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
		}
	}

	// requireNoRoutingRules checks that the workflow's routing rules, which
	// are deleted after the tables are dropped, are gone.
	requireNoRoutingRules := func(t *testing.T, ctx context.Context, env *testEnv) {
		rr, err := env.ts.GetRoutingRules(ctx)
		require.NoError(t, err)
		require.Empty(t, rr.Rules)
	}

	testCases := []struct {
		name          string
		sourceQueries []*queryResult
		targetQueries []*queryResult
		// frozen is whether the workflow is frozen, as it is after
		// SwitchTraffic.
		frozen bool
		// targetLockHeld is whether another action holds the target keyspace
		// lock when the run starts, and for lockHold once the run waits for it.
		targetLockHeld bool
		// routingRulesLockHeld is whether another action holds the routing
		// rules lock when the run starts, and for lockHold once the run waits
		// for it.
		routingRulesLockHeld bool
		// keepAliveStalled is whether each keep-alive checks its locks only
		// once, when it starts, as when the topo doesn't answer the checks that
		// follow.
		keepAliveStalled bool
		// leasesLost is how many keyspace locks lose their lease while held.
		leasesLost int64
		// failedReleases are the failed releases of keyspace locks that are
		// logged as warnings, in order. An action that fails logs none.
		failedReleases []string
		run            func(t *testing.T, ctx context.Context, env *testEnv)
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
				require.Equal(t, completeResponse(), got)
				requireNoRoutingRules(t, ctx, env)
			},
		},
		{
			name: "MoveTablesComplete keeps the locks when one check fails",
			sourceQueries: []*queryResult{
				slowDropFailedCheck(sourceKeyspaceName),
				deleteStreams(sourceKeyspaceName, ReverseWorkflowName(workflowName)),
			},
			targetQueries: []*queryResult{
				deleteStreams(targetKeyspaceName, workflowName),
			},
			frozen: true,
			run: func(t *testing.T, ctx context.Context, env *testEnv) {
				env.updateTableRoutingRules(t, ctx, nil, []string{tableName},
					sourceKeyspaceName, targetKeyspaceName, targetKeyspaceName)
				got, err := env.ws.MoveTablesComplete(ctx,
					&vtctldatapb.MoveTablesCompleteRequest{
						TargetKeyspace: targetKeyspaceName,
						Workflow:       workflowName,
					})
				require.NoError(t, err)
				require.Equal(t, completeResponse(), got)
				require.False(t, factory.failNextCheck.Load(), "no lock check failed")
				requireNoRoutingRules(t, ctx, env)
			},
		},
		{
			// No query is expected, as a dry run drops nothing.
			name:   "MoveTablesComplete dry run keeps no locks",
			frozen: true,
			run: func(t *testing.T, ctx context.Context, env *testEnv) {
				env.updateTableRoutingRules(t, ctx, nil, []string{tableName},
					sourceKeyspaceName, targetKeyspaceName, targetKeyspaceName)
				got, err := env.ws.MoveTablesComplete(ctx,
					&vtctldatapb.MoveTablesCompleteRequest{
						TargetKeyspace: targetKeyspaceName,
						Workflow:       workflowName,
						DryRun:         true,
					})
				require.NoError(t, err)
				require.Contains(t, got.DryRunResults, "Lock keyspace "+sourceKeyspaceName)
				require.Contains(t, got.DryRunResults, "Lock keyspace "+targetKeyspaceName)
				rr, err := env.ts.GetRoutingRules(ctx)
				require.NoError(t, err)
				require.NotEmpty(t, rr.Rules)
			},
		},
		{
			// No query is expected, as a dry run drops nothing.
			name: "Migrate complete dry run keeps no locks",
			run: func(t *testing.T, ctx context.Context, env *testEnv) {
				expectWorkflow(env, binlogdatapb.VReplicationWorkflowType_Migrate, "")
				got, err := env.ws.MoveTablesComplete(ctx,
					&vtctldatapb.MoveTablesCompleteRequest{
						TargetKeyspace: targetKeyspaceName,
						Workflow:       workflowName,
						DryRun:         true,
					})
				require.NoError(t, err)
				require.Contains(t, got.DryRunResults, "Lock keyspace "+targetKeyspaceName)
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
				require.Equal(t, cancelResponse(), got)
				requireNoRoutingRules(t, ctx, env)
			},
		},
		{
			name: "MoveTablesComplete waits for the target lock",
			sourceQueries: []*queryResult{
				drop(sourceKeyspaceName),
				deleteStreams(sourceKeyspaceName, ReverseWorkflowName(workflowName)),
			},
			targetQueries: []*queryResult{
				deleteStreams(targetKeyspaceName, workflowName),
			},
			frozen:         true,
			targetLockHeld: true,
			run: func(t *testing.T, ctx context.Context, env *testEnv) {
				env.updateTableRoutingRules(t, ctx, nil, []string{tableName},
					sourceKeyspaceName, targetKeyspaceName, targetKeyspaceName)
				got, err := env.ws.MoveTablesComplete(ctx,
					&vtctldatapb.MoveTablesCompleteRequest{
						TargetKeyspace: targetKeyspaceName,
						Workflow:       workflowName,
					})
				require.NoError(t, err)
				require.Equal(t, completeResponse(), got)
				requireNoRoutingRules(t, ctx, env)
			},
		},
		{
			name: "MoveTablesCancel waits for the target lock",
			sourceQueries: []*queryResult{
				deleteStreams(sourceKeyspaceName, ReverseWorkflowName(workflowName)),
			},
			targetQueries: []*queryResult{
				drop(targetKeyspaceName),
			},
			targetLockHeld: true,
			run: func(t *testing.T, ctx context.Context, env *testEnv) {
				env.updateTableRoutingRules(t, ctx, nil, []string{tableName},
					sourceKeyspaceName, targetKeyspaceName, sourceKeyspaceName)
				got, err := env.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
					Keyspace: targetKeyspaceName,
					Workflow: workflowName,
				})
				require.NoError(t, err)
				require.Equal(t, cancelResponse(), got)
				requireNoRoutingRules(t, ctx, env)
			},
		},
		{
			name:             "MoveTablesComplete stops when the source lock expires",
			frozen:           true,
			targetLockHeld:   true,
			keepAliveStalled: true,
			leasesLost:       1,
			run: func(t *testing.T, ctx context.Context, env *testEnv) {
				env.updateTableRoutingRules(t, ctx, nil, []string{tableName},
					sourceKeyspaceName, targetKeyspaceName, targetKeyspaceName)
				_, err := env.ws.MoveTablesComplete(ctx,
					&vtctldatapb.MoveTablesCompleteRequest{
						TargetKeyspace: targetKeyspaceName,
						Workflow:       workflowName,
					})
				// No query is expected, so a DROP would fail differently.
				require.ErrorContains(t, err, fmt.Sprintf(
					"failed to check the %s keyspace lock", sourceKeyspaceName))
				require.NotContains(t, err.Error(), "failed to release")
				rr, err := env.ts.GetRoutingRules(ctx)
				require.NoError(t, err)
				require.NotEmpty(t, rr.Rules)
			},
		},
		{
			name:             "MoveTablesCancel stops when the source lock expires",
			targetLockHeld:   true,
			keepAliveStalled: true,
			leasesLost:       1,
			run: func(t *testing.T, ctx context.Context, env *testEnv) {
				env.updateTableRoutingRules(t, ctx, nil, []string{tableName},
					sourceKeyspaceName, targetKeyspaceName, sourceKeyspaceName)
				// Stopping the workflow, which comes before the DROPs, would
				// consume this request, or fail on it.
				targetUIDs := []uint32{
					startingTargetTabletUID,
					startingTargetTabletUID + tabletUIDStep,
				}
				for _, uid := range targetUIDs {
					env.tmc.AddUpdateVReplicationWorkflowRequestResponse(uid,
						&updateVReplicationWorkflowRequestResponse{
							req: &tabletmanagerdatapb.UpdateVReplicationWorkflowRequest{},
						})
				}
				_, err := env.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
					Keyspace: targetKeyspaceName,
					Workflow: workflowName,
				})
				// No query is expected, so a DROP would fail differently.
				require.ErrorContains(t, err, fmt.Sprintf(
					"failed to check the %s keyspace lock", sourceKeyspaceName))
				require.NotContains(t, err.Error(), "failed to release")
				env.tmc.mu.Lock()
				unconsumed := make(map[uint32]int, len(targetUIDs))
				for _, uid := range targetUIDs {
					unconsumed[uid] = len(env.tmc.updateVReplicationWorklowRequests[uid])
				}
				env.tmc.mu.Unlock()
				require.Equal(t, map[uint32]int{targetUIDs[0]: 1, targetUIDs[1]: 1}, unconsumed,
					"the workflow was stopped")
				rr, err := env.ts.GetRoutingRules(ctx)
				require.NoError(t, err)
				require.NotEmpty(t, rr.Rules)
			},
		},
		{
			name: "MoveTablesComplete stops when the locks expire during the drops",
			sourceQueries: []*queryResult{
				slowDrop(sourceKeyspaceName),
			},
			frozen:           true,
			keepAliveStalled: true,
			leasesLost:       2,
			run: func(t *testing.T, ctx context.Context, env *testEnv) {
				env.updateTableRoutingRules(t, ctx, nil, []string{tableName},
					sourceKeyspaceName, targetKeyspaceName, targetKeyspaceName)
				_, err := env.ws.MoveTablesComplete(ctx,
					&vtctldatapb.MoveTablesCompleteRequest{
						TargetKeyspace: targetKeyspaceName,
						Workflow:       workflowName,
					})
				require.EqualError(t, err, fmt.Sprintf(
					"failed to update the denied tables in the %s keyspace: "+
						"node doesn't exist: lease", sourceKeyspaceName))
			},
		},
		{
			// The source denied tables update checks the source keyspace lock
			// before the lease expires, and then refreshes the source tablet.
			name: "MoveTablesComplete stops when the locks expire during the source refresh",
			sourceQueries: []*queryResult{
				drop(sourceKeyspaceName),
			},
			frozen:           true,
			keepAliveStalled: true,
			leasesLost:       2,
			run: func(t *testing.T, ctx context.Context, env *testEnv) {
				env.updateTableRoutingRules(t, ctx, nil, []string{tableName},
					sourceKeyspaceName, targetKeyspaceName, targetKeyspaceName)
				env.tmc.refreshStateDelay = dropDelay
				_, err := env.ws.MoveTablesComplete(ctx,
					&vtctldatapb.MoveTablesCompleteRequest{
						TargetKeyspace: targetKeyspaceName,
						Workflow:       workflowName,
					})
				// Each of the two target shards fails.
				require.EqualError(t, err, fmt.Sprintf(
					"failed to update the denied tables in the %s keyspace: "+
						"node doesn't exist: lease\nnode doesn't exist: lease", targetKeyspaceName))
			},
		},
		{
			name: "MoveTablesCancel stops when the locks expire during the drops",
			targetQueries: []*queryResult{
				slowDrop(targetKeyspaceName),
			},
			keepAliveStalled: true,
			leasesLost:       2,
			run: func(t *testing.T, ctx context.Context, env *testEnv) {
				env.updateTableRoutingRules(t, ctx, nil, []string{tableName},
					sourceKeyspaceName, targetKeyspaceName, sourceKeyspaceName)
				_, err := env.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
					Keyspace: targetKeyspaceName,
					Workflow: workflowName,
				})
				// The error doesn't say that a keyspace doesn't exist.
				require.EqualError(t, err, fmt.Sprintf(
					"failed to update the denied tables in the %s keyspace: "+
						"node doesn't exist: lease", sourceKeyspaceName))
			},
		},
		{
			name: "MoveTablesCancel that ignores the source stops when the lock expires",
			targetQueries: []*queryResult{
				slowDrop(targetKeyspaceName),
			},
			keepAliveStalled: true,
			leasesLost:       1,
			run: func(t *testing.T, ctx context.Context, env *testEnv) {
				env.updateTableRoutingRules(t, ctx, nil, []string{tableName},
					sourceKeyspaceName, targetKeyspaceName, sourceKeyspaceName)
				_, err := env.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
					Keyspace:             targetKeyspaceName,
					Workflow:             workflowName,
					IgnoreSourceKeyspace: true,
				})
				// Each of the two target shards fails.
				require.EqualError(t, err, fmt.Sprintf(
					"failed to update the denied tables in the %s keyspace: "+
						"node doesn't exist: lease\nnode doesn't exist: lease", targetKeyspaceName))
			},
		},
		{
			name: "multi-tenant MoveTablesCancel waits for the routing rules lock",
			sourceQueries: []*queryResult{
				deleteStreams(sourceKeyspaceName, ReverseWorkflowName(workflowName)),
			},
			routingRulesLockHeld: true,
			run: func(t *testing.T, ctx context.Context, env *testEnv) {
				expectWorkflow(env, binlogdatapb.VReplicationWorkflowType_MoveTables,
					`{"tenant_id": "1"}`)
				got, err := env.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
					Keyspace: targetKeyspaceName,
					Workflow: workflowName,
					KeepData: true,
				})
				require.NoError(t, err)
				require.Equal(t, cancelResponse(), got)
				// The run got the routing rules lock and deleted the rule.
				rules, err := env.ts.GetKeyspaceRoutingRules(ctx)
				require.NoError(t, err)
				require.Empty(t, rules.Rules)
			},
		},
		{
			name: "Migrate cancel drops the target tables",
			targetQueries: []*queryResult{
				deleteStreams(targetKeyspaceName, workflowName),
				slowDrop(targetKeyspaceName),
			},
			run: func(t *testing.T, ctx context.Context, env *testEnv) {
				expectWorkflow(env, binlogdatapb.VReplicationWorkflowType_Migrate, "")
				got, err := env.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
					Keyspace: targetKeyspaceName,
					Workflow: workflowName,
				})
				require.NoError(t, err)
				// The cancel of a Migrate workflow has no response.
				require.Nil(t, got)
			},
		},
		{
			name: "Migrate cancel reports a lost lock",
			targetQueries: []*queryResult{
				deleteStreams(targetKeyspaceName, workflowName),
				slowDrop(targetKeyspaceName),
			},
			keepAliveStalled: true,
			leasesLost:       1,
			// No topo update after the drop checks the lock, so only the failed
			// unlock shows that the lock was lost.
			failedReleases: []string{lostLock(targetKeyspaceName)},
			run: func(t *testing.T, ctx context.Context, env *testEnv) {
				expectWorkflow(env, binlogdatapb.VReplicationWorkflowType_Migrate, "")
				got, err := env.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
					Keyspace: targetKeyspaceName,
					Workflow: workflowName,
				})
				require.NoError(t, err)
				require.Nil(t, got)
			},
		},
		{
			name: "Migrate complete reports a lost lock",
			targetQueries: []*queryResult{
				slowDeleteStreams(targetKeyspaceName, workflowName),
			},
			keepAliveStalled: true,
			leasesLost:       1,
			failedReleases:   []string{lostLock(targetKeyspaceName)},
			run: func(t *testing.T, ctx context.Context, env *testEnv) {
				expectWorkflow(env, binlogdatapb.VReplicationWorkflowType_Migrate, "")
				got, err := env.ws.MoveTablesComplete(ctx,
					&vtctldatapb.MoveTablesCompleteRequest{
						TargetKeyspace: targetKeyspaceName,
						Workflow:       workflowName,
					})
				require.NoError(t, err)
				require.Equal(t, completeResponse(), got)
			},
		},
		{
			// No query is expected on the source tablets.
			name: "MoveTablesComplete that ignores the source reports a lost lock",
			targetQueries: []*queryResult{
				slowDeleteStreams(targetKeyspaceName, workflowName),
			},
			frozen:           true,
			keepAliveStalled: true,
			leasesLost:       1,
			failedReleases:   []string{lostLock(targetKeyspaceName)},
			run: func(t *testing.T, ctx context.Context, env *testEnv) {
				env.updateTableRoutingRules(t, ctx, nil, []string{tableName},
					sourceKeyspaceName, targetKeyspaceName, targetKeyspaceName)
				got, err := env.ws.MoveTablesComplete(ctx,
					&vtctldatapb.MoveTablesCompleteRequest{
						TargetKeyspace:       targetKeyspaceName,
						Workflow:             workflowName,
						IgnoreSourceKeyspace: true,
					})
				require.NoError(t, err)
				require.Equal(t, completeResponse(), got)
			},
		},
		{
			name: "MoveTablesComplete reports a lost lock",
			sourceQueries: []*queryResult{
				drop(sourceKeyspaceName),
				slowDeleteStreams(sourceKeyspaceName, ReverseWorkflowName(workflowName)),
			},
			targetQueries: []*queryResult{
				deleteStreams(targetKeyspaceName, workflowName),
			},
			frozen:           true,
			keepAliveStalled: true,
			leasesLost:       2,
			failedReleases: []string{
				lostLock(targetKeyspaceName), lostLock(sourceKeyspaceName),
			},
			run: func(t *testing.T, ctx context.Context, env *testEnv) {
				env.updateTableRoutingRules(t, ctx, nil, []string{tableName},
					sourceKeyspaceName, targetKeyspaceName, targetKeyspaceName)
				got, err := env.ws.MoveTablesComplete(ctx,
					&vtctldatapb.MoveTablesCompleteRequest{
						TargetKeyspace: targetKeyspaceName,
						Workflow:       workflowName,
					})
				require.NoError(t, err)
				require.Equal(t, completeResponse(), got)
				requireNoRoutingRules(t, ctx, env)
			},
		},
		{
			name: "MoveTablesCancel reports a lost lock",
			sourceQueries: []*queryResult{
				slowDeleteStreams(sourceKeyspaceName, ReverseWorkflowName(workflowName)),
			},
			targetQueries: []*queryResult{
				drop(targetKeyspaceName),
			},
			keepAliveStalled: true,
			leasesLost:       2,
			failedReleases: []string{
				lostLock(targetKeyspaceName), lostLock(sourceKeyspaceName),
			},
			run: func(t *testing.T, ctx context.Context, env *testEnv) {
				env.updateTableRoutingRules(t, ctx, nil, []string{tableName},
					sourceKeyspaceName, targetKeyspaceName, sourceKeyspaceName)
				got, err := env.ws.WorkflowDelete(ctx, &vtctldatapb.WorkflowDeleteRequest{
					Keyspace: targetKeyspaceName,
					Workflow: workflowName,
				})
				require.NoError(t, err)
				// The workflow is still deleted from the target tablets.
				require.Equal(t, cancelResponse(), got)
				requireNoRoutingRules(t, ctx, env)
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
			t.Cleanup(cancel)
			if tc.keepAliveStalled {
				interval := keyspaceLockKeepAliveInterval
				keyspaceLockKeepAliveInterval = time.Hour
				t.Cleanup(func() { keyspaceLockKeepAliveInterval = interval })
			}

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
			factory = &leaseFactory{Factory: env.topoFactory, ttl: leaseTTL}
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

			// releaseAfterWait releases another action's lock on path, with unlock,
			// lockHold after the run asks for that lock, so a slow start of the
			// run doesn't shorten its wait. The test environment's topo server
			// keeps the lock for as long as it is held.
			releaseAfterWait := func(path string, unlock func(*error)) {
				var unlockErr error
				release := sync.OnceFunc(func() { unlock(&unlockErr) })
				factory.onLock = func(lockPath string) {
					if lockPath == path {
						time.AfterFunc(lockHold, release)
					}
				}
				t.Cleanup(func() {
					release()
					require.NoError(t, unlockErr)
				})
			}
			if tc.targetLockHeld {
				_, unlock, err := env.ts.LockKeyspace(ctx, targetKeyspaceName, "other action")
				require.NoError(t, err)
				releaseAfterWait("keyspaces/"+targetKeyspaceName, unlock)
			}
			if tc.routingRulesLockHeld {
				err := env.ts.CreateKeyspaceRoutingRules(ctx, &vschemapb.KeyspaceRoutingRules{
					Rules: []*vschemapb.KeyspaceRoutingRule{{
						FromKeyspace: sourceKeyspaceName,
						ToKeyspace:   sourceKeyspaceName,
					}},
				})
				require.NoError(t, err)
				_, unlock, err := env.ts.LockRoutingRules(ctx, "other action")
				require.NoError(t, err)
				releaseAfterWait(topo.RoutingRulesPath, unlock)
			}

			logs := captureLogs(t)
			tc.run(t, ctx, env)
			require.Equal(t, tc.failedReleases, logs.failedReleases(t),
				"failed releases of keyspace locks")

			// Every expected query ran, including the slow drop and the
			// stream deletes.
			env.tmc.mu.Lock()
			unexecuted := make(map[int]int, len(env.tmc.vrQueries))
			for uid, queries := range env.tmc.vrQueries {
				if len(queries) > 0 {
					unexecuted[uid] = len(queries)
				}
			}
			env.tmc.mu.Unlock()
			require.Empty(t, unexecuted, "unexecuted queries by tablet")
			require.Equal(t, tc.leasesLost, factory.leasesLost.Load(),
				"keyspace locks that lost their lease while they were held")
		})
	}
}

// setUpKeepAliveChecks shortens the interval between the keep-alive's checks and
// sets the time that each may take to checkTimeout. It returns a topo factory
// whose locks don't expire during the test, and a context that holds the lock on
// keyspace and bounds a check that nothing else ends.
func setUpKeepAliveChecks(
	t *testing.T, keyspace string, checkTimeout time.Duration,
) (context.Context, *leaseFactory) {
	t.Helper()
	defaultInterval := keyspaceLockKeepAliveInterval
	keyspaceLockKeepAliveInterval = 10 * time.Millisecond
	t.Cleanup(func() { keyspaceLockKeepAliveInterval = defaultInterval })
	defaultTimeout := topo.RemoteOperationTimeout
	topo.RemoteOperationTimeout = checkTimeout
	t.Cleanup(func() { topo.RemoteOperationTimeout = defaultTimeout })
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
	require.NoError(t, ts.CreateKeyspace(ctx, keyspace, &topodatapb.Keyspace{}))
	lockCtx, unlock, err := ts.LockKeyspace(ctx, keyspace, "test")
	require.NoError(t, err)
	t.Cleanup(func() {
		var err error
		unlock(&err)
		require.NoError(t, err)
	})
	return lockCtx, factory
}

// TestKeepKeyspaceLocksAliveChecksAfterHungCheck checks that the keep-alive
// gives up on a lock check that the topo doesn't answer and starts the next one,
// so that it can still renew the lease once the topo answers again.
func TestKeepKeyspaceLocksAliveChecksAfterHungCheck(t *testing.T) {
	const keyspaceName = "ks"
	ctx, factory := setUpKeepAliveChecks(t, keyspaceName, 50*time.Millisecond)
	// A hung check ends as soon as its ctx is done.
	close(factory.release)

	stop, err := keepKeyspaceLocksAlive(ctx, keyspaceName)
	require.NoError(t, err)
	t.Cleanup(stop)
	factory.hang.Store(true)
	require.Eventually(t, func() bool {
		return factory.checksHung.Load() >= 2
	}, 30*time.Second, time.Millisecond, "no lock check started after the hung one")
}

// TestKeepKeyspaceLocksAliveStopCancelsCheck checks that stop cancels a lock
// check that the topo doesn't answer, rather than wait for it to time out, so
// that a topo outage can't hold up the caller's unlocks.
func TestKeepKeyspaceLocksAliveStopCancelsCheck(t *testing.T) {
	const keyspaceName = "ks"
	// A stop that waits for the check, rather than cancel it, waits longer
	// than the test does. The hung check, and the cleanup's stop, which waits
	// for it, then end when lockCtx is done.
	lockCtx, factory := setUpKeepAliveChecks(t, keyspaceName, time.Hour)

	stop, err := keepKeyspaceLocksAlive(lockCtx, keyspaceName)
	require.NoError(t, err)
	t.Cleanup(stop)
	// Only the checks that follow the first one hang.
	factory.hang.Store(true)
	// If the test fails before it releases a hung check, release it before
	// the stop above, which waits for it.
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
