/*
Copyright 2025 The Vitess Authors.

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
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/mysqlctl"
	"vitess.io/vitess/go/vt/mysqlctl/backupstorage"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/proto/vttime"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/vtctl/reparentutil/policy"
	"vitess.io/vitess/go/vt/vtctl/reparentutil/reparenttestutil"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tabletservermock"
)

func TestShutdownTimeout(t *testing.T) {
	cases := []struct {
		name     string
		timeout  *vttime.Duration
		expected time.Duration
	}{
		{
			name:     "no timeout",
			timeout:  nil,
			expected: mysqlShutdownTimeout,
		},
		{
			name:     "timeout is set",
			timeout:  &vttime.Duration{Seconds: 1},
			expected: 1 * time.Second,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			l := logutil.NewMemoryLogger()
			timeout := shutdownTimeout(l, tc.timeout)
			assert.Equal(t, tc.expected, timeout)
		})
	}
}

// TestBackupRestoresTypeWhenChangeToBackupFails checks that a backup that fails
// after publishing the BACKUP type restores the tablet's original type and
// serving state.
func TestBackupRestoresTypeWhenChangeToBackupFails(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)
	ts := memorytopo.NewServer(ctx, "cell1")
	tm := newTestTM(t, ts, 1, "ks", "0", nil)
	t.Cleanup(tm.Stop)
	tm.Cnf = &mysqlctl.Mycnf{}
	fake := tm.MysqlDaemon.(*mysqlctl.FakeMysqlDaemon)
	fake.DB().SetNeverFail(true)

	const engineName = "fake-drain"
	mysqlctl.BackupRestoreEngineMap[engineName] = &mysqlctl.FakeBackupEngine{ShouldDrainForBackupReturn: true}
	t.Cleanup(func() { delete(mysqlctl.BackupRestoreEngineMap, engineName) })

	qsc := tm.QueryServiceControl.(*tabletservermock.Controller)
	require.True(t, qsc.IsServing())
	injectedErr := errors.New("injected replication status failure")
	fake.ReplicationStatusError = injectedErr

	err := tm.Backup(ctx, logutil.NewMemoryLogger(), &tabletmanagerdatapb.BackupRequest{BackupEngine: new(engineName)})
	require.ErrorContains(t, err, injectedErr.Error())
	assert.Equal(t, topodatapb.TabletType_REPLICA, tm.Tablet().Type)
	ti, err := ts.GetTablet(ctx, tm.Tablet().Alias)
	require.NoError(t, err)
	assert.Equal(t, topodatapb.TabletType_REPLICA, ti.Type)
	assert.True(t, qsc.IsServing())
}

// TestBackupRestoresPrimarySemiSync checks that a primary whose change to BACKUP
// fails turns source-side semi-sync back on before it serves again.
func TestBackupRestoresPrimarySemiSync(t *testing.T) {
	ctx, tm, fake, qsc, _ := newBackupTest(t, topodatapb.TabletType_PRIMARY)
	injectedErr := errors.New("injected replication status failure")
	fake.ReplicationStatusError = injectedErr
	servingWhenEnabled := true
	fake.SetSemiSyncEnabledFunc = func(primary, replica bool) error {
		if primary {
			servingWhenEnabled = qsc.IsServing()
		}
		return nil
	}

	err := tm.Backup(ctx, logutil.NewMemoryLogger(), &tabletmanagerdatapb.BackupRequest{AllowPrimary: true, BackupEngine: new(primaryDrainEngine)})
	require.ErrorContains(t, err, injectedErr.Error())
	assert.False(t, servingWhenEnabled, "semi-sync was enabled after serving resumed")
	assert.Equal(t, topodatapb.TabletType_PRIMARY, tm.Tablet().Type)
	ti, err := tm.TopoServer.GetTablet(ctx, tm.Tablet().Alias)
	require.NoError(t, err)
	assert.Equal(t, topodatapb.TabletType_PRIMARY, ti.Type)
	assert.True(t, qsc.IsServing())
	assert.True(t, fake.SemiSyncPrimaryEnabled)
}

// TestBackupKeepsPrimaryDrainedWhenSemiSyncRestoreFails checks that a primary
// that cannot turn semi-sync back on stays in BACKUP without serving, and that
// Backup reports the failure without hiding an earlier error.
func TestBackupKeepsPrimaryDrainedWhenSemiSyncRestoreFails(t *testing.T) {
	restoreErr := errors.New("injected semi-sync enable failure")
	statusErr := errors.New("injected replication status failure")
	tests := []struct {
		name      string
		statusErr error
		wantErr   string
		backedUp  bool
	}{
		{name: "after a successful backup", wantErr: restoreErr.Error(), backedUp: true},
		{name: "after the change to BACKUP failed", statusErr: statusErr, wantErr: statusErr.Error()},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, tm, fake, qsc, _ := newBackupTest(t, topodatapb.TabletType_PRIMARY)
			handle := useFakeBackupStorage(t)
			fake.ReplicationStatusError = tt.statusErr
			fake.SetSemiSyncEnabledFunc = func(primary, replica bool) error {
				if primary {
					return restoreErr
				}
				return nil
			}

			err := tm.Backup(ctx, logutil.NewMemoryLogger(), &tabletmanagerdatapb.BackupRequest{AllowPrimary: true, BackupEngine: new(primaryDrainEngine)})
			require.ErrorContains(t, err, tt.wantErr)
			if tt.backedUp {
				require.ErrorContains(t, err, "backup completed, but")
				assert.Len(t, handle.EndBackupCalls, 1)
				assert.Empty(t, handle.AbortBackupCalls)
			} else {
				assert.NotContains(t, err.Error(), "backup completed")
				require.NotErrorIs(t, err, restoreErr)
			}
			assert.Equal(t, topodatapb.TabletType_BACKUP, tm.Tablet().Type)
			ti, err := tm.TopoServer.GetTablet(ctx, tm.Tablet().Alias)
			require.NoError(t, err)
			assert.Equal(t, topodatapb.TabletType_BACKUP, ti.Type)
			assert.False(t, qsc.IsServing())
			assert.False(t, fake.SemiSyncPrimaryEnabled)
			assert.False(t, tm.SemiSyncMonitor.IsOpen())
		})
	}
}

// useFakeBackupStorage makes backups write to a fake storage and returns the
// handle of the backup.
func useFakeBackupStorage(t *testing.T) *mysqlctl.FakeBackupHandle {
	const storageName = "fake-primary-backup"
	handle := &mysqlctl.FakeBackupHandle{NameV: "backup"}
	storage := &mysqlctl.FakeBackupStorage{StartBackupReturn: mysqlctl.FakeBackupStorageStartBackupReturn{BackupHandle: handle}}
	storage.WithParamsReturn = storage
	previous := backupstorage.BackupStorageImplementation
	backupstorage.BackupStorageMap[storageName] = storage
	backupstorage.BackupStorageImplementation = storageName
	t.Cleanup(func() {
		backupstorage.BackupStorageImplementation = previous
		delete(backupstorage.BackupStorageMap, storageName)
	})
	return handle
}

const primaryDrainEngine = "fake-primary-drain"

// newBackupTest returns a serving tablet of the given type, PRIMARY or REPLICA,
// with the semi-sync settings of that type, in a keyspace whose durability
// policy requires semi-sync, and a draining backup engine.
func newBackupTest(t *testing.T, tabletType topodatapb.TabletType) (context.Context, *TabletManager, *mysqlctl.FakeMysqlDaemon, *tabletservermock.Controller, *memorytopo.Factory) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)
	ts, factory := memorytopo.NewServerAndFactory(ctx, "cell1")
	t.Cleanup(ts.Close)
	tm := newTestTM(t, ts, 1, "ks", "0", nil)
	t.Cleanup(tm.Stop)
	tm.Cnf = &mysqlctl.Mycnf{}
	fake := tm.MysqlDaemon.(*mysqlctl.FakeMysqlDaemon)
	fake.DB().SetNeverFail(true)
	reparenttestutil.SetKeyspaceDurability(ctx, t, ts, "ks", policy.DurabilitySemiSync)

	if tabletType == topodatapb.TabletType_PRIMARY {
		require.NoError(t, tm.tmState.ChangeTabletType(ctx, topodatapb.TabletType_PRIMARY, DBActionNone))
		ti, err := ts.GetTablet(ctx, tm.Tablet().Alias)
		require.NoError(t, err)
		require.NoError(t, checkShardRecord(ctx, t, ts, ti.Alias, ti.PrimaryTermStartTime))
	}
	require.Equal(t, tabletType, tm.Tablet().Type)
	require.NoError(t, fake.SetSemiSyncEnabled(ctx, tabletType == topodatapb.TabletType_PRIMARY, true))
	if tabletType == topodatapb.TabletType_PRIMARY {
		tm.SemiSyncMonitor.Open()
	}
	t.Cleanup(tm.SemiSyncMonitor.Close)
	qsc := tm.QueryServiceControl.(*tabletservermock.Controller)
	require.True(t, qsc.IsServing())

	mysqlctl.BackupRestoreEngineMap[primaryDrainEngine] = &mysqlctl.FakeBackupEngine{
		ShouldDrainForBackupReturn: true,
		ExecuteBackupReturn:        mysqlctl.FakeBackupEngineExecuteBackupReturn{Res: mysqlctl.BackupUsable},
	}
	t.Cleanup(func() { delete(mysqlctl.BackupRestoreEngineMap, primaryDrainEngine) })
	return ctx, tm, fake, qsc, factory
}

// TestBackupRefusesPrimaryWithInvalidDurabilityConfiguration checks that a
// primary backup that cannot resolve or apply its durability policy is refused
// before the tablet changes type.
func TestBackupRefusesPrimaryWithInvalidDurabilityConfiguration(t *testing.T) {
	topoErr := errors.New("injected keyspace read failure")
	for _, tc := range []struct {
		name    string
		fail    func(t *testing.T, ctx context.Context, tm *TabletManager, factory *memorytopo.Factory)
		wantErr string
	}{
		{
			name: "keyspace read fails",
			fail: func(t *testing.T, ctx context.Context, tm *TabletManager, factory *memorytopo.Factory) {
				factory.AddOperationError(memorytopo.Get, "keyspaces/ks/Keyspace$", topoErr)
			},
			wantErr: topoErr.Error(),
		},
		{
			name: "unknown policy",
			fail: func(t *testing.T, ctx context.Context, tm *TabletManager, factory *memorytopo.Factory) {
				reparenttestutil.SetKeyspaceDurability(ctx, t, tm.TopoServer, "ks", "unknown-policy")
			},
			wantErr: "unknown-policy",
		},
		{
			name: "semi-sync plugin check fails",
			fail: func(t *testing.T, ctx context.Context, tm *TabletManager, factory *memorytopo.Factory) {
				tm.MysqlDaemon = &backupPluginCheckDaemon{FakeMysqlDaemon: tm.MysqlDaemon.(*mysqlctl.FakeMysqlDaemon), err: errors.New("injected plugin check failure")}
			},
			wantErr: "injected plugin check failure",
		},
		{
			name: "required semi-sync plugin is absent",
			fail: func(t *testing.T, ctx context.Context, tm *TabletManager, factory *memorytopo.Factory) {
				fake := tm.MysqlDaemon.(*mysqlctl.FakeMysqlDaemon)
				require.NoError(t, fake.SetSemiSyncEnabled(ctx, false, false))
				tm.MysqlDaemon = &backupPluginCheckDaemon{FakeMysqlDaemon: fake, plugin: mysql.SemiSyncTypeOff}
			},
			wantErr: "VT09013",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, tm, fake, qsc, factory := newBackupTest(t, topodatapb.TabletType_PRIMARY)
			tc.fail(t, ctx, tm, factory)
			wasSemiSync := fake.SemiSyncPrimaryEnabled
			engine := mysqlctl.BackupRestoreEngineMap[primaryDrainEngine].(*mysqlctl.FakeBackupEngine)

			err := tm.Backup(ctx, logutil.NewMemoryLogger(), &tabletmanagerdatapb.BackupRequest{AllowPrimary: true, BackupEngine: new(primaryDrainEngine)})
			require.ErrorContains(t, err, tc.wantErr)
			assert.Empty(t, engine.ExecuteBackupCalls)
			assert.Equal(t, topodatapb.TabletType_PRIMARY, tm.Tablet().Type)
			ti, err := tm.TopoServer.GetTablet(ctx, tm.Tablet().Alias)
			require.NoError(t, err)
			assert.Equal(t, topodatapb.TabletType_PRIMARY, ti.Type)
			assert.True(t, qsc.IsServing())
			assert.Equal(t, wasSemiSync, fake.SemiSyncPrimaryEnabled)
		})
	}
}

// duringBackupEngine runs a function while the backup runs.
type duringBackupEngine struct {
	*mysqlctl.FakeBackupEngine
	during func()
}

func (e *duringBackupEngine) ExecuteBackup(ctx context.Context, params mysqlctl.BackupParams, bh backupstorage.BackupHandle) (mysqlctl.BackupResult, error) {
	e.during()
	return e.FakeBackupEngine.ExecuteBackup(ctx, params, bh)
}

// TestBackupRestoresPrimarySemiSyncFromPolicyAtStart checks that a primary's
// semi-sync is restored as the durability policy required when the backup
// started. VTOrc reconciles a policy that changed during the backup.
func TestBackupRestoresPrimarySemiSyncFromPolicyAtStart(t *testing.T) {
	for _, tc := range []struct {
		name         string
		atStart      string
		duringBackup string
		wantSemiSync bool
	}{
		{name: "semi_sync, then none", atStart: policy.DurabilitySemiSync, duringBackup: policy.DurabilityNone, wantSemiSync: true},
		{name: "none, then semi_sync", atStart: policy.DurabilityNone, duringBackup: policy.DurabilitySemiSync},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, tm, fake, qsc, _ := newBackupTest(t, topodatapb.TabletType_PRIMARY)
			reparenttestutil.SetKeyspaceDurability(ctx, t, tm.TopoServer, "ks", tc.atStart)
			require.NoError(t, fake.SetSemiSyncEnabled(ctx, tc.wantSemiSync, tc.wantSemiSync))
			useFakeBackupStorage(t)
			mysqlctl.BackupRestoreEngineMap[primaryDrainEngine] = &duringBackupEngine{
				FakeBackupEngine: mysqlctl.BackupRestoreEngineMap[primaryDrainEngine].(*mysqlctl.FakeBackupEngine),
				during: func() {
					reparenttestutil.SetKeyspaceDurability(ctx, t, tm.TopoServer, "ks", tc.duringBackup)
				},
			}

			err := tm.Backup(ctx, logutil.NewMemoryLogger(), &tabletmanagerdatapb.BackupRequest{AllowPrimary: true, BackupEngine: new(primaryDrainEngine)})
			require.NoError(t, err)
			assert.Equal(t, topodatapb.TabletType_PRIMARY, tm.Tablet().Type)
			assert.True(t, qsc.IsServing())
			assert.Equal(t, tc.wantSemiSync, fake.SemiSyncPrimaryEnabled)
			assert.Equal(t, tc.wantSemiSync, tm.SemiSyncMonitor.IsOpen())
		})
	}
}

// TestBackupLeavesReplicaSourceSemiSyncOff checks that a replica's backup
// doesn't turn on source-side semi-sync, and doesn't depend on the durability
// policy being readable when it starts.
func TestBackupLeavesReplicaSourceSemiSyncOff(t *testing.T) {
	for _, tc := range []struct {
		name     string
		atStart  string
		readFail bool
	}{
		{name: "semi_sync", atStart: policy.DurabilitySemiSync},
		{name: "none", atStart: policy.DurabilityNone},
		{name: "keyspace read fails", atStart: policy.DurabilitySemiSync, readFail: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, tm, fake, qsc, factory := newBackupTest(t, topodatapb.TabletType_REPLICA)
			reparenttestutil.SetKeyspaceDurability(ctx, t, tm.TopoServer, "ks", tc.atStart)
			handle := useFakeBackupStorage(t)
			if tc.readFail {
				factory.AddOperationError(memorytopo.Get, "keyspaces/ks/Keyspace$", errors.New("injected keyspace read failure"))
			}

			err := tm.Backup(ctx, logutil.NewMemoryLogger(), &tabletmanagerdatapb.BackupRequest{BackupEngine: new(primaryDrainEngine)})
			require.NoError(t, err)
			assert.Len(t, handle.EndBackupCalls, 1)
			assert.Equal(t, topodatapb.TabletType_REPLICA, tm.Tablet().Type)
			assert.True(t, qsc.IsServing())
			assert.False(t, fake.SemiSyncPrimaryEnabled)
		})
	}
}

// ctxSemiSyncMysqlDaemon fails SetSemiSyncEnabled once its context is done, as
// a real MySQL connection does.
type ctxSemiSyncMysqlDaemon struct {
	*mysqlctl.FakeMysqlDaemon
}

func (d *ctxSemiSyncMysqlDaemon) SetSemiSyncEnabled(ctx context.Context, primary, replica bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return d.FakeMysqlDaemon.SetSemiSyncEnabled(ctx, primary, replica)
}

// TestBackupRestoresPrimarySemiSyncWhenCanceled checks that a primary whose
// backup is canceled after it enters BACKUP still turns semi-sync back on and
// serves as PRIMARY again.
func TestBackupRestoresPrimarySemiSyncWhenCanceled(t *testing.T) {
	ctx, tm, fake, qsc, _ := newBackupTest(t, topodatapb.TabletType_PRIMARY)
	tm.MysqlDaemon = &ctxSemiSyncMysqlDaemon{FakeMysqlDaemon: fake}
	useFakeBackupStorage(t)
	backupCtx, cancel := context.WithCancel(ctx)
	t.Cleanup(cancel)
	mysqlctl.BackupRestoreEngineMap[primaryDrainEngine] = &duringBackupEngine{
		FakeBackupEngine: mysqlctl.BackupRestoreEngineMap[primaryDrainEngine].(*mysqlctl.FakeBackupEngine),
		during: func() {
			assert.False(t, fake.SemiSyncPrimaryEnabled)
			cancel()
		},
	}

	err := tm.Backup(backupCtx, logutil.NewMemoryLogger(), &tabletmanagerdatapb.BackupRequest{AllowPrimary: true, BackupEngine: new(primaryDrainEngine)})
	// The fake engine completes the backup despite the cancellation.
	require.NoError(t, err)
	assert.Equal(t, topodatapb.TabletType_PRIMARY, tm.Tablet().Type)
	ti, err := tm.TopoServer.GetTablet(ctx, tm.Tablet().Alias)
	require.NoError(t, err)
	assert.Equal(t, topodatapb.TabletType_PRIMARY, ti.Type)
	assert.True(t, qsc.IsServing())
	assert.True(t, fake.SemiSyncPrimaryEnabled)
}

// stalledSemiSyncMysqlDaemon doesn't answer a primary's semi-sync enable until
// its context ends, like a mysqld that stopped answering. With completes set,
// the enable then succeeds, like a query that completes while it is killed.
type stalledSemiSyncMysqlDaemon struct {
	*mysqlctl.FakeMysqlDaemon
	completes bool
}

func (d *stalledSemiSyncMysqlDaemon) SetSemiSyncEnabled(ctx context.Context, primary, replica bool) error {
	if primary {
		if _, ok := ctx.Deadline(); !ok {
			return errors.New("semi-sync enable without a deadline would never return")
		}
		<-ctx.Done()
		if !d.completes {
			return ctx.Err()
		}
	}
	return d.FakeMysqlDaemon.SetSemiSyncEnabled(context.WithoutCancel(ctx), primary, replica)
}

// useShortRemoteOperationTimeout shortens the restore budget. Call it before
// the tablet starts, so the budget is reset after the tablet stops.
func useShortRemoteOperationTimeout(t *testing.T) {
	previous := topo.RemoteOperationTimeout
	topo.RemoteOperationTimeout = 100 * time.Millisecond
	t.Cleanup(func() { topo.RemoteOperationTimeout = previous })
}

// TestBackupReleasesActionLockWhenPrimaryRestoreHangs checks that a primary
// whose restore after a backup doesn't complete stays in BACKUP without
// serving, reports the failure, and releases the action lock.
func TestBackupReleasesActionLockWhenPrimaryRestoreHangs(t *testing.T) {
	for _, tc := range []struct {
		name string
		// hang makes a restore step stop answering, once the backup runs.
		hang         func(tm *TabletManager, fake *mysqlctl.FakeMysqlDaemon, factory *memorytopo.Factory)
		wantErr      string
		wantSemiSync bool
	}{
		{
			name: "semi-sync enable",
			hang: func(tm *TabletManager, fake *mysqlctl.FakeMysqlDaemon, factory *memorytopo.Factory) {
				tm.MysqlDaemon = &stalledSemiSyncMysqlDaemon{FakeMysqlDaemon: fake}
			},
			wantErr: context.DeadlineExceeded.Error(),
		},
		{
			// The topo fails every call, so the PRIMARY write never commits; this
			// doesn't cover a write that committed but couldn't be confirmed.
			name: "type change after semi-sync enable",
			hang: func(tm *TabletManager, fake *mysqlctl.FakeMysqlDaemon, factory *memorytopo.Factory) {
				factory.SetError(errors.New("injected topo failure"))
			},
			wantErr:      "updating tablet_type",
			wantSemiSync: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			useShortRemoteOperationTimeout(t)
			ctx, tm, fake, qsc, factory := newBackupTest(t, topodatapb.TabletType_PRIMARY)
			// Lets a restore that never gives up finish, so the tablet can stop.
			t.Cleanup(func() { factory.SetError(nil) })
			handle := useFakeBackupStorage(t)
			mysqlctl.BackupRestoreEngineMap[primaryDrainEngine] = &duringBackupEngine{
				FakeBackupEngine: mysqlctl.BackupRestoreEngineMap[primaryDrainEngine].(*mysqlctl.FakeBackupEngine),
				during:           func() { tc.hang(tm, fake, factory) },
			}

			returned := make(chan error, 1)
			go func() {
				returned <- tm.Backup(ctx, logutil.NewMemoryLogger(), &tabletmanagerdatapb.BackupRequest{AllowPrimary: true, BackupEngine: new(primaryDrainEngine)})
			}()
			var err error
			require.Eventually(t, func() bool {
				select {
				case err = <-returned:
					return true
				default:
					return false
				}
			}, 30*time.Second, 10*time.Millisecond, "Backup did not return")
			require.ErrorContains(t, err, tc.wantErr)
			require.ErrorContains(t, err, "backup completed, but")
			assert.Equal(t, vtrpcpb.Code_DEADLINE_EXCEEDED, vterrors.Code(err))
			assert.Len(t, handle.EndBackupCalls, 1)
			assert.Equal(t, topodatapb.TabletType_BACKUP, tm.Tablet().Type)
			assert.False(t, qsc.IsServing())
			assert.Equal(t, tc.wantSemiSync, fake.SemiSyncPrimaryEnabled)
			assert.False(t, tm.SemiSyncMonitor.IsOpen())
			require.NoError(t, tm.lock(ctx))
			tm.unlock()
			factory.SetError(nil)
			ti, err := tm.TopoServer.GetTablet(ctx, tm.Tablet().Alias)
			require.NoError(t, err)
			assert.Equal(t, topodatapb.TabletType_BACKUP, ti.Type)
		})
	}
}

// TestBackupRestoresPrimaryTypeWithItsOwnBudget checks that a primary whose
// semi-sync enable succeeds just as its budget ends still gets a budget of its
// own to change back to PRIMARY.
func TestBackupRestoresPrimaryTypeWithItsOwnBudget(t *testing.T) {
	useShortRemoteOperationTimeout(t)
	ctx, tm, fake, qsc, _ := newBackupTest(t, topodatapb.TabletType_PRIMARY)
	useFakeBackupStorage(t)
	tm.MysqlDaemon = &stalledSemiSyncMysqlDaemon{FakeMysqlDaemon: fake, completes: true}

	err := tm.Backup(ctx, logutil.NewMemoryLogger(), &tabletmanagerdatapb.BackupRequest{AllowPrimary: true, BackupEngine: new(primaryDrainEngine)})
	require.NoError(t, err)
	assert.Equal(t, topodatapb.TabletType_PRIMARY, tm.Tablet().Type)
	ti, err := tm.TopoServer.GetTablet(ctx, tm.Tablet().Alias)
	require.NoError(t, err)
	assert.Equal(t, topodatapb.TabletType_PRIMARY, ti.Type)
	assert.True(t, qsc.IsServing())
	assert.True(t, fake.SemiSyncPrimaryEnabled)
}

// TestBackupStartsMonitorWhenPrimaryRestoreFailsAfterPublishing checks that a
// primary whose type change fails after it is PRIMARY locally runs the semi-sync
// monitor, and that Backup reports the failure.
func TestBackupStartsMonitorWhenPrimaryRestoreFailsAfterPublishing(t *testing.T) {
	ctx, tm, fake, qsc, _ := newBackupTest(t, topodatapb.TabletType_PRIMARY)
	handle := useFakeBackupStorage(t)
	servingErr := errors.New("injected serving type failure")
	mysqlctl.BackupRestoreEngineMap[primaryDrainEngine] = &duringBackupEngine{
		FakeBackupEngine: mysqlctl.BackupRestoreEngineMap[primaryDrainEngine].(*mysqlctl.FakeBackupEngine),
		during:           func() { qsc.SetServingTypeError = servingErr },
	}

	err := tm.Backup(ctx, logutil.NewMemoryLogger(), &tabletmanagerdatapb.BackupRequest{AllowPrimary: true, BackupEngine: new(primaryDrainEngine)})
	require.ErrorContains(t, err, servingErr.Error())
	require.ErrorContains(t, err, "backup completed, but")
	assert.Len(t, handle.EndBackupCalls, 1)
	assert.Equal(t, topodatapb.TabletType_PRIMARY, tm.Tablet().Type)
	assert.True(t, fake.SemiSyncPrimaryEnabled)
	assert.True(t, tm.SemiSyncMonitor.IsOpen())
}

// delayedBackupSchemaDaemon answers schema reads after 300ms, longer than the
// shortened restore budget.
type delayedBackupSchemaDaemon struct {
	*mysqlctl.FakeMysqlDaemon
}

func (d *delayedBackupSchemaDaemon) GetSchema(ctx context.Context, dbName string, req *tabletmanagerdatapb.GetSchemaRequest) (*tabletmanagerdatapb.SchemaDefinition, error) {
	ready, cancel := context.WithTimeout(context.WithoutCancel(ctx), 300*time.Millisecond)
	defer cancel()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-ready.Done():
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return d.FakeMysqlDaemon.GetSchema(ctx, dbName, req)
}

// TestBackupRestoresDeniedTablesAfterSlowSchemaRead checks that a tablet with
// denied tables serves again with their rule after a backup, even if reading
// the schema takes longer than the restore budget. Entering BACKUP clears the
// rule.
func TestBackupRestoresDeniedTablesAfterSlowSchemaRead(t *testing.T) {
	for _, tabletType := range []topodatapb.TabletType{topodatapb.TabletType_PRIMARY, topodatapb.TabletType_REPLICA} {
		t.Run(tabletType.String(), func(t *testing.T) {
			useShortRemoteOperationTimeout(t)
			ctx, tm, fake, qsc, _ := newBackupTest(t, tabletType)
			handle := useFakeBackupStorage(t)
			fake.Schema = &tabletmanagerdatapb.SchemaDefinition{TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{Name: "customer"}}}
			tm.tmState.mu.Lock()
			tm.tmState.deniedTables[tabletType] = []string{"customer"}
			err := tm.tmState.applyDenyList(ctx)
			tm.tmState.mu.Unlock()
			require.NoError(t, err)
			require.NotNil(t, qsc.GetQueryRules(denyListQueryList).Find("denied_table"))
			mysqlctl.BackupRestoreEngineMap[primaryDrainEngine] = &duringBackupEngine{
				FakeBackupEngine: mysqlctl.BackupRestoreEngineMap[primaryDrainEngine].(*mysqlctl.FakeBackupEngine),
				during: func() {
					require.False(t, qsc.IsServing())
					require.Nil(t, qsc.GetQueryRules(denyListQueryList).Find("denied_table"), "BACKUP must clear the original type's rule")
					tm.MysqlDaemon = &delayedBackupSchemaDaemon{FakeMysqlDaemon: fake}
				},
			}

			err = tm.Backup(ctx, logutil.NewMemoryLogger(), &tabletmanagerdatapb.BackupRequest{AllowPrimary: tabletType == topodatapb.TabletType_PRIMARY, BackupEngine: new(primaryDrainEngine)})
			require.NoError(t, err)
			assert.True(t, qsc.IsServing())
			assert.NotNil(t, qsc.GetQueryRules(denyListQueryList).Find("denied_table"), "serving without the routing fence")
			assert.Len(t, handle.EndBackupCalls, 1)
			ti, err := tm.TopoServer.GetTablet(ctx, tm.Tablet().Alias)
			require.NoError(t, err)
			assert.Equal(t, tabletType, ti.Type)
			require.NoError(t, tm.lock(ctx))
			tm.unlock()
		})
	}
}

// TestBackupWithoutSemiSyncDoesNotRepeatDisable checks that a primary whose
// durability policy doesn't require semi-sync doesn't turn it off again after a
// backup, so a failure there can't keep it in BACKUP.
func TestBackupWithoutSemiSyncDoesNotRepeatDisable(t *testing.T) {
	ctx, tm, fake, qsc, _ := newBackupTest(t, topodatapb.TabletType_PRIMARY)
	reparenttestutil.SetKeyspaceDurability(ctx, t, tm.TopoServer, "ks", policy.DurabilityNone)
	handle := useFakeBackupStorage(t)
	var disables int
	fake.SetSemiSyncEnabledFunc = func(primary, replica bool) error {
		if !primary && !replica {
			disables++
			if disables > 1 {
				return errors.New("redundant semi-sync disable failed")
			}
		}
		return nil
	}

	err := tm.Backup(ctx, logutil.NewMemoryLogger(), &tabletmanagerdatapb.BackupRequest{AllowPrimary: true, BackupEngine: new(primaryDrainEngine)})
	require.NoError(t, err)
	assert.Equal(t, 1, disables)
	assert.Equal(t, topodatapb.TabletType_PRIMARY, tm.Tablet().Type)
	assert.True(t, qsc.IsServing())
	assert.False(t, fake.SemiSyncPrimaryEnabled)
	assert.Len(t, handle.EndBackupCalls, 1)
}

// backupPluginCheckDaemon returns a fixed result from the semi-sync plugin
// check.
type backupPluginCheckDaemon struct {
	*mysqlctl.FakeMysqlDaemon
	plugin mysql.SemiSyncType
	err    error
}

func (d *backupPluginCheckDaemon) SemiSyncExtensionLoaded(context.Context) (mysql.SemiSyncType, error) {
	return d.plugin, d.err
}

// TestBackupPrimaryWithoutReplicationConfiguration checks that a primary
// without replication configured, whose status read returns ErrNotReplica, is
// backed up and restored.
func TestBackupPrimaryWithoutReplicationConfiguration(t *testing.T) {
	ctx, tm, fake, qsc, _ := newBackupTest(t, topodatapb.TabletType_PRIMARY)
	fake.ReplicationStatusError = mysql.ErrNotReplica
	handle := useFakeBackupStorage(t)

	err := tm.Backup(ctx, logutil.NewMemoryLogger(), &tabletmanagerdatapb.BackupRequest{AllowPrimary: true, BackupEngine: new(primaryDrainEngine)})
	require.NoError(t, err)
	assert.Equal(t, topodatapb.TabletType_PRIMARY, tm.Tablet().Type)
	ti, err := tm.TopoServer.GetTablet(ctx, tm.Tablet().Alias)
	require.NoError(t, err)
	assert.Equal(t, topodatapb.TabletType_PRIMARY, ti.Type)
	assert.True(t, qsc.IsServing())
	assert.True(t, fake.SemiSyncPrimaryEnabled)
	assert.Len(t, handle.EndBackupCalls, 1)
}

// TestBackupBeginsBeforeInitSQL checks that a backup begins before its init SQL
// queries run: a backup refused because another one is running runs none of
// them, the tablet reports the backup while they run, and a backup whose init
// SQL queries fail ends.
func TestBackupBeginsBeforeInitSQL(t *testing.T) {
	ctx, tm, fake, _, _ := newBackupTest(t, topodatapb.TabletType_REPLICA)
	engine := mysqlctl.BackupRestoreEngineMap[primaryDrainEngine].(*mysqlctl.FakeBackupEngine)
	req := &tabletmanagerdatapb.BackupRequest{
		BackupEngine: new(primaryDrainEngine),
		InitSql: &tabletmanagerdatapb.BackupRequest_InitSQL{
			Queries:     []string{"OPTIMIZE TABLE t"},
			TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_REPLICA},
			Timeout:     &vttime.Duration{Seconds: 30},
			FailOnError: true,
		},
	}
	// The fake counts the init SQL query if it runs.
	fake.ExpectedExecuteSuperQueryList = []string{"OPTIMIZE TABLE t"}

	// Another backup is running.
	require.NoError(t, tm.beginBackup(backupModeOnline))
	err := tm.Backup(ctx, logutil.NewMemoryLogger(), req)
	require.ErrorContains(t, err, "a backup is already running on tablet")
	assert.Zero(t, fake.ExpectedExecuteSuperQueryCurrent,
		"the refused backup ran its init SQL queries")
	assert.Empty(t, engine.ExecuteBackupCalls)
	tm.endBackup(backupModeOnline)

	// The init SQL queries fail, after recording whether the backup was running.
	var runningDuringInitSQL bool
	var statDuringInitSQL int64
	fake.ExecuteSuperQueryListCallback = func() {
		runningDuringInitSQL = tm.IsBackupRunning()
		statDuringInitSQL = statsBackupIsRunning.Counts()[backupModeOffline]
	}
	initErr := errors.New("injected init SQL failure")
	fake.ExecuteSuperQueryErrorMap = map[string]error{"OPTIMIZE TABLE t": initErr}

	err = tm.Backup(ctx, logutil.NewMemoryLogger(), req)
	require.ErrorContains(t, err, initErr.Error())
	assert.True(t, runningDuringInitSQL, "the backup wasn't running during its init SQL queries")
	assert.Equal(t, int64(1), statDuringInitSQL)
	assert.Empty(t, engine.ExecuteBackupCalls)
	assert.False(t, tm.IsBackupRunning())
	assert.Zero(t, statsBackupIsRunning.Counts()[backupModeOffline])
}

// TestBackupInitSQLDoesNotResetSuperReadOnlyAfterPromotion checks that if a
// replica is promoted to primary while backup init SQL queries are running, the
// deferred super_read_only reset does not turn super_read_only back on for the
// new primary, and a draining backup without AllowPrimary refuses to back up
// the promoted primary.
func TestBackupInitSQLDoesNotResetSuperReadOnlyAfterPromotion(t *testing.T) {
	t.Run("draining backup refuses promoted primary", func(t *testing.T) {
		ctx, tm, fake, _, _ := newBackupTest(t, topodatapb.TabletType_REPLICA)
		useFakeBackupStorage(t)
		fake.SuperReadOnly.Store(true)
		fake.ReadOnly = true
		fake.ExpectedExecuteSuperQueryList = []string{"OPTIMIZE TABLE foo"}

		var promoteErr error
		fake.ExecuteSuperQueryListCallback = func() {
			fake.ExecuteSuperQueryListCallback = nil
			_, promoteErr = tm.PromoteReplica(ctx, false)
		}

		err := tm.Backup(ctx, logutil.NewMemoryLogger(), &tabletmanagerdatapb.BackupRequest{
			BackupEngine: new(primaryDrainEngine),
			InitSql: &tabletmanagerdatapb.BackupRequest_InitSQL{
				Queries:     []string{"OPTIMIZE TABLE foo"},
				TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_REPLICA},
				Timeout:     &vttime.Duration{Seconds: 30},
				FailOnError: true,
			},
		})
		require.ErrorContains(t, err, "type PRIMARY cannot take backup")
		require.NoError(t, promoteErr)
		assert.Equal(t, topodatapb.TabletType_PRIMARY, tm.Tablet().Type)
		assert.False(t, fake.SuperReadOnly.Load(), "promoted primary must not have super_read_only re-enabled")
		assert.False(t, fake.ReadOnly, "promoted primary must remain read-write")
	})

	t.Run("non-draining backup completes without resetting super_read_only", func(t *testing.T) {
		ctx, tm, fake, _, _ := newBackupTest(t, topodatapb.TabletType_REPLICA)
		useFakeBackupStorage(t)
		fake.SuperReadOnly.Store(true)
		fake.ReadOnly = true
		fake.ExpectedExecuteSuperQueryList = []string{"OPTIMIZE TABLE foo"}

		const nonDrainEngine = "fake-online"
		mysqlctl.BackupRestoreEngineMap[nonDrainEngine] = &mysqlctl.FakeBackupEngine{
			ShouldDrainForBackupReturn: false,
			ExecuteBackupReturn:        mysqlctl.FakeBackupEngineExecuteBackupReturn{Res: mysqlctl.BackupUsable},
		}
		t.Cleanup(func() { delete(mysqlctl.BackupRestoreEngineMap, nonDrainEngine) })

		var promoteErr error
		fake.ExecuteSuperQueryListCallback = func() {
			fake.ExecuteSuperQueryListCallback = nil
			_, promoteErr = tm.PromoteReplica(ctx, false)
		}

		err := tm.Backup(ctx, logutil.NewMemoryLogger(), &tabletmanagerdatapb.BackupRequest{
			BackupEngine: new(nonDrainEngine),
			InitSql: &tabletmanagerdatapb.BackupRequest_InitSQL{
				Queries:     []string{"OPTIMIZE TABLE foo"},
				TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_REPLICA},
				Timeout:     &vttime.Duration{Seconds: 30},
				FailOnError: true,
			},
		})
		require.NoError(t, err)
		require.NoError(t, promoteErr)
		assert.Equal(t, topodatapb.TabletType_PRIMARY, tm.Tablet().Type)
		assert.False(t, fake.SuperReadOnly.Load(), "promoted primary must not have super_read_only re-enabled")
		assert.False(t, fake.ReadOnly, "promoted primary must remain read-write")
	})
}

// TestBackupInitSQLResetsSuperReadOnlyOnReplica checks that a replica that is
// not promoted while backup init SQL queries run waits for the action lock
// before restoring super_read_only.
func TestBackupInitSQLResetsSuperReadOnlyOnReplica(t *testing.T) {
	ctx, tm, fake, _, _ := newBackupTest(t, topodatapb.TabletType_REPLICA)
	useFakeBackupStorage(t)
	fake.SuperReadOnly.Store(true)
	fake.ReadOnly = true
	fake.ExpectedExecuteSuperQueryList = []string{"OPTIMIZE TABLE foo"}

	superReadOnlyDuringQuery := true
	lockHeld := make(chan struct{})
	waitingForLock := make(chan struct{})
	tm.beforeResetSuperReadOnlyLock = func() {
		close(waitingForLock)
	}
	fake.ExecuteSuperQueryListCallback = func() {
		fake.ExecuteSuperQueryListCallback = nil
		superReadOnlyDuringQuery = fake.SuperReadOnly.Load()
		require.NoError(t, tm.lock(ctx))
		close(lockHeld)
	}

	backupDone := make(chan error, 1)
	go func() {
		backupDone <- tm.Backup(ctx, logutil.NewMemoryLogger(), &tabletmanagerdatapb.BackupRequest{
			BackupEngine: new(primaryDrainEngine),
			InitSql: &tabletmanagerdatapb.BackupRequest_InitSQL{
				Queries:     []string{"OPTIMIZE TABLE foo"},
				TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_REPLICA},
				Timeout:     &vttime.Duration{Seconds: 30},
				FailOnError: true,
			},
		})
	}()

	select {
	case <-lockHeld:
	case <-ctx.Done():
		t.Fatal("timed out waiting for init SQL query to acquire action lock")
	}
	select {
	case <-waitingForLock:
	case <-ctx.Done():
		t.Fatal("timed out waiting for super_read_only reset to reach action lock")
	}
	superReadOnlyBeforeLock := fake.SuperReadOnly.Load()
	tm.unlock()

	require.NoError(t, <-backupDone)
	assert.False(t, superReadOnlyDuringQuery, "super_read_only should be disabled while init SQL runs")
	assert.False(t, superReadOnlyBeforeLock, "super_read_only reset must wait for the action lock")
	assert.Equal(t, topodatapb.TabletType_REPLICA, tm.Tablet().Type)
	assert.True(t, fake.SuperReadOnly.Load(), "super_read_only should be restored on replica")
	assert.True(t, fake.ReadOnly, "read_only should be restored on replica")
}

// TestBackupInitSQLWithAllowPrimaryDoesNotResetSuperReadOnlyAfterPromotion
// checks that an AllowPrimary backup whose initial topo read already sees
// PRIMARY from an overlapping promotion still skips resetting super_read_only
// once PromoteReplica makes MySQL writable during init SQL.
func TestBackupInitSQLWithAllowPrimaryDoesNotResetSuperReadOnlyAfterPromotion(t *testing.T) {
	ctx, tm, fake, _, _ := newBackupTest(t, topodatapb.TabletType_REPLICA)
	useFakeBackupStorage(t)
	fake.SuperReadOnly.Store(true)
	fake.ReadOnly = true
	fake.ExpectedExecuteSuperQueryList = []string{"OPTIMIZE TABLE foo"}

	// Simulate tmState.changeTypeLocked having published PRIMARY to topo before
	// making MySQL writable and updating tm.Tablet().
	_, err := tm.TopoServer.UpdateTabletFields(ctx, tm.Tablet().Alias, func(tablet *topodatapb.Tablet) error {
		tablet.Type = topodatapb.TabletType_PRIMARY
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, topodatapb.TabletType_REPLICA, tm.Tablet().Type)

	var promoteErr error
	fake.ExecuteSuperQueryListCallback = func() {
		fake.ExecuteSuperQueryListCallback = nil
		_, promoteErr = tm.PromoteReplica(ctx, false)
	}

	err = tm.Backup(ctx, logutil.NewMemoryLogger(), &tabletmanagerdatapb.BackupRequest{
		AllowPrimary: true,
		BackupEngine: new(primaryDrainEngine),
		InitSql: &tabletmanagerdatapb.BackupRequest_InitSQL{
			Queries:     []string{"OPTIMIZE TABLE foo"},
			TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
			Timeout:     &vttime.Duration{Seconds: 30},
			FailOnError: true,
		},
	})
	require.NoError(t, err)
	require.NoError(t, promoteErr)
	assert.Equal(t, topodatapb.TabletType_PRIMARY, tm.Tablet().Type)
	assert.False(t, fake.SuperReadOnly.Load(), "promoted primary must not have super_read_only re-enabled")
	assert.False(t, fake.ReadOnly, "promoted primary must remain read-write")
}

// TestBackupInitSQLWaitForActionLock checks that when resetSuperReadOnlyAfterInitSQL
// waits for the action lock, it skips the reset if the tablet becomes writable
// before the lock is acquired, and unblocks if the tablet shuts down.
func TestBackupInitSQLWaitForActionLock(t *testing.T) {
	t.Run("skips reset when tablet becomes writable while waiting for lock", func(t *testing.T) {
		ctx, tm, fake, _, _ := newBackupTest(t, topodatapb.TabletType_REPLICA)
		fake.SuperReadOnly.Store(false)
		fake.ReadOnly = true

		waitingForLock := make(chan struct{})
		tm.beforeResetSuperReadOnlyLock = func() {
			close(waitingForLock)
		}

		require.NoError(t, tm.lock(ctx))

		resetCalled := false
		done := make(chan error, 1)
		go func() {
			done <- tm.resetSuperReadOnlyAfterInitSQL(func() error {
				resetCalled = true
				fake.SuperReadOnly.Store(true)
				return nil
			}, logutil.NewMemoryLogger())
		}()

		select {
		case <-waitingForLock:
		case <-ctx.Done():
			t.Fatal("timed out waiting for super_read_only reset to reach action lock")
		}

		// Simulate the tablet becoming writable (e.g. promoted) while Backup
		// is waiting for the action lock.
		require.NoError(t, fake.SetReadOnly(ctx, false))
		tm.unlock()

		select {
		case err := <-done:
			require.NoError(t, err)
		case <-ctx.Done():
			t.Fatal("timed out waiting for super_read_only reset to finish")
		}

		assert.False(t, resetCalled, "super_read_only reset must be skipped when tablet became writable")
		assert.False(t, fake.SuperReadOnly.Load(), "super_read_only must remain off")
	})

	t.Run("unblocks when tablet stops while waiting for lock", func(t *testing.T) {
		ctx, tm, fake, _, _ := newBackupTest(t, topodatapb.TabletType_REPLICA)
		fake.SuperReadOnly.Store(false)
		fake.ReadOnly = true

		waitingForLock := make(chan struct{})
		tm.beforeResetSuperReadOnlyLock = func() {
			close(waitingForLock)
		}

		require.NoError(t, tm.lock(ctx))
		defer tm.unlock()

		resetCalled := false
		done := make(chan error, 1)
		go func() {
			done <- tm.resetSuperReadOnlyAfterInitSQL(func() error {
				resetCalled = true
				fake.SuperReadOnly.Store(true)
				return nil
			}, logutil.NewMemoryLogger())
		}()

		select {
		case <-waitingForLock:
		case <-ctx.Done():
			t.Fatal("timed out waiting for super_read_only reset to reach action lock")
		}

		tm.tmState.Close()

		select {
		case err := <-done:
			require.ErrorIs(t, err, context.Canceled)
		case <-ctx.Done():
			t.Fatal("timed out waiting for super_read_only reset to unblock on shutdown")
		}

		assert.False(t, resetCalled, "super_read_only reset must not run after shutdown")
		assert.False(t, fake.SuperReadOnly.Load(), "super_read_only must remain off")
	})

	t.Run("holds action lock while resetting super_read_only", func(t *testing.T) {
		_, tm, fake, _, _ := newBackupTest(t, topodatapb.TabletType_REPLICA)
		fake.SuperReadOnly.Store(false)
		fake.ReadOnly = true

		resetCalled := false
		err := tm.resetSuperReadOnlyAfterInitSQL(func() error {
			resetCalled = true
			assert.False(t, tm.actionSema.TryAcquire(1), "action lock must still be held while resetting super_read_only")
			fake.SuperReadOnly.Store(true)
			return nil
		}, logutil.NewMemoryLogger())
		require.NoError(t, err)
		assert.True(t, resetCalled)
		assert.True(t, fake.SuperReadOnly.Load())
		require.True(t, tm.actionSema.TryAcquire(1), "action lock must be released after reset")
		tm.unlock()
	})

	t.Run("falls back to tablet type when IsReadOnly fails", func(t *testing.T) {
		isReadOnlyErr := errors.New("injected read_only query failure")

		for _, tabletType := range []topodatapb.TabletType{topodatapb.TabletType_REPLICA, topodatapb.TabletType_PRIMARY} {
			_, tm, fake, _, _ := newBackupTest(t, tabletType)
			fake.SuperReadOnly.Store(false)
			tm.MysqlDaemon = &isReadOnlyErrorDaemon{
				FakeMysqlDaemon: fake,
				err:             isReadOnlyErr,
			}

			resetCalled := false
			err := tm.resetSuperReadOnlyAfterInitSQL(func() error {
				resetCalled = true
				fake.SuperReadOnly.Store(true)
				return nil
			}, logutil.NewMemoryLogger())

			if tabletType == topodatapb.TabletType_PRIMARY {
				require.ErrorIs(t, err, isReadOnlyErr)
				assert.False(t, resetCalled, "must not reset super_read_only on primary when IsReadOnly fails")
				assert.False(t, fake.SuperReadOnly.Load())
			} else {
				require.NoError(t, err)
				assert.True(t, resetCalled, "must still reset super_read_only on replica when IsReadOnly fails")
				assert.True(t, fake.SuperReadOnly.Load())
			}
		}
	})
}

type isReadOnlyErrorDaemon struct {
	*mysqlctl.FakeMysqlDaemon
	err error
}

func (d *isReadOnlyErrorDaemon) IsReadOnly(context.Context) (bool, error) {
	return false, d.err
}

// TestBackupInitSQLOnPrimary checks that a read-only primary that becomes
// writable via PromoteReplica during init SQL skips resetting super_read_only,
// whereas a primary that remains read-only still has super_read_only restored.
func TestBackupInitSQLOnPrimary(t *testing.T) {
	t.Run("promoted primary skips reset", func(t *testing.T) {
		ctx, tm, fake, _, _ := newBackupTest(t, topodatapb.TabletType_PRIMARY)
		useFakeBackupStorage(t)
		fake.SuperReadOnly.Store(true)
		fake.ReadOnly = true
		fake.ExpectedExecuteSuperQueryList = []string{"OPTIMIZE TABLE foo"}

		var promoteErr error
		fake.ExecuteSuperQueryListCallback = func() {
			fake.ExecuteSuperQueryListCallback = nil
			_, promoteErr = tm.PromoteReplica(ctx, false)
		}

		err := tm.Backup(ctx, logutil.NewMemoryLogger(), &tabletmanagerdatapb.BackupRequest{
			AllowPrimary: true,
			BackupEngine: new(primaryDrainEngine),
			InitSql: &tabletmanagerdatapb.BackupRequest_InitSQL{
				Queries:     []string{"OPTIMIZE TABLE foo"},
				TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
				Timeout:     &vttime.Duration{Seconds: 30},
				FailOnError: true,
			},
		})
		require.NoError(t, err)
		require.NoError(t, promoteErr)
		assert.Equal(t, topodatapb.TabletType_PRIMARY, tm.Tablet().Type)
		assert.False(t, fake.SuperReadOnly.Load(), "promoted primary must not have super_read_only re-enabled")
		assert.False(t, fake.ReadOnly, "promoted primary must remain read-write")
	})

	t.Run("unmodified read-only primary restores super_read_only", func(t *testing.T) {
		ctx, tm, fake, _, _ := newBackupTest(t, topodatapb.TabletType_PRIMARY)
		useFakeBackupStorage(t)
		fake.SuperReadOnly.Store(true)
		fake.ReadOnly = true
		fake.ExpectedExecuteSuperQueryList = []string{"OPTIMIZE TABLE foo"}

		err := tm.Backup(ctx, logutil.NewMemoryLogger(), &tabletmanagerdatapb.BackupRequest{
			AllowPrimary: true,
			BackupEngine: new(primaryDrainEngine),
			InitSql: &tabletmanagerdatapb.BackupRequest_InitSQL{
				Queries:     []string{"OPTIMIZE TABLE foo"},
				TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
				Timeout:     &vttime.Duration{Seconds: 30},
				FailOnError: true,
			},
		})
		require.NoError(t, err)
		assert.Equal(t, topodatapb.TabletType_PRIMARY, tm.Tablet().Type)
		assert.True(t, fake.SuperReadOnly.Load(), "super_read_only should be restored when primary remains read-only")
		assert.True(t, fake.ReadOnly, "read_only should be restored when primary remains read-only")
	})
}

// TestBackupInitSQLDoesNotResetSuperReadOnlyAfterUndoDemotePrimary checks that
// a demoted primary recovered via UndoDemotePrimary during init SQL (making
// MySQL writable without changing type or PrimaryTermStartTime) does not have
// super_read_only re-enabled afterwards.
func TestBackupInitSQLDoesNotResetSuperReadOnlyAfterUndoDemotePrimary(t *testing.T) {
	ctx, tm, fake, _, _ := newBackupTest(t, topodatapb.TabletType_PRIMARY)
	useFakeBackupStorage(t)
	fake.SuperReadOnly.Store(true)
	fake.ReadOnly = true
	fake.ExpectedExecuteSuperQueryList = []string{"OPTIMIZE TABLE foo"}
	initialTerm := tm.Tablet().PrimaryTermStartTime.CloneVT()

	var undoErr error
	var termAfterUndo *vttime.Time
	fake.ExecuteSuperQueryListCallback = func() {
		fake.ExecuteSuperQueryListCallback = nil
		undoErr = tm.UndoDemotePrimary(ctx, false)
		termAfterUndo = tm.Tablet().PrimaryTermStartTime.CloneVT()
	}

	err := tm.Backup(ctx, logutil.NewMemoryLogger(), &tabletmanagerdatapb.BackupRequest{
		AllowPrimary: true,
		BackupEngine: new(primaryDrainEngine),
		InitSql: &tabletmanagerdatapb.BackupRequest_InitSQL{
			Queries:     []string{"OPTIMIZE TABLE foo"},
			TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
			Timeout:     &vttime.Duration{Seconds: 30},
			FailOnError: true,
		},
	})
	require.NoError(t, err)
	require.NoError(t, undoErr)
	assert.Equal(t, topodatapb.TabletType_PRIMARY, tm.Tablet().Type)
	assert.True(t, proto.Equal(initialTerm, termAfterUndo), "UndoDemotePrimary should keep PrimaryTermStartTime unchanged")
	assert.False(t, fake.SuperReadOnly.Load(), "recovered primary must not have super_read_only re-enabled")
	assert.False(t, fake.ReadOnly, "recovered primary must remain read-write")
}

type recordingDrainEngine struct {
	*mysqlctl.FakeBackupEngine
	onExecuteBackup func(context.Context, mysqlctl.BackupParams)
}

func (e *recordingDrainEngine) ExecuteBackup(ctx context.Context, params mysqlctl.BackupParams, bh backupstorage.BackupHandle) (mysqlctl.BackupResult, error) {
	if e.onExecuteBackup != nil {
		e.onExecuteBackup(ctx, params)
	}
	return e.FakeBackupEngine.ExecuteBackup(ctx, params, bh)
}

// TestBackupInitSQLRestoresSuperReadOnlyBeforeDrainingBackup checks that when
// the action lock is held past SuperReadOnlyResetTimeout while init SQL runs,
// Backup still finishes restoring super_read_only before taking the action lock
// for a draining backup.
func TestBackupInitSQLRestoresSuperReadOnlyBeforeDrainingBackup(t *testing.T) {
	prevTimeout := mysqlctl.SuperReadOnlyResetTimeout
	mysqlctl.SuperReadOnlyResetTimeout = 10 * time.Millisecond
	t.Cleanup(func() { mysqlctl.SuperReadOnlyResetTimeout = prevTimeout })

	ctx, tm, fake, _, _ := newBackupTest(t, topodatapb.TabletType_REPLICA)
	useFakeBackupStorage(t)
	fake.SuperReadOnly.Store(true)
	fake.ReadOnly = true
	fake.ExpectedExecuteSuperQueryList = []string{"OPTIMIZE TABLE foo"}

	var superReadOnlyAtBackup bool
	const engineName = "recording-drain"
	mysqlctl.BackupRestoreEngineMap[engineName] = &recordingDrainEngine{
		FakeBackupEngine: &mysqlctl.FakeBackupEngine{
			ShouldDrainForBackupReturn: true,
			ExecuteBackupReturn:        mysqlctl.FakeBackupEngineExecuteBackupReturn{Res: mysqlctl.BackupUsable},
		},
		onExecuteBackup: func(ctx context.Context, params mysqlctl.BackupParams) {
			superReadOnlyAtBackup, _ = params.Mysqld.IsSuperReadOnly(ctx)
		},
	}
	t.Cleanup(func() { delete(mysqlctl.BackupRestoreEngineMap, engineName) })

	waitingForLock := make(chan struct{})
	tm.beforeResetSuperReadOnlyLock = func() {
		close(waitingForLock)
	}
	lockHeld := make(chan struct{})
	fake.ExecuteSuperQueryListCallback = func() {
		fake.ExecuteSuperQueryListCallback = nil
		require.NoError(t, tm.lock(ctx))
		close(lockHeld)
	}

	backupDone := make(chan error, 1)
	go func() {
		backupDone <- tm.Backup(ctx, logutil.NewMemoryLogger(), &tabletmanagerdatapb.BackupRequest{
			BackupEngine: new(engineName),
			InitSql: &tabletmanagerdatapb.BackupRequest_InitSQL{
				Queries:     []string{"OPTIMIZE TABLE foo"},
				TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_REPLICA},
				Timeout:     &vttime.Duration{Seconds: 30},
				FailOnError: true,
			},
		})
	}()

	select {
	case <-lockHeld:
	case <-ctx.Done():
		t.Fatal("timed out waiting for init SQL query to acquire action lock")
	}
	select {
	case <-waitingForLock:
	case <-ctx.Done():
		t.Fatal("timed out waiting for super_read_only reset to reach action lock")
	}

	// Hold the action lock past SuperReadOnlyResetTimeout, then release it.
	time.Sleep(25 * time.Millisecond)
	tm.unlock()

	require.NoError(t, <-backupDone)
	assert.True(t, superReadOnlyAtBackup, "draining backup must see super_read_only=ON")
}
