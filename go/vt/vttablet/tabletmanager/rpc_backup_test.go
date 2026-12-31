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

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/netutil"
	"vitess.io/vitess/go/protoutil"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/mysqlctl"
	"vitess.io/vitess/go/vt/mysqlctl/backupstorage"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/proto/vttime"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/topotools"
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

// TestBackupRejectsZeroConcurrency checks that a builtin-engine BackupRequest
// without a concurrency is refused before the tablet changes type or takes the
// action lock; the builtin engine's errgroup would otherwise never start a copy.
func TestBackupRejectsZeroConcurrency(t *testing.T) {
	ctx, tm, _, qsc, _ := newBackupTest(t, topodatapb.TabletType_REPLICA)
	// Another backup is running, so a concurrency check that ran after the
	// backup begins would report that backup instead of the concurrency.
	require.NoError(t, tm.beginBackup(backupModeOnline))
	t.Cleanup(func() { tm.endBackup(backupModeOnline) })
	err := tm.Backup(ctx, logutil.NewMemoryLogger(), &tabletmanagerdatapb.BackupRequest{BackupEngine: new("builtin")})
	require.ErrorContains(t, err, "backup concurrency must not be 0")
	assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
	assert.Equal(t, topodatapb.TabletType_REPLICA, tm.Tablet().Type)
	assert.True(t, qsc.IsServing())
}

// TestBackupRejectsZeroConcurrencyIncremental checks that an incremental
// backup without a concurrency is refused up front even when another engine is
// requested, since incremental backups always run through the builtin engine.
func TestBackupRejectsZeroConcurrencyIncremental(t *testing.T) {
	ctx, tm, _, qsc, _ := newBackupTest(t, topodatapb.TabletType_REPLICA)
	// Another backup is running, so a concurrency check that ran after the
	// backup begins would report that backup instead of the concurrency.
	require.NoError(t, tm.beginBackup(backupModeOnline))
	t.Cleanup(func() { tm.endBackup(backupModeOnline) })
	err := tm.Backup(ctx, logutil.NewMemoryLogger(), &tabletmanagerdatapb.BackupRequest{
		BackupEngine:       new("xtrabackup"),
		IncrementalFromPos: "auto",
	})
	require.ErrorContains(t, err, "backup concurrency must not be 0")
	assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
	assert.Equal(t, topodatapb.TabletType_REPLICA, tm.Tablet().Type)
	assert.True(t, qsc.IsServing())
}

// TestBackupAllowsNegativeConcurrency checks that a negative concurrency, which
// the builtin engine treats as no limit, gets past the concurrency check.
func TestBackupAllowsNegativeConcurrency(t *testing.T) {
	ctx, tm, _, _, _ := newBackupTest(t, topodatapb.TabletType_REPLICA)
	err := tm.Backup(ctx, logutil.NewMemoryLogger(), &tabletmanagerdatapb.BackupRequest{
		BackupEngine: new("builtin"),
		Concurrency:  -1,
	})
	if err != nil {
		assert.NotContains(t, err.Error(), "concurrency")
	}
}

// TestBackupRefusesPromotedTablet checks that a draining backup without
// AllowPrimary is refused before the tablet leaves PRIMARY when the tablet
// becomes PRIMARY while the backup waits for the action lock.
func TestBackupRefusesPromotedTablet(t *testing.T) {
	ctx, tm, fake, qsc, _ := newBackupTest(t, topodatapb.TabletType_REPLICA)
	handle := useFakeBackupStorage(t)
	semiSyncChanges := 0
	fake.SetSemiSyncEnabledFunc = func(primary, replica bool) error {
		semiSyncChanges++
		return nil
	}

	err := backupPromotedWhileWaiting(ctx, t, tm, false, promoteTablet)
	require.ErrorContains(t, err, "became PRIMARY while the backup waited for the action lock")
	assert.Equal(t, vtrpcpb.Code_FAILED_PRECONDITION, vterrors.Code(err))
	assert.Empty(t, handle.EndBackupCalls)
	assert.Zero(t, semiSyncChanges, "semi-sync changed during the refused backup")
	assert.Equal(t, topodatapb.TabletType_PRIMARY, tm.Tablet().Type)
	assert.True(t, qsc.IsServing())
}

// TestBackupRefusesPartlyPromotedTablet checks that a draining backup without
// AllowPrimary is refused when only the topo record or only the local type
// becomes PRIMARY while the backup waits for the action lock.
func TestBackupRefusesPartlyPromotedTablet(t *testing.T) {
	cases := []struct {
		name    string
		promote func(ctx context.Context, t *testing.T, tm *TabletManager)
	}{
		{
			name: "topo record only",
			promote: func(ctx context.Context, t *testing.T, tm *TabletManager) {
				_, err := topotools.ChangeType(ctx, tm.TopoServer, tm.tabletAlias, topodatapb.TabletType_PRIMARY, nil)
				require.NoError(t, err)
			},
		},
		{
			name: "local type only",
			promote: func(ctx context.Context, t *testing.T, tm *TabletManager) {
				tm.tmState.UpdateTablet(func(tablet *topodatapb.Tablet) {
					tablet.Type = topodatapb.TabletType_PRIMARY
				})
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, tm, _, _, _ := newBackupTest(t, topodatapb.TabletType_REPLICA)
			handle := useFakeBackupStorage(t)

			err := backupPromotedWhileWaiting(ctx, t, tm, false, tc.promote)
			require.ErrorContains(t, err, "became PRIMARY while the backup waited for the action lock")
			assert.Equal(t, vtrpcpb.Code_FAILED_PRECONDITION, vterrors.Code(err))
			assert.Empty(t, handle.EndBackupCalls)
		})
	}
}

// TestBackupAllowPrimaryAfterPromotion checks that a draining backup with
// AllowPrimary passes PRIMARY to the engine when the tablet becomes PRIMARY
// while the backup waits for the action lock.
func TestBackupAllowPrimaryAfterPromotion(t *testing.T) {
	ctx, tm, _, qsc, _ := newBackupTest(t, topodatapb.TabletType_REPLICA)
	useFakeBackupStorage(t)
	engine := mysqlctl.BackupRestoreEngineMap[primaryDrainEngine].(*mysqlctl.FakeBackupEngine)

	require.NoError(t, backupPromotedWhileWaiting(ctx, t, tm, true, promoteTablet))
	require.Len(t, engine.ExecuteBackupCalls, 1)
	assert.Equal(t, topodatapb.TabletType_PRIMARY, engine.ExecuteBackupCalls[0].BackupParams.TabletType)
	assert.Equal(t, topodatapb.TabletType_PRIMARY, tm.Tablet().Type)
	assert.True(t, qsc.IsServing())
}

func promoteTablet(ctx context.Context, t *testing.T, tm *TabletManager) {
	require.NoError(t, tm.tmState.ChangeTabletType(ctx, topodatapb.TabletType_PRIMARY, DBActionNone))
	ti, err := tm.TopoServer.GetTablet(ctx, tm.Tablet().Alias)
	require.NoError(t, err)
	require.NoError(t, checkShardRecord(ctx, t, tm.TopoServer, ti.Alias, ti.PrimaryTermStartTime))
}

// backupPromotedWhileWaiting runs a draining backup and calls promote
// while the backup waits for the action lock.
func backupPromotedWhileWaiting(ctx context.Context, t *testing.T, tm *TabletManager, allowPrimary bool, promote func(ctx context.Context, t *testing.T, tm *TabletManager)) error {
	// Hold the action lock as a promotion does.
	require.NoError(t, tm.lock(ctx))
	locked := true
	t.Cleanup(func() {
		if locked {
			tm.unlock()
		}
	})

	returned := make(chan error, 1)
	go func() {
		returned <- tm.Backup(ctx, logutil.NewMemoryLogger(), &tabletmanagerdatapb.BackupRequest{AllowPrimary: allowPrimary, BackupEngine: new(primaryDrainEngine)})
	}()
	assert.Eventually(t, func() bool {
		tm.mutex.Lock()
		defer tm.mutex.Unlock()
		return tm._isBackupRunning
	}, 30*time.Second, 10*time.Millisecond, "Backup did not start")

	promote(ctx, t, tm)
	tm.unlock()
	locked = false

	var err error
	select {
	case err = <-returned:
	case <-time.After(30 * time.Second):
		require.FailNow(t, "Backup did not return")
	}
	return err
}

// TestBackupKeepsPrimaryPromotedDuringBackup checks that a primary that was
// replaced during its own backup does not take the shard back, whether the
// shard record names the new primary before or only after the backup ends.
func TestBackupKeepsPrimaryPromotedDuringBackup(t *testing.T) {
	for _, tc := range []struct {
		name            string
		recordedLate    bool
		publishPending  bool
		wantAfterBackup topodatapb.TabletType
	}{
		{name: "recorded during the backup", wantAfterBackup: topodatapb.TabletType_REPLICA},
		{name: "change to BACKUP not published", publishPending: true, wantAfterBackup: topodatapb.TabletType_REPLICA},
		{name: "recorded after the backup", recordedLate: true, wantAfterBackup: topodatapb.TabletType_PRIMARY},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, tm1, fake1, _, _ := newBackupTest(t, topodatapb.TabletType_REPLICA)
			ts := tm1.TopoServer
			tm1.tmc = newFakeTMClient()
			tm2 := newTestTM(t, ts, 2, "ks", "0", nil)
			t.Cleanup(tm2.Stop)
			fake2 := tm2.MysqlDaemon.(*mysqlctl.FakeMysqlDaemon)
			fake2.DB().SetNeverFail(true)
			tablet2 := tm2.Tablet()
			fake1.SetReplicationSourceInputs = []string{netutil.JoinHostPort(tablet2.MysqlHostname, tablet2.MysqlPort)}
			fake1.ExpectedExecuteSuperQueryList = []string{"FAKE SET SOURCE", "START REPLICA"}
			requireShardPrimary := func(uid uint32) {
				t.Helper()
				require.EventuallyWithT(t, func(c *assert.CollectT) {
					si, err := ts.GetShard(ctx, "ks", "0")
					require.NoError(c, err)
					assert.Equal(c, uid, si.PrimaryAlias.GetUid())
				}, 30*time.Second, 10*time.Millisecond)
			}
			term := protoutil.TimeToProto(time.Now().Add(-time.Minute))
			require.NoError(t, tm1.tmState.changeTabletType(ctx, ctx, topodatapb.TabletType_PRIMARY, term, DBActionSetReadWrite))
			requireShardPrimary(1)
			if tc.publishPending {
				// While a failed publish waits to be retried, the tablet record
				// keeps its earlier type.
				tm1.tmState.mu.Lock()
				tm1.tmState.isPublishing = true
				tm1.tmState.mu.Unlock()
			}

			useFakeBackupStorage(t)
			enabledPrimarySemiSync := false
			mysqlctl.BackupRestoreEngineMap[primaryDrainEngine] = &duringBackupEngine{
				FakeBackupEngine: mysqlctl.BackupRestoreEngineMap[primaryDrainEngine].(*mysqlctl.FakeBackupEngine),
				during: func() {
					fake1.SetSemiSyncEnabledFunc = func(primary, replica bool) error {
						enabledPrimarySemiSync = enabledPrimarySemiSync || primary
						return nil
					}
					if tc.recordedLate {
						tm2.stopShardSync()
					}
					_, err := tm2.PromoteReplica(ctx, true)
					require.NoError(t, err)
					if !tc.recordedLate {
						requireShardPrimary(2)
					}
				},
			}
			require.NoError(t, tm1.Backup(ctx, logutil.NewMemoryLogger(), &tabletmanagerdatapb.BackupRequest{AllowPrimary: true, BackupEngine: new(primaryDrainEngine)}))
			assert.Equal(t, tc.wantAfterBackup, tm1.Tablet().Type)
			if tc.recordedLate {
				tm2.startShardSync()
			}

			require.Eventually(t, func() bool {
				return tm1.Tablet().Type == topodatapb.TabletType_REPLICA
			}, 30*time.Second, 10*time.Millisecond)
			// The demotion sets up replication before it releases the action lock.
			require.NoError(t, tm1.lock(ctx))
			defer tm1.unlock()
			assert.True(t, fake1.Replicating)
			requireShardPrimary(2)
			assert.Equal(t, topodatapb.TabletType_PRIMARY, tm2.Tablet().Type)
			assert.True(t, fake1.SuperReadOnly.Load())
			assert.False(t, fake1.SemiSyncPrimaryEnabled)
			if !tc.recordedLate {
				assert.False(t, enabledPrimarySemiSync, "a replaced primary turned on source-side semi-sync")
				assert.True(t, fake1.SemiSyncReplicaEnabled)
			}
		})
	}
}

// TestBackupResumesPrimaryTerm checks that a primary that was not replaced
// during its backup resumes its term, one second later, instead of starting a
// new one, also when the shard record can't be read.
func TestBackupResumesPrimaryTerm(t *testing.T) {
	for _, tc := range []struct {
		name       string
		unreadable bool
	}{
		{name: "shard record names the tablet"},
		{name: "shard record can't be read", unreadable: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, tm, _, _, factory := newBackupTest(t, topodatapb.TabletType_REPLICA)
			start := time.Now().Add(-time.Minute)
			require.NoError(t, tm.tmState.changeTabletType(ctx, ctx, topodatapb.TabletType_PRIMARY, protoutil.TimeToProto(start), DBActionSetReadWrite))
			require.NoError(t, checkShardRecord(ctx, t, tm.TopoServer, tm.Tablet().Alias, protoutil.TimeToProto(start)))
			useFakeBackupStorage(t)
			mysqlctl.BackupRestoreEngineMap[primaryDrainEngine] = &duringBackupEngine{
				FakeBackupEngine: mysqlctl.BackupRestoreEngineMap[primaryDrainEngine].(*mysqlctl.FakeBackupEngine),
				during: func() {
					if tc.unreadable {
						factory.AddOperationError(memorytopo.Get, "keyspaces/ks/shards/0/Shard$", errors.New("injected shard read failure"))
					}
				},
			}

			require.NoError(t, tm.Backup(ctx, logutil.NewMemoryLogger(), &tabletmanagerdatapb.BackupRequest{AllowPrimary: true, BackupEngine: new(primaryDrainEngine)}))
			ti, err := tm.TopoServer.GetTablet(ctx, tm.Tablet().Alias)
			require.NoError(t, err)
			assert.Equal(t, topodatapb.TabletType_PRIMARY, tm.Tablet().Type)
			assert.Equal(t, topodatapb.TabletType_PRIMARY, ti.Type)
			resumed := protoutil.TimeToProto(start.Add(time.Second))
			assert.Equal(t, protoutil.TimeFromProto(resumed), protoutil.TimeFromProto(ti.PrimaryTermStartTime))
			if !tc.unreadable {
				require.NoError(t, checkShardRecord(ctx, t, tm.TopoServer, ti.Alias, resumed))
			}
		})
	}
}

// TestBackupKeepsReplacedPrimaryDrainedWhenReadOnlyFails checks that a replaced
// primary that can't be made read-only stays in BACKUP, and that Backup reports
// it.
func TestBackupKeepsReplacedPrimaryDrainedWhenReadOnlyFails(t *testing.T) {
	ctx, tm, fake, qsc, _ := newBackupTest(t, topodatapb.TabletType_PRIMARY)
	useFakeBackupStorage(t)
	readOnlyErr := sqlerror.NewSQLError(sqlerror.ERSpecifiedAccessDenied, sqlerror.SSUnknownSQLState, "injected super_read_only failure")
	mysqlctl.BackupRestoreEngineMap[primaryDrainEngine] = &duringBackupEngine{
		FakeBackupEngine: mysqlctl.BackupRestoreEngineMap[primaryDrainEngine].(*mysqlctl.FakeBackupEngine),
		during: func() {
			updatePrimaryInfoInShardRecord(ctx, t, tm, &topodatapb.TabletAlias{Cell: "cell1", Uid: 2}, time.Now())
			fake.SetSuperReadOnlyError = readOnlyErr
		},
	}

	err := tm.Backup(ctx, logutil.NewMemoryLogger(), &tabletmanagerdatapb.BackupRequest{AllowPrimary: true, BackupEngine: new(primaryDrainEngine)})
	require.ErrorContains(t, err, readOnlyErr.Error())
	assert.Equal(t, topodatapb.TabletType_BACKUP, tm.Tablet().Type)
	assert.False(t, qsc.IsServing())
}

// TestPrimaryReplaced checks that only a later term of another tablet in the
// shard record replaces a primary, also if that tablet was deleted since.
func TestPrimaryReplaced(t *testing.T) {
	ctx, tm, _, _, _ := newBackupTest(t, topodatapb.TabletType_REPLICA)
	start := time.Now()
	tablet := tm.Tablet()
	tablet.PrimaryTermStartTime = protoutil.TimeToProto(start)
	other := &topodatapb.TabletAlias{Cell: "cell1", Uid: 2}
	for _, tc := range []struct {
		name  string
		alias *topodatapb.TabletAlias
		term  time.Time
		want  bool
	}{
		{name: "another tablet, later term", alias: other, term: start.Add(time.Minute), want: true},
		{name: "another tablet, same term", alias: other, term: start},
		{name: "another tablet, earlier term", alias: other, term: start.Add(-time.Minute)},
		{name: "same tablet, later term", alias: tablet.Alias, term: start.Add(time.Minute)},
		{name: "no primary, later term", term: start.Add(time.Minute), want: true},
		{name: "no primary, same term", term: start},
	} {
		t.Run(tc.name, func(t *testing.T) {
			updatePrimaryInfoInShardRecord(ctx, t, tm, tc.alias, tc.term)
			newPrimary, replaced, err := tm.primaryReplaced(ctx, tablet)
			require.NoError(t, err)
			assert.Equal(t, topoproto.TabletAliasString(tc.alias), topoproto.TabletAliasString(newPrimary))
			assert.Equal(t, tc.want, replaced)
		})
	}
}

// TestResumedPrimaryTerm checks that a resumed term starts one second later,
// but not in the future, and never before the original term.
func TestResumedPrimaryTerm(t *testing.T) {
	start := time.Now().UTC()
	assert.Nil(t, resumedPrimaryTerm(nil, start))
	for _, tc := range []struct {
		name string
		now  time.Time
		want time.Time
	}{
		{name: "long after the start", now: start.Add(time.Minute), want: start.Add(time.Second)},
		{name: "within a second", now: start.Add(time.Millisecond), want: start.Add(time.Millisecond)},
		{name: "clock went back", now: start.Add(-time.Minute), want: start},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := protoutil.TimeFromProto(resumedPrimaryTerm(protoutil.TimeToProto(start), tc.now))
			assert.True(t, tc.want.Equal(got), "want %v, got %v", tc.want, got)
		})
	}
}

// backupReplacedPrimary backs up a primary, and names another one in the shard
// record during the backup. It returns the log of the backup.
func backupReplacedPrimary(t *testing.T, ctx context.Context, tm *TabletManager) string {
	useFakeBackupStorage(t)
	mysqlctl.BackupRestoreEngineMap[primaryDrainEngine] = &duringBackupEngine{
		FakeBackupEngine: mysqlctl.BackupRestoreEngineMap[primaryDrainEngine].(*mysqlctl.FakeBackupEngine),
		during: func() {
			updatePrimaryInfoInShardRecord(ctx, t, tm, &topodatapb.TabletAlias{Cell: "cell1", Uid: 2}, time.Now())
		},
	}
	logger := logutil.NewMemoryLogger()
	require.NoError(t, tm.Backup(ctx, logger, &tabletmanagerdatapb.BackupRequest{AllowPrimary: true, BackupEngine: new(primaryDrainEngine)}))
	return logger.String()
}

// TestBackupOfReplacedPrimaryWithRdonlyBaseType checks that a replaced primary
// becomes a read-only REPLICA, whatever its base type is. If active reparents
// are disabled, it goes back to its base type, and MySQL is left alone.
func TestBackupOfReplacedPrimaryWithRdonlyBaseType(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		disableActiveReparents bool
		wantType               topodatapb.TabletType
		wantSuperReadOnly      bool
	}{
		{name: "active reparents enabled", wantType: topodatapb.TabletType_REPLICA, wantSuperReadOnly: true},
		{name: "active reparents disabled", disableActiveReparents: true, wantType: topodatapb.TabletType_RDONLY},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, tm, fake, _, _ := newBackupTest(t, topodatapb.TabletType_PRIMARY)
			tm.baseTabletType = topodatapb.TabletType_RDONLY
			previous := mysqlctl.DisableActiveReparents
			mysqlctl.DisableActiveReparents = tc.disableActiveReparents
			t.Cleanup(func() { mysqlctl.DisableActiveReparents = previous })

			backupReplacedPrimary(t, ctx, tm)
			assert.Equal(t, tc.wantType, tm.Tablet().Type)
			assert.Equal(t, tc.wantSuperReadOnly, fake.SuperReadOnly.Load())
			assert.False(t, fake.Replicating)
		})
	}
}

// TestBackupOfReplacedPrimaryReportsWhatItCannotDo checks that the backup log
// names the new primary, and says so when a replaced primary stays writable
// because the server has no super_read_only, and when it can't find the new
// primary to replicate from.
func TestBackupOfReplacedPrimaryReportsWhatItCannotDo(t *testing.T) {
	ctx, tm, fake, _, _ := newBackupTest(t, topodatapb.TabletType_PRIMARY)
	fake.SetSuperReadOnlyError = sqlerror.NewSQLError(sqlerror.ERUnknownSystemVariable, sqlerror.SSUnknownSQLState, "unknown variable")

	// The new primary has no tablet record.
	log := backupReplacedPrimary(t, ctx, tm)
	assert.Equal(t, topodatapb.TabletType_REPLICA, tm.Tablet().Type)
	assert.Regexp(t, `does not become PRIMARY again.*primary_tablet.*cell1-0000000002`, log)
	assert.Contains(t, log, "stays writable")
	assert.Contains(t, log, "Not setting the replication source")
}

// TestBackupReportsReplacedPrimaryThatDoesNotReplicate checks that Backup returns
// an error if a replaced primary can't replicate from the new one because it has
// an errant GTID. For a replica, it only logs the error.
func TestBackupReportsReplacedPrimaryThatDoesNotReplicate(t *testing.T) {
	for _, tc := range []struct {
		name       string
		tabletType topodatapb.TabletType
		wantErr    bool
	}{
		{name: "replaced primary", tabletType: topodatapb.TabletType_PRIMARY, wantErr: true},
		{name: "replica", tabletType: topodatapb.TabletType_REPLICA},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, tm, fake, _, _ := newBackupTest(t, tc.tabletType)
			tm.tmc = newFakeTMClient()
			errant, err := replication.ParsePosition(gtidFlavor, gtidPosition+",8bc65c84-3fe4-11ed-a912-257f0fcdd6c9:1")
			require.NoError(t, err)
			fake.CurrentRelayLogPosition = errant
			handle := useFakeBackupStorage(t)
			mysqlctl.BackupRestoreEngineMap[primaryDrainEngine] = &duringBackupEngine{
				FakeBackupEngine: mysqlctl.BackupRestoreEngineMap[primaryDrainEngine].(*mysqlctl.FakeBackupEngine),
				during: func() {
					newPrimary := tm.Tablet()
					newPrimary.Alias = &topodatapb.TabletAlias{Cell: "cell1", Uid: 2}
					newPrimary.Type = topodatapb.TabletType_PRIMARY
					require.NoError(t, tm.TopoServer.CreateTablet(ctx, newPrimary))
					updatePrimaryInfoInShardRecord(ctx, t, tm, newPrimary.Alias, time.Now())
				},
			}

			logger := logutil.NewMemoryLogger()
			err = tm.Backup(ctx, logger, &tabletmanagerdatapb.BackupRequest{AllowPrimary: true, BackupEngine: new(primaryDrainEngine)})
			if tc.wantErr {
				require.ErrorContains(t, err, "backup completed, but")
				require.ErrorContains(t, err, "Errant GTID detected")
			} else {
				require.NoError(t, err)
			}
			assert.Contains(t, logger.String(), "Errant GTID detected")
			assert.Len(t, handle.EndBackupCalls, 1)
			assert.Equal(t, topodatapb.TabletType_REPLICA, tm.Tablet().Type)
			assert.Empty(t, fake.CurrentSourceHost)
		})
	}
}

// TestBackupOfReplicaRestoresReplication checks that a backup keeps the type of
// a replica and repoints it to the shard primary without starting replication
// that was stopped. It turns replica semi-sync back on for a REPLICA, also while
// the tablet record still says BACKUP. A durability policy that became invalid
// during the backup doesn't fail it.
func TestBackupOfReplicaRestoresReplication(t *testing.T) {
	for _, tc := range []struct {
		name           string
		tabletType     topodatapb.TabletType
		publishPending bool
		invalidPolicy  bool
		wantSemiSync   bool
	}{
		{name: "REPLICA, change from BACKUP not published", tabletType: topodatapb.TabletType_REPLICA, publishPending: true, wantSemiSync: true},
		{name: "RDONLY", tabletType: topodatapb.TabletType_RDONLY},
		{name: "durability policy becomes invalid", tabletType: topodatapb.TabletType_REPLICA, invalidPolicy: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, tm, fake, _, _ := newBackupTest(t, topodatapb.TabletType_REPLICA)
			require.NoError(t, tm.tmState.ChangeTabletType(ctx, tc.tabletType, DBActionNone))
			tm.tmc = newFakeTMClient()
			tm2 := newTestTM(t, tm.TopoServer, 2, "ks", "0", nil)
			t.Cleanup(tm2.Stop)
			require.NoError(t, tm2.tmState.ChangeTabletType(ctx, topodatapb.TabletType_PRIMARY, DBActionNone))
			ti, err := tm.TopoServer.GetTablet(ctx, tm2.Tablet().Alias)
			require.NoError(t, err)
			require.NoError(t, checkShardRecord(ctx, t, tm.TopoServer, ti.Alias, ti.PrimaryTermStartTime))
			fake.Replicating, fake.IOThreadRunning = false, false
			source := netutil.JoinHostPort(ti.MysqlHostname, ti.MysqlPort)
			fake.SetReplicationSourceInputs = []string{source}
			fake.ExpectedExecuteSuperQueryList = []string{"FAKE SET SOURCE", "START REPLICA"}
			useFakeBackupStorage(t)
			mysqlctl.BackupRestoreEngineMap[primaryDrainEngine] = &duringBackupEngine{
				FakeBackupEngine: mysqlctl.BackupRestoreEngineMap[primaryDrainEngine].(*mysqlctl.FakeBackupEngine),
				during: func() {
					assert.False(t, fake.SemiSyncReplicaEnabled)
					if tc.publishPending {
						// While a failed publish waits to be retried, the tablet record
						// keeps its earlier type.
						tm.tmState.mu.Lock()
						tm.tmState.isPublishing = true
						tm.tmState.mu.Unlock()
					}
					if tc.invalidPolicy {
						reparenttestutil.SetKeyspaceDurability(ctx, t, tm.TopoServer, "ks", "unknown-policy")
					}
				},
			}

			require.NoError(t, tm.Backup(ctx, logutil.NewMemoryLogger(), &tabletmanagerdatapb.BackupRequest{BackupEngine: new(primaryDrainEngine)}))
			assert.Equal(t, tc.tabletType, tm.Tablet().Type)
			assert.False(t, fake.SuperReadOnly.Load())
			assert.False(t, fake.Replicating)
			repointed := netutil.JoinHostPort(fake.CurrentSourceHost, fake.CurrentSourcePort) == source
			assert.Equal(t, !tc.invalidPolicy, repointed)
			assert.Equal(t, tc.wantSemiSync, fake.SemiSyncReplicaEnabled)
		})
	}
}
