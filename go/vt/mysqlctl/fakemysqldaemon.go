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

package mysqlctl

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/fakesqldb"
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/dbconfigs"
	"vitess.io/vitess/go/vt/dbconnpool"
	"vitess.io/vitess/go/vt/mysqlctl/tmutils"

	mysqlctlpb "vitess.io/vitess/go/vt/proto/mysqlctl"
	querypb "vitess.io/vitess/go/vt/proto/query"
	replicationdatapb "vitess.io/vitess/go/vt/proto/replicationdata"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
)

// FakeMysqlDaemon implements MysqlDaemon and allows the user to fake
// everything.
type FakeMysqlDaemon struct {
	mu sync.Mutex
	// db is the fake SQL DB we may use for some queries.
	db *fakesqldb.DB

	// appPool is set if db is set.
	appPool *dbconnpool.ConnectionPool

	// Running is used by Start / Shutdown.
	Running bool

	// StartupTime is used to simulate mysqlds that take some time to
	// respond to a "start" command. It is used by Start.
	StartupTime time.Duration

	// ShutdownTime is used to simulate mysqlds that take some time
	// to respond to a "stop" request (i.e. a wedged systemd unit).
	// It is used by Shutdown.
	ShutdownTime time.Duration

	// StartAfterExitTime is used to simulate mysqlds that take some time to
	// disappear after shutting themselves down before restarting.
	StartAfterExitTime time.Duration

	// StartAfterExitError is used by StartAfterExit.
	StartAfterExitError error

	// StartAfterExitCalls tracks how many times StartAfterExit was called.
	StartAfterExitCalls int

	// MysqlPort will be returned by GetMysqlPort(). Set to -1 to
	// return an error.
	MysqlPort atomic.Int32

	// ServerUUID is the server's UUID.
	ServerUUID string

	// Replicating is updated when calling StartReplication /
	// StopReplication (it is not used at all when calling
	// ReplicationStatus, it is the test owner responsibility
	// to have these two match)
	Replicating bool

	// IOThreadRunning is always true except in one testcase where
	// we want to test error handling during SetReplicationSource.
	IOThreadRunning bool

	// CurrentPrimaryPosition is returned by PrimaryPosition
	// and ReplicationStatus.
	CurrentPrimaryPosition replication.Position

	// PrimaryPositionError is used by PrimaryPosition.
	PrimaryPositionError error

	// CurrentRelayLogPosition is returned by ReplicationStatus.
	CurrentRelayLogPosition replication.Position

	// CurrentSourceFilePosition is used to determine the executed
	// file based positioning of the replication source.
	CurrentSourceFilePosition replication.Position

	// ReplicationStatusError is used by ReplicationStatus.
	ReplicationStatusError error

	// StartReplicationError is used by StartReplication.
	StartReplicationError error

	// PromoteLag is the time for which Promote will stall.
	PromoteLag time.Duration

	// PrimaryStatusError is used by PrimaryStatus.
	PrimaryStatusError error

	// GlobalStatusVars is used by GetGlobalStatusVars.
	GlobalStatusVars map[string]string

	// CurrentSourceHost is returned by ReplicationStatus.
	CurrentSourceHost string

	// CurrentSourcePort is returned by ReplicationStatus.
	CurrentSourcePort int32

	// ReplicationLagSeconds is returned by ReplicationStatus.
	ReplicationLagSeconds uint32

	// ReadOnly is the current value of the flag.
	ReadOnly bool

	// SuperReadOnly is the current value of the flag.
	SuperReadOnly atomic.Bool

	// SetSuperReadOnlyError is used by SetSuperReadOnly.
	SetSuperReadOnlyError error

	// OfflineMode is the current value of offline_mode.
	OfflineMode atomic.Bool

	// SetOfflineModeError is returned by SetOfflineMode, if set.
	SetOfflineModeError error

	// SetSuperReadOnlyLockWaitTimeout records the lockWaitTimeout passed to the
	// most recent SetSuperReadOnly call.
	SetSuperReadOnlyLockWaitTimeout time.Duration

	// ExecuteSuperQueryListCallback is called at the start of ExecuteSuperQueryList
	// before any queries are executed, if set.
	ExecuteSuperQueryListCallback func()

	// SetReplicationPositionPos is matched against the input of
	// SetReplicationPosition. If it doesn't match, SetReplicationPosition
	// will return an error.
	SetReplicationPositionPos replication.Position

	// GTIDPurged is returned by GetGTIDPurged.
	GTIDPurged replication.Position

	// StartReplicationUntilAfterPos is matched against the input.
	StartReplicationUntilAfterPos replication.Position

	// SetReplicationSourceInputs are matched against the input of
	// SetReplicationSource (as "%v:%v"). If all of them don't
	// match, SetReplicationSource will return an error.
	SetReplicationSourceInputs []string

	// SetReplicationSourceError is used by SetReplicationSource.
	SetReplicationSourceError error

	// SetReplicationSourceFunc overrides SetReplicationSource when it is set.
	SetReplicationSourceFunc func(ctx context.Context, host string, port int32, heartbeatInterval float64, stopReplicationBefore bool, startReplicationAfter bool) error

	// StopReplicationError error is used by StopReplication.
	StopReplicationError error

	// WaitPrimaryPositions is checked by WaitSourcePos, if the value
	// is found in it, then the function returns nil, else the
	// function returns an error.
	WaitPrimaryPositions []replication.Position

	// PromoteResult is returned by Promote.
	PromoteResult replication.Position

	// PromoteError is used by Promote.
	PromoteError error

	// SchemaFunc provides the return value for GetSchema.
	// If not defined, the "Schema" field will be used instead, see
	// below.
	SchemaFunc func() (*tabletmanagerdatapb.SchemaDefinition, error)

	// Schema will be returned by GetSchema. If nil we'll
	// return an error.
	Schema *tabletmanagerdatapb.SchemaDefinition

	// PreflightSchemaChangeResult will be returned by
	// PreflightSchemaChange. If nil we'll return an error.
	PreflightSchemaChangeResult []*tabletmanagerdatapb.SchemaChangeResult

	// ApplySchemaChangeResult will be returned by ApplySchemaChange.
	// If nil we'll return an error.
	ApplySchemaChangeResult *tabletmanagerdatapb.SchemaChangeResult

	// ExpectedExecuteSuperQueryList is what we expect
	// ExecuteSuperQueryList to be called with. If it doesn't
	// match, ExecuteSuperQueryList will return an error.
	// Note each string is just a substring if it begins with SUB,
	// so we support partial queries (useful when queries contain
	// data fields like timestamps).
	ExpectedExecuteSuperQueryList []string

	// ExpectedExecuteSuperQueryCurrent is the current index of the
	// queries we expect.
	ExpectedExecuteSuperQueryCurrent int

	// ExecuteSuperQueryErrorMap maps query strings to errors. When a query
	// matches a key in this map, the corresponding error is returned immediately,
	// bypassing the normal ExpectedExecuteSuperQueryList validation. Useful for
	// simulating errors on specific queries without consuming from the expected list.
	ExecuteSuperQueryErrorMap map[string]error

	// FetchSuperQueryResults is used by FetchSuperQuery.
	FetchSuperQueryMap map[string]*sqltypes.Result

	// FetchSuperQueryCallback is an optional callback for dynamic query handling.
	// If set, it takes precedence over FetchSuperQueryMap.
	FetchSuperQueryCallback func(query string) (*sqltypes.Result, error)

	// SemiSyncPrimaryEnabled represents the state of rpl_semi_sync_source_enabled.
	SemiSyncPrimaryEnabled bool
	// SemiSyncReplicaEnabled represents the state of rpl_semi_sync_replica_enabled.
	SemiSyncReplicaEnabled bool
	// RestartReplicationReceiverError is used by RestartReplicationReceiver.
	RestartReplicationReceiverError error
	// ReadSemiSyncEnabledError is returned by ReadSemiSyncEnabled. While it
	// is set, SemiSyncEnabled reports semi-sync as disabled, as Mysqld does.
	ReadSemiSyncEnabledError error

	// SetSemiSyncEnabledFunc, if set, is called by SetSemiSyncEnabled, which
	// returns its error without changing the settings.
	SetSemiSyncEnabledFunc func(primary, replica bool) error

	// FullStatusData is returned by CollectFullStatusData.
	FullStatusData *replicationdatapb.FullStatus

	// GroupReplication is returned by GroupReplicationStatus. StartGroupReplication,
	// StopGroupReplication and SetGroupReplicationPrimary update it.
	GroupReplication *replicationdatapb.GroupReplicationStatus

	// GroupReplicationApplier is returned by GroupReplicationApplierStatus; nil reports a server
	// without the Group Replication plugin. GroupReplicationApplierError is returned instead, if
	// set.
	GroupReplicationApplier      *mysql.GroupReplicationApplierStatus
	GroupReplicationApplierError error

	// GroupReplicationConfig is the last configuration passed to ConfigureGroupReplication.
	GroupReplicationConfig mysql.GroupReplicationConfig

	// SetGroupReplicationMemberWeightCalls counts the calls of SetGroupReplicationMemberWeight.
	SetGroupReplicationMemberWeightCalls int

	// GroupReplicationBootstrapped is set when StartGroupReplication bootstrapped a group.
	GroupReplicationBootstrapped bool

	// SuperReadOnlyActionDisabled is whether the member action mysql_disable_super_read_only_if_primary
	// is disabled in the member's configuration (its group's while it is in one). MySQL enables it by
	// default. Like Mysqld, ConfigureGroupReplication disables it; DisableGroupReplicationSuperReadOnlyAction
	// disables it on a writable member. Every primary election that elects this member ends with
	// super_read_only set, and cleared again only if the action is enabled.
	SuperReadOnlyActionDisabled bool
	// SuperReadOnlyActionLocalDisables and SuperReadOnlyActionOnlineDisables count the disables of the
	// action by ConfigureGroupReplication and by DisableGroupReplicationSuperReadOnlyAction.
	SuperReadOnlyActionLocalDisables  int
	SuperReadOnlyActionOnlineDisables int
	// SuperReadOnlyActionEnabledAtStart records, for each StartGroupReplication, whether the action
	// was enabled in the member's configuration when the START began.
	SuperReadOnlyActionEnabledAtStart []bool
	// HoldGroupPrimaryElection keeps a primary election that elects this member running
	// (GroupReplication.PrimaryElectionInProgress) until EndGroupPrimaryElection, as under
	// BEFORE_ON_PRIMARY_FAILOVER while the new primary applies its backlog; otherwise the election ends
	// at once.
	HoldGroupPrimaryElection bool
	// memberActionsVersion is the version of the member actions configuration.
	memberActionsVersion int64

	// GroupReplicationError is returned by the group replication methods, if set.
	GroupReplicationError error

	// StartGroupReplicationError is returned by StartGroupReplication, if set.
	StartGroupReplicationError error

	// StartGroupReplicationHook, if set, is called at the start of StartGroupReplication, before
	// the fake changes anything, for example to block a START GROUP_REPLICATION while it runs.
	StartGroupReplicationHook func(bootstrap bool)

	// StartGroupReplicationFunc, if set, replaces what StartGroupReplication does after its hook
	// and its checks of the errors above: the test sets the status the start ends with, for
	// example a group of its own, and its error.
	StartGroupReplicationFunc func(bootstrap bool) error

	// ApplyGroupReplicationRelayLogCalls counts the calls to ApplyGroupReplicationRelayLog, which
	// adds GroupReplication.ReceivedTransactionSet to CurrentPrimaryPosition, like MySQL's applier
	// applying the relay log of a member out of its group, unless ApplyGroupReplicationRelayLogError
	// is set, which it returns instead.
	ApplyGroupReplicationRelayLogCalls int
	ApplyGroupReplicationRelayLogError error
	// ApplyGroupReplicationRelayLogBlocks makes ApplyGroupReplicationRelayLog wait until its context
	// ends and return its error, like an applier that cannot apply the relay log.
	ApplyGroupReplicationRelayLogBlocks bool

	// StopGroupReplicationHook, if set, is called at the start of StopGroupReplication, before the
	// fake changes anything, for example to observe the state MySQL leaves its group in.
	StopGroupReplicationHook func()

	// GroupReplicationFenceStatusHook, if set, is called after each read of
	// GroupReplicationFenceStatus, before it returns, for example to change MySQL's group between the
	// read and what the reader does with it.
	GroupReplicationFenceStatusHook func()

	// SetSuperReadOnlyHook, if set, is called at the start of SetSuperReadOnly, before the fake
	// changes anything, with the value being set.
	SetSuperReadOnlyHook func(on bool)

	// groupReplicationFenceStatusReads counts the calls to GroupReplicationFenceStatus.
	groupReplicationFenceStatusReads int
	// startRunning is set while StartGroupReplicationFunc runs, and closed when it returns.
	// GroupReplicationFenceStatus does not return the view id until then: MySQL holds it back for
	// about a second while a START forms or joins a group, and the fake holds it back for the whole
	// START, which is the worst case for its readers.
	startRunning chan struct{}

	// groupReplicationStatusHook is called after each read of the group replication status.
	groupReplicationStatusHook func()

	// ConfigureGroupReplicationErrors are returned by the next calls of
	// ConfigureGroupReplication, one per call.
	ConfigureGroupReplicationErrors []error

	// GroupReplicationStartCalls, GroupReplicationStopCalls and SetGroupReplicationPrimaryCalls
	// count the calls to the respective methods. Use GroupReplicationCalls to read them while
	// the daemon is in use.
	GroupReplicationStartCalls      int
	GroupReplicationStopCalls       int
	SetGroupReplicationPrimaryCalls int

	// GlobalReadLock is used to test if a lock has been acquired already or not
	GlobalReadLock bool

	// TimeoutHook is a func that can be called at the beginning of
	// any method to fake a timeout.
	// All a test needs to do is make it { return context.DeadlineExceeded }.
	TimeoutHook func() error

	// Version is the version that will be returned by GetVersionString.
	Version string
}

// NewFakeMysqlDaemon returns a FakeMysqlDaemon where mysqld appears
// to be running, based on a fakesqldb.DB.
// 'db' can be nil if the test doesn't use a database at all.
func NewFakeMysqlDaemon(db *fakesqldb.DB) *FakeMysqlDaemon {
	result := &FakeMysqlDaemon{
		db:              db,
		Running:         true,
		IOThreadRunning: true,
		Version:         "8.0.32",
	}
	if db != nil {
		result.appPool = dbconnpool.NewConnectionPool("AppConnPool", nil, 5, time.Minute, 0, 0)
		result.appPool.Open(dbconfigs.New(db.ConnParams()))
	}
	return result
}

// DB returns the fakesqldb.DB object.
func (fmd *FakeMysqlDaemon) DB() *fakesqldb.DB {
	return fmd.db
}

// Start is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) Start(ctx context.Context, cnf *Mycnf, mysqldArgs ...string) error {
	if fmd.Running {
		return errors.New("fake mysql daemon already running")
	}

	if fmd.StartupTime > 0 {
		select {
		case <-time.After(fmd.StartupTime):
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	fmd.Running = true
	return nil
}

// Shutdown is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) Shutdown(ctx context.Context, cnf *Mycnf, waitForMysqld bool, mysqlShutdownTimeout time.Duration) error {
	if !fmd.Running {
		return errors.New("fake mysql daemon not running")
	}

	if fmd.ShutdownTime > 0 {
		select {
		case <-time.After(fmd.ShutdownTime):
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	fmd.Running = false
	return nil
}

// RunMysqlUpgrade is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) RunMysqlUpgrade(ctx context.Context) error {
	return nil
}

// ApplyBinlogFile is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) ApplyBinlogFile(ctx context.Context, req *mysqlctlpb.ApplyBinlogFileRequest) error {
	return nil
}

// ReadBinlogFilesTimestamps is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) ReadBinlogFilesTimestamps(ctx context.Context, req *mysqlctlpb.ReadBinlogFilesTimestampsRequest) (*mysqlctlpb.ReadBinlogFilesTimestampsResponse, error) {
	return nil, nil
}

// ReinitConfig is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) ReinitConfig(ctx context.Context, cnf *Mycnf) error {
	return nil
}

// RefreshConfig is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) RefreshConfig(ctx context.Context, cnf *Mycnf) error {
	return nil
}

// Wait is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) Wait(ctx context.Context, cnf *Mycnf) error {
	return nil
}

// StartAfterExit simulates waiting for mysqld to exit and then restarting it.
func (fmd *FakeMysqlDaemon) StartAfterExit(ctx context.Context, cnf *Mycnf) error {
	fmd.mu.Lock()
	fmd.StartAfterExitCalls++
	fmd.mu.Unlock()

	if fmd.StartAfterExitTime > 0 {
		select {
		case <-time.After(fmd.StartAfterExitTime):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if fmd.StartAfterExitError != nil {
		return fmd.StartAfterExitError
	}
	fmd.Running = true
	return nil
}

func (fmd *FakeMysqlDaemon) WaitForDBAGrants(ctx context.Context, waitTime time.Duration) (err error) {
	return nil
}

// GetMysqlPort is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) GetMysqlPort(ctx context.Context) (int32, error) {
	if fmd.MysqlPort.Load() == -1 {
		return 0, errors.New("FakeMysqlDaemon.GetMysqlPort returns an error")
	}
	return fmd.MysqlPort.Load(), nil
}

// GetServerUUID is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) GetServerUUID(ctx context.Context) (string, error) {
	if fmd.ServerUUID != "" {
		return fmd.ServerUUID, nil
	}
	return "00000000-0000-0000-0000-000000000000", nil
}

// ReplicationStatus is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) ReplicationStatus(ctx context.Context) (replication.ReplicationStatus, error) {
	if fmd.ReplicationStatusError != nil {
		return replication.ReplicationStatus{}, fmd.ReplicationStatusError
	}
	fmd.mu.Lock()
	defer fmd.mu.Unlock()
	return replication.ReplicationStatus{
		Position:                               fmd.CurrentPrimaryPosition,
		FilePosition:                           fmd.CurrentSourceFilePosition,
		RelayLogPosition:                       fmd.CurrentRelayLogPosition,
		RelayLogSourceBinlogEquivalentPosition: fmd.CurrentSourceFilePosition,
		ReplicationLagSeconds:                  fmd.ReplicationLagSeconds,
		// Implemented as AND to avoid changing all tests that were
		// previously using Replicating = false.
		IOState:    replication.ReplicationStatusToState(strconv.FormatBool(fmd.Replicating && fmd.IOThreadRunning)),
		SQLState:   replication.ReplicationStatusToState(strconv.FormatBool(fmd.Replicating)),
		SourceHost: fmd.CurrentSourceHost,
		SourcePort: fmd.CurrentSourcePort,
	}, nil
}

// PrimaryStatus is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) PrimaryStatus(ctx context.Context) (replication.PrimaryStatus, error) {
	fmd.mu.Lock()
	defer fmd.mu.Unlock()
	if fmd.PrimaryStatusError != nil {
		return replication.PrimaryStatus{}, fmd.PrimaryStatusError
	}
	serverUUID, _ := fmd.GetServerUUID(ctx)
	return replication.PrimaryStatus{
		Position:     fmd.CurrentPrimaryPosition,
		FilePosition: fmd.CurrentSourceFilePosition,
		ServerUUID:   serverUUID,
	}, nil
}

// CollectFullStatusData is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) CollectFullStatusData(context.Context) (*replicationdatapb.FullStatus, error) {
	return fmd.FullStatusData.CloneVT(), nil
}

// GetGTIDPurged is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) GetGTIDPurged(ctx context.Context) (replication.Position, error) {
	return fmd.GTIDPurged, nil
}

// ResetReplication is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) ResetReplication(ctx context.Context) error {
	return fmd.ExecuteSuperQueryList(ctx, []string{
		"FAKE RESET ALL REPLICATION",
	})
}

// ResetReplicationParameters is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) ResetReplicationParameters(ctx context.Context) error {
	return fmd.ExecuteSuperQueryList(ctx, []string{
		"FAKE RESET REPLICA ALL",
	})
}

// GetGTIDMode is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) GetGTIDMode(ctx context.Context) (gtidMode string, err error) {
	return "ON", fmd.ExecuteSuperQueryList(ctx, []string{
		"FAKE select @@global",
	})
}

// FlushBinaryLogs is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) FlushBinaryLogs(ctx context.Context) (err error) {
	return fmd.ExecuteSuperQueryList(ctx, []string{
		"FAKE FLUSH BINARY LOGS",
	})
}

// GetBinaryLogs is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) GetBinaryLogs(ctx context.Context) (binaryLogs []string, err error) {
	return []string{}, fmd.ExecuteSuperQueryList(ctx, []string{
		"FAKE SHOW BINARY LOGS",
	})
}

// GetPreviousGTIDs is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) GetPreviousGTIDs(ctx context.Context, binlog string) (previousGtids string, err error) {
	return "", fmd.ExecuteSuperQueryList(ctx, []string{
		fmt.Sprintf("FAKE SHOW BINLOG EVENTS IN '%s' LIMIT 2", binlog),
	})
}

// PrimaryPosition is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) PrimaryPosition(ctx context.Context) (replication.Position, error) {
	if fmd.PrimaryPositionError != nil {
		return replication.Position{}, fmd.PrimaryPositionError
	}
	return fmd.GetPrimaryPositionLocked(), nil
}

// GetPrimaryPositionLocked gets the primary position while holding the lock.
func (fmd *FakeMysqlDaemon) GetPrimaryPositionLocked() replication.Position {
	fmd.mu.Lock()
	defer fmd.mu.Unlock()
	return fmd.CurrentPrimaryPosition
}

// SetPrimaryPositionLocked is thread-safe.
func (fmd *FakeMysqlDaemon) SetPrimaryPositionLocked(pos replication.Position) {
	fmd.mu.Lock()
	defer fmd.mu.Unlock()
	fmd.CurrentPrimaryPosition = pos
}

// IsReadOnly is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) IsReadOnly(ctx context.Context) (bool, error) {
	fmd.mu.Lock()
	defer fmd.mu.Unlock()
	return fmd.ReadOnly, nil
}

// IsSuperReadOnly is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) IsSuperReadOnly(ctx context.Context) (bool, error) {
	return fmd.SuperReadOnly.Load(), nil
}

// SetReadOnly is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) SetReadOnly(ctx context.Context, on bool) error {
	fmd.mu.Lock()
	defer fmd.mu.Unlock()
	fmd.ReadOnly = on
	return nil
}

// SetSuperReadOnly is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) SetSuperReadOnly(ctx context.Context, on bool, opts ...SetSuperReadOnlyOption) (ResetSuperReadOnlyFunc, error) {
	var options setSuperReadOnlyOptions
	for _, opt := range opts {
		opt(&options)
	}
	if fmd.SetSuperReadOnlyHook != nil {
		fmd.SetSuperReadOnlyHook(on)
	}
	fmd.mu.Lock()
	defer fmd.mu.Unlock()
	fmd.SetSuperReadOnlyLockWaitTimeout = options.lockWaitTimeout
	if fmd.SetSuperReadOnlyError != nil {
		return nil, fmd.SetSuperReadOnlyError
	}
	prev := fmd.SuperReadOnly.Load()
	prevReadOnly := fmd.ReadOnly
	fmd.SuperReadOnly.Store(on)
	// In real MySQL, enabling super_read_only implies read_only = ON,
	// but disabling super_read_only does not change read_only.
	if on {
		fmd.ReadOnly = true
	}
	if prev == on {
		return nil, nil
	}
	return func() error {
		fmd.mu.Lock()
		defer fmd.mu.Unlock()
		fmd.SuperReadOnly.Store(prev)
		fmd.ReadOnly = prevReadOnly
		return nil
	}, nil
}

// GetGlobalStatusVars is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) GetGlobalStatusVars(ctx context.Context, variables []string) (map[string]string, error) {
	return fmd.GlobalStatusVars, nil
}

// StartReplication is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) StartReplication(ctx context.Context, hookExtraEnv map[string]string) error {
	if fmd.StartReplicationError != nil {
		return fmd.StartReplicationError
	}
	return fmd.ExecuteSuperQueryList(ctx, []string{
		"START REPLICA",
	})
}

// RestartReplication is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) RestartReplication(ctx context.Context, hookExtraEnv map[string]string) error {
	return fmd.ExecuteSuperQueryList(ctx, []string{
		"STOP REPLICA",
		"RESET REPLICA",
		"START REPLICA",
	})
}

// StartReplicationUntilAfter is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) StartReplicationUntilAfter(ctx context.Context, pos replication.Position) error {
	if !reflect.DeepEqual(fmd.StartReplicationUntilAfterPos, pos) {
		return fmt.Errorf("wrong pos for StartReplicationUntilAfter: expected %v got %v", fmd.SetReplicationPositionPos, pos)
	}

	return fmd.ExecuteSuperQueryList(ctx, []string{
		"START REPLICA UNTIL AFTER",
	})
}

// StopReplication is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) StopReplication(ctx context.Context, hookExtraEnv map[string]string) error {
	if fmd.StopReplicationError != nil {
		return fmd.StopReplicationError
	}
	return fmd.ExecuteSuperQueryList(ctx, []string{
		"STOP REPLICA",
	})
}

// StopIOThread is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) StopIOThread(ctx context.Context) error {
	return fmd.ExecuteSuperQueryList(ctx, []string{
		"STOP REPLICA IO_THREAD",
	})
}

// RestartReplicationReceiver is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) RestartReplicationReceiver(ctx context.Context, hookExtraEnv map[string]string) error {
	if fmd.RestartReplicationReceiverError != nil {
		return fmd.RestartReplicationReceiverError
	}
	return fmd.ExecuteSuperQueryList(ctx, []string{
		"STOP REPLICA IO_THREAD",
		"START REPLICA IO_THREAD",
	})
}

// SetReplicationPosition is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) SetReplicationPosition(ctx context.Context, pos replication.Position) error {
	if !reflect.DeepEqual(fmd.SetReplicationPositionPos, pos) {
		return fmt.Errorf("wrong pos for SetReplicationPosition: expected %v got %v", fmd.SetReplicationPositionPos, pos)
	}
	return fmd.ExecuteSuperQueryList(ctx, []string{
		"FAKE RESET BINARY LOGS AND GTIDS",
		"FAKE SET GLOBAL gtid_purged",
	})
}

// SetReplicationSource is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) SetReplicationSource(ctx context.Context, host string, port int32, heartbeatInterval float64, stopReplicationBefore bool, startReplicationAfter bool) error {
	if fmd.SetReplicationSourceFunc != nil {
		return fmd.SetReplicationSourceFunc(ctx, host, port, heartbeatInterval, stopReplicationBefore, startReplicationAfter)
	}

	input := fmt.Sprintf("%v:%v", host, port)
	found := false
	for _, sourceInput := range fmd.SetReplicationSourceInputs {
		if sourceInput == input {
			found = true
		}
	}
	if !found {
		return fmt.Errorf("wrong input for SetReplicationSourceCommands: expected a value in %v got %v", fmd.SetReplicationSourceInputs, input)
	}
	if fmd.SetReplicationSourceError != nil {
		return fmd.SetReplicationSourceError
	}
	cmds := []string{}
	if stopReplicationBefore {
		cmds = append(cmds, "STOP REPLICA")
	}
	cmds = append(cmds, "FAKE SET SOURCE")
	if startReplicationAfter {
		cmds = append(cmds, "START REPLICA")
	}
	fmd.CurrentSourceHost = host
	fmd.CurrentSourcePort = port
	return fmd.ExecuteSuperQueryList(ctx, cmds)
}

// WaitForReparentJournal is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) WaitForReparentJournal(ctx context.Context, timeCreatedNS int64) error {
	return nil
}

// WaitSourcePos is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) WaitSourcePos(_ context.Context, pos replication.Position) error {
	if fmd.TimeoutHook != nil {
		return fmd.TimeoutHook()
	}
	for _, position := range fmd.WaitPrimaryPositions {
		if reflect.DeepEqual(position, pos) {
			return nil
		}
	}
	return fmt.Errorf("wrong input for WaitSourcePos: expected a value in %v got %v", fmd.WaitPrimaryPositions, pos)
}

// CatchupToGTID is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) CatchupToGTID(_ context.Context, pos replication.Position) error {
	return nil
}

// Promote is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) Promote(ctx context.Context, hookExtraEnv map[string]string) (replication.Position, error) {
	if fmd.PromoteLag > 0 {
		time.Sleep(fmd.PromoteLag)
	}
	if fmd.PromoteError != nil {
		return replication.Position{}, fmd.PromoteError
	}
	return fmd.PromoteResult, nil
}

// ExecuteSuperQuery is part of the MysqlDaemon interface
func (fmd *FakeMysqlDaemon) ExecuteSuperQuery(ctx context.Context, query string) error {
	return fmd.ExecuteSuperQueryList(ctx, []string{query})
}

// ExecuteSuperQueryListMulti is part of the MysqlDaemon interface. There is no
// connection here to allow a batch on, so an entry holding several statements is
// checked against the expected list as it was written.
func (fmd *FakeMysqlDaemon) ExecuteSuperQueryListMulti(ctx context.Context, queryList []string) error {
	return fmd.ExecuteSuperQueryList(ctx, queryList)
}

// ExecuteSuperQueryListTainted is part of the MysqlDaemon interface. The fake
// has no pool to protect, so it shares the expectations of
// ExecuteSuperQueryList.
func (fmd *FakeMysqlDaemon) ExecuteSuperQueryListTainted(ctx context.Context, queryList []string) error {
	return fmd.ExecuteSuperQueryList(ctx, queryList)
}

// ExecuteSuperQueryList is part of the MysqlDaemon interface
func (fmd *FakeMysqlDaemon) ExecuteSuperQueryList(ctx context.Context, queryList []string) error {
	if fmd.ExecuteSuperQueryListCallback != nil {
		fmd.ExecuteSuperQueryListCallback()
	}
	for _, query := range queryList {
		// Return a specific error for this query if one is configured, bypassing
		// the normal expected-query validation.
		if fmd.ExecuteSuperQueryErrorMap != nil {
			if err, ok := fmd.ExecuteSuperQueryErrorMap[query]; ok {
				return err
			}
		}

		// test we still have a query to compare
		if fmd.ExpectedExecuteSuperQueryCurrent >= len(fmd.ExpectedExecuteSuperQueryList) {
			return fmt.Errorf("unexpected extra query in ExecuteSuperQueryList: %v", query)
		}

		// compare the query
		expected := fmd.ExpectedExecuteSuperQueryList[fmd.ExpectedExecuteSuperQueryCurrent]
		fmd.ExpectedExecuteSuperQueryCurrent++
		if strings.HasPrefix(expected, "SUB") {
			// Remove the SUB from the expected,
			// and truncate the query to length(expected).
			expected = expected[3:]
			if len(query) > len(expected) {
				query = query[:len(expected)]
			}
		}
		if expected != query {
			return fmt.Errorf("wrong query for ExecuteSuperQueryList: expected %v got %v", expected, query)
		}

		// Intercept some queries to update our status.
		switch query {
		case "START REPLICA":
			fmd.Replicating = true
		case "STOP REPLICA":
			fmd.Replicating = false
		}
	}
	return nil
}

// FetchSuperQuery returns the results from the map, if any.
func (fmd *FakeMysqlDaemon) FetchSuperQuery(ctx context.Context, query string) (*sqltypes.Result, error) {
	// If a callback is set, use it for dynamic handling
	if fmd.FetchSuperQueryCallback != nil {
		return fmd.FetchSuperQueryCallback(query)
	}

	if fmd.FetchSuperQueryMap == nil {
		return nil, fmt.Errorf("unexpected query: %v", query)
	}

	if qr, ok := fmd.FetchSuperQueryMap[query]; ok {
		return qr, nil
	}
	for k, qr := range fmd.FetchSuperQueryMap {
		if ok, _ := regexp.MatchString(k, query); ok {
			return qr, nil
		}
	}
	return nil, fmt.Errorf("unexpected query: %v", query)
}

// Close is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) Close() {
	if fmd.appPool != nil {
		fmd.appPool.Close()
	}
}

// CheckSuperQueryList returns an error if all the queries we expected
// haven't been seen.
func (fmd *FakeMysqlDaemon) CheckSuperQueryList() error {
	if fmd.ExpectedExecuteSuperQueryCurrent != len(fmd.ExpectedExecuteSuperQueryList) {
		return fmt.Errorf("SuperQueryList wasn't consumed, saw %v queries, was expecting %v", fmd.ExpectedExecuteSuperQueryCurrent, len(fmd.ExpectedExecuteSuperQueryList))
	}
	return nil
}

// GetSchema is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) GetSchema(ctx context.Context, dbName string, request *tabletmanagerdatapb.GetSchemaRequest) (*tabletmanagerdatapb.SchemaDefinition, error) {
	if fmd.SchemaFunc != nil {
		return fmd.SchemaFunc()
	}
	if fmd.Schema == nil {
		return nil, errors.New("no schema defined")
	}
	return tmutils.FilterTables(fmd.Schema, request.Tables, request.ExcludeTables, request.IncludeViews)
}

// GetColumns is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) GetColumns(ctx context.Context, dbName, table string) ([]*querypb.Field, []string, error) {
	return []*querypb.Field{}, []string{}, nil
}

// GetPrimaryKeyColumns is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) GetPrimaryKeyColumns(ctx context.Context, dbName, table string) ([]string, error) {
	return []string{}, nil
}

// GetPrimaryKeyEquivalentColumns is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) GetPrimaryKeyEquivalentColumns(ctx context.Context, dbName, table string) ([]string, string, error) {
	return []string{}, "", nil
}

// PreflightSchemaChange is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) PreflightSchemaChange(ctx context.Context, dbName string, changes []string) ([]*tabletmanagerdatapb.SchemaChangeResult, error) {
	if fmd.PreflightSchemaChangeResult == nil {
		return nil, errors.New("no preflight result defined")
	}
	return fmd.PreflightSchemaChangeResult, nil
}

// ApplySchemaChange is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) ApplySchemaChange(ctx context.Context, dbName string, change *tmutils.SchemaChange) (*tabletmanagerdatapb.SchemaChangeResult, error) {
	beforeSchema, err := fmd.SchemaFunc()
	if err != nil {
		return nil, err
	}

	dbaCon, err := fmd.GetDbaConnection(ctx)
	if err != nil {
		return nil, err
	}
	if err = fmd.db.HandleQuery(dbaCon.Conn, change.SQL, func(*sqltypes.Result) error { return nil }); err != nil {
		return nil, err
	}

	afterSchema, err := fmd.SchemaFunc()
	if err != nil {
		return nil, err
	}

	return &tabletmanagerdatapb.SchemaChangeResult{
		BeforeSchema: beforeSchema,
		AfterSchema:  afterSchema,
	}, nil
}

// GetAppConnection is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) GetAppConnection(ctx context.Context) (*dbconnpool.PooledDBConnection, error) {
	return fmd.appPool.Get(ctx)
}

// GetDbaConnection is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) GetDbaConnection(ctx context.Context) (*dbconnpool.DBConnection, error) {
	return dbconnpool.NewDBConnection(ctx, dbconfigs.New(fmd.db.ConnParams()))
}

// GetAllPrivsConnection is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) GetAllPrivsConnection(ctx context.Context) (*dbconnpool.DBConnection, error) {
	return dbconnpool.NewDBConnection(ctx, dbconfigs.New(fmd.db.ConnParams()))
}

// GetFilteredConnection is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) GetFilteredConnection(ctx context.Context) (*dbconnpool.DBConnection, error) {
	return dbconnpool.NewDBConnection(ctx, dbconfigs.New(fmd.db.ConnParams()))
}

// SetSemiSyncEnabled is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) SetSemiSyncEnabled(ctx context.Context, primary, replica bool) error {
	if fmd.SetSemiSyncEnabledFunc != nil {
		if err := fmd.SetSemiSyncEnabledFunc(primary, replica); err != nil {
			return err
		}
	}
	fmd.SemiSyncPrimaryEnabled = primary
	fmd.SemiSyncReplicaEnabled = replica
	return nil
}

// SemiSyncEnabled is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) SemiSyncEnabled(ctx context.Context) (primary, replica bool) {
	primary, replica, _ = fmd.ReadSemiSyncEnabled(ctx)
	return primary, replica
}

// ReadSemiSyncEnabled is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) ReadSemiSyncEnabled(ctx context.Context) (primary, replica bool, err error) {
	if fmd.ReadSemiSyncEnabledError != nil {
		return false, false, fmd.ReadSemiSyncEnabledError
	}
	return fmd.SemiSyncPrimaryEnabled, fmd.SemiSyncReplicaEnabled, nil
}

// SemiSyncStatus is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) SemiSyncStatus(ctx context.Context) (bool, bool) {
	// The fake assumes the status worked.
	if fmd.SemiSyncPrimaryEnabled {
		return true, false
	}
	return false, fmd.SemiSyncReplicaEnabled
}

// SemiSyncExtensionLoaded is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) SemiSyncExtensionLoaded(ctx context.Context) (mysql.SemiSyncType, error) {
	return mysql.SemiSyncTypeSource, nil
}

// SemiSyncReplicationStatus is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) SemiSyncReplicationStatus(ctx context.Context) (bool, error) {
	// The fake assumes the status worked.
	return fmd.SemiSyncReplicaEnabled, nil
}

// IsSemiSyncBlocked is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) IsSemiSyncBlocked(ctx context.Context) (bool, error) {
	return false, nil
}

// GetVersionString is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) GetVersionString(ctx context.Context) (string, error) {
	return fmd.Version, nil
}

func (fmd *FakeMysqlDaemon) HostMetrics(ctx context.Context, cnf *Mycnf) (*mysqlctlpb.HostMetricsResponse, error) {
	return &mysqlctlpb.HostMetricsResponse{
		Metrics: map[string]*mysqlctlpb.HostMetricsResponse_Metric{
			"loadavg": {
				Value: 1.0,
			},
			"datadir-used-ratio": {
				Value: 0.2,
			},
		},
	}, nil
}

// AcquireGlobalReadLock is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) AcquireGlobalReadLock(ctx context.Context) error {
	if fmd.GlobalReadLock {
		return errors.New("lock already acquired")
	}

	fmd.GlobalReadLock = true
	return nil
}

// ReleaseGlobalReadLock is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) ReleaseGlobalReadLock(ctx context.Context) error {
	if fmd.GlobalReadLock {
		fmd.GlobalReadLock = false
		return nil
	}

	return errors.New("no read locks acquired yet")
}

// GroupReplicationStatus is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) GroupReplicationStatus(ctx context.Context) (*replicationdatapb.GroupReplicationStatus, error) {
	fmd.mu.Lock()
	hook := fmd.groupReplicationStatusHook
	status, err := fmd.groupReplicationStatusLocked()
	fmd.mu.Unlock()
	if hook != nil {
		hook()
	}
	return status, err
}

func (fmd *FakeMysqlDaemon) groupReplicationStatusLocked() (*replicationdatapb.GroupReplicationStatus, error) {
	if fmd.GroupReplicationError != nil {
		return nil, fmd.GroupReplicationError
	}
	if fmd.GroupReplication == nil {
		return &replicationdatapb.GroupReplicationStatus{}, nil
	}
	status := fmd.GroupReplication.CloneVT()
	// Like MySQL's processlist, the status shows a START GROUP_REPLICATION for as long as it runs.
	status.StartInProgress = status.StartInProgress || fmd.startRunning != nil
	return status, nil
}

// errGroupReplicationCommandRunning is how MySQL refuses a START or STOP GROUP_REPLICATION while a
// START runs (errno 3663).
func errGroupReplicationCommandRunning(command string) error {
	return sqlerror.NewSQLErrorf(3663, "HY000", "The %s command encountered a failure. %s.", command, mysql.GroupReplicationCommandRunningMessage)
}

// SetGroupReplicationStatusHook sets a function that GroupReplicationStatus calls after each read
// of the status, for tests that need to know when a reader has read it; nil removes it.
func (fmd *FakeMysqlDaemon) SetGroupReplicationStatusHook(hook func()) {
	fmd.mu.Lock()
	defer fmd.mu.Unlock()
	fmd.groupReplicationStatusHook = hook
}

// GroupReplicationApplierStatus is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) GroupReplicationApplierStatus(ctx context.Context) (*mysql.GroupReplicationApplierStatus, error) {
	fmd.mu.Lock()
	defer fmd.mu.Unlock()
	if fmd.GroupReplicationApplierError != nil {
		return nil, fmd.GroupReplicationApplierError
	}
	if fmd.GroupReplicationApplier == nil {
		return &mysql.GroupReplicationApplierStatus{MemberState: mysql.GroupMemberStateOffline}, nil
	}
	status := *fmd.GroupReplicationApplier
	return &status, nil
}

// GroupReplicationFenceStatus is part of the MysqlDaemon interface. It returns the status that
// GroupReplicationStatus returns, and super_read_only. It does not return the view id while a START
// GROUP_REPLICATION runs (StartGroupReplicationFunc): it waits for it to return, or for ctx to end,
// which is the worst case of MySQL's (see startRunning). Without withView, it returns no view id.
func (fmd *FakeMysqlDaemon) GroupReplicationFenceStatus(ctx context.Context, withView bool) (*mysql.GroupReplicationFenceStatus, error) {
	fmd.mu.Lock()
	if running := fmd.startRunning; withView && running != nil {
		fmd.mu.Unlock()
		select {
		case <-running:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		fmd.mu.Lock()
	}
	fmd.groupReplicationFenceStatusReads++
	status, err := fmd.groupReplicationStatusLocked()
	var fs *mysql.GroupReplicationFenceStatus
	if err == nil {
		if !withView {
			status.ViewId = ""
		}
		fs = &mysql.GroupReplicationFenceStatus{Status: status, ViewKnown: withView, ServerUUID: fmd.serverUUIDLocked(), SuperReadOnly: fmd.SuperReadOnly.Load()}
	}
	hook := fmd.GroupReplicationFenceStatusHook
	fmd.mu.Unlock()
	if hook != nil {
		hook()
	}
	return fs, err
}

// GroupReplicationFenceStatusReads returns how many times GroupReplicationFenceStatus was called.
func (fmd *FakeMysqlDaemon) GroupReplicationFenceStatusReads() int {
	fmd.mu.Lock()
	defer fmd.mu.Unlock()
	return fmd.groupReplicationFenceStatusReads
}

// ConfigureGroupReplication is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) ConfigureGroupReplication(ctx context.Context, cfg mysql.GroupReplicationConfig) error {
	fmd.mu.Lock()
	defer fmd.mu.Unlock()
	if fmd.GroupReplicationError != nil {
		return fmd.GroupReplicationError
	}
	if fmd.startRunning != nil {
		// Like MySQL, the configuration cannot change while a START runs.
		return sqlerror.NewSQLError(3724, "HY000", "This option cannot be set while START or STOP GROUP_REPLICATION is ongoing.")
	}
	if len(fmd.ConfigureGroupReplicationErrors) > 0 {
		err := fmd.ConfigureGroupReplicationErrors[0]
		fmd.ConfigureGroupReplicationErrors = fmd.ConfigureGroupReplicationErrors[1:]
		return err
	}
	fmd.GroupReplicationConfig = cfg
	if !fmd.SuperReadOnlyActionDisabled {
		// Like Mysqld, before every START: a group that the member forms on its own uses its own
		// configuration.
		fmd.SuperReadOnlyActionDisabled = true
		fmd.SuperReadOnlyActionLocalDisables++
		fmd.memberActionsVersion++
	}
	if fmd.GroupReplication == nil {
		fmd.GroupReplication = &replicationdatapb.GroupReplicationStatus{MemberState: mysql.GroupMemberStateOffline}
	}
	fmd.GroupReplication.PluginActive = true
	fmd.GroupReplication.GroupName = cfg.GroupName
	fmd.GroupReplication.SinglePrimaryMode = true
	fmd.GroupReplication.MemberWeight = int32(cfg.MemberWeight)
	return nil
}

// StartGroupReplication is part of the MysqlDaemon interface. The member becomes ONLINE; with
// bootstrap it is the only member and the writable primary, otherwise it joins the members
// already in GroupReplication.Members as a read-only secondary.
func (fmd *FakeMysqlDaemon) StartGroupReplication(ctx context.Context, bootstrap bool) error {
	if fmd.StartGroupReplicationHook != nil {
		fmd.StartGroupReplicationHook(bootstrap)
	}
	fmd.mu.Lock()
	defer fmd.mu.Unlock()
	fmd.GroupReplicationStartCalls++
	if fmd.GroupReplicationError != nil {
		return fmd.GroupReplicationError
	}
	if fmd.StartGroupReplicationError != nil {
		return fmd.StartGroupReplicationError
	}
	if fmd.GroupReplication == nil || !fmd.GroupReplication.PluginActive {
		return errors.New("group replication plugin is not loaded")
	}
	if fmd.startRunning != nil {
		return errGroupReplicationCommandRunning("START GROUP_REPLICATION")
	}
	if mysql.IsGroupMemberActive(fmd.GroupReplication) {
		return errors.New("group replication is already running")
	}
	fmd.SuperReadOnlyActionEnabledAtStart = append(fmd.SuperReadOnlyActionEnabledAtStart, !fmd.SuperReadOnlyActionDisabled)
	if start := fmd.StartGroupReplicationFunc; start != nil {
		running := make(chan struct{})
		fmd.startRunning = running
		fmd.mu.Unlock()
		defer func() {
			fmd.mu.Lock()
			fmd.startRunning = nil
			close(running)
		}()
		return start(bootstrap)
	}
	uuid := fmd.serverUUIDLocked()
	fmd.GroupReplication.MemberState = mysql.GroupMemberStateOnline
	fmd.GroupReplication.HasQuorum = true
	if bootstrap {
		fmd.GroupReplicationBootstrapped = true
		// Every bootstrap creates a new incarnation of the group.
		fmd.GroupReplication.ViewId = fmt.Sprintf("%d:1", 1790000000+fakeGroupIncarnations.Add(1))
		fmd.GroupReplication.MemberRole = mysql.GroupMemberRolePrimary
		fmd.GroupReplication.PrimaryUuid = uuid
		fmd.GroupReplication.Members = nil
		// MySQL elects the bootstrapping member: writable at the end of the election only if the
		// member action mysql_disable_super_read_only_if_primary is enabled.
		fmd.electGroupPrimaryLocked()
	} else {
		fmd.GroupReplication.MemberRole = mysql.GroupMemberRoleSecondary
		fmd.SuperReadOnly.Store(true)
		fmd.ReadOnly = true
	}
	fmd.setOwnGroupMemberLocked(fmd.GroupReplication.MemberState, fmd.GroupReplication.MemberRole)
	return nil
}

// ApplyGroupReplicationRelayLog is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) ApplyGroupReplicationRelayLog(ctx context.Context, until replication.GTIDSet) error {
	fmd.mu.Lock()
	fmd.ApplyGroupReplicationRelayLogCalls++
	if fmd.ApplyGroupReplicationRelayLogBlocks {
		fmd.mu.Unlock()
		<-ctx.Done()
		return ctx.Err()
	}
	defer fmd.mu.Unlock()
	if fmd.ApplyGroupReplicationRelayLogError != nil {
		return fmd.ApplyGroupReplicationRelayLogError
	}
	if fmd.GroupReplication != nil && mysql.IsGroupMemberActive(fmd.GroupReplication) {
		return errors.New("the applier of the group_replication_applier channel runs with group replication")
	}
	if received := fmd.GroupReplication.GetReceivedTransactionSet(); received != "" {
		set, err := replication.ParseMysql56GTIDSet(received)
		if err != nil {
			return err
		}
		executed := fmd.CurrentPrimaryPosition.GTIDSet
		if executed == nil {
			executed = replication.Mysql56GTIDSet{}
		}
		fmd.CurrentPrimaryPosition = replication.Position{GTIDSet: executed.Union(set)}
	}
	if fmd.CurrentPrimaryPosition.GTIDSet == nil || !fmd.CurrentPrimaryPosition.GTIDSet.Contains(until) {
		return fmt.Errorf("the applier did not apply %v", until)
	}
	return nil
}

// electGroupPrimaryLocked models the primary election that makes this member the primary of its
// group: the election runs (GroupReplication.PrimaryElectionInProgress) until it ends, at once unless
// HoldGroupPrimaryElection is set.
func (fmd *FakeMysqlDaemon) electGroupPrimaryLocked() {
	fmd.GroupReplication.PrimaryElectionInProgress = true
	if !fmd.HoldGroupPrimaryElection {
		fmd.endGroupPrimaryElectionLocked()
	}
}

// endGroupPrimaryElectionLocked ends a primary election of this member like Group Replication does:
// it sets super_read_only, which undoes an earlier clear, and runs the member action
// mysql_disable_super_read_only_if_primary if it is enabled (sro-eval case B, MySQL 8.4.11).
func (fmd *FakeMysqlDaemon) endGroupPrimaryElectionLocked() {
	if fmd.GroupReplication == nil || !fmd.GroupReplication.PrimaryElectionInProgress {
		return
	}
	fmd.GroupReplication.PrimaryElectionInProgress = false
	fmd.SuperReadOnly.Store(true)
	fmd.ReadOnly = true
	if !fmd.SuperReadOnlyActionDisabled {
		fmd.SuperReadOnly.Store(false)
		fmd.ReadOnly = false
	}
}

// ElectGroupPrimary replaces the group replication status with status, in which this member is the
// group's new primary, and runs the election that made it the primary (see HoldGroupPrimaryElection).
func (fmd *FakeMysqlDaemon) ElectGroupPrimary(status *replicationdatapb.GroupReplicationStatus) {
	fmd.mu.Lock()
	defer fmd.mu.Unlock()
	fmd.GroupReplication = status
	fmd.electGroupPrimaryLocked()
}

// EndGroupPrimaryElection ends a primary election that HoldGroupPrimaryElection kept running.
func (fmd *FakeMysqlDaemon) EndGroupPrimaryElection() {
	fmd.mu.Lock()
	defer fmd.mu.Unlock()
	fmd.endGroupPrimaryElectionLocked()
}

// SetStartGroupReplicationFunc sets StartGroupReplicationFunc, safely while the daemon is in use.
func (fmd *FakeMysqlDaemon) SetStartGroupReplicationFunc(start func(bootstrap bool) error) {
	fmd.mu.Lock()
	defer fmd.mu.Unlock()
	fmd.StartGroupReplicationFunc = start
}

// GroupPrimaryElectionInProgress returns whether a primary election of this member runs, without
// calling the status hooks.
func (fmd *FakeMysqlDaemon) GroupPrimaryElectionInProgress() bool {
	fmd.mu.Lock()
	defer fmd.mu.Unlock()
	return fmd.GroupReplication.GetPrimaryElectionInProgress()
}

// GroupReplicationMemberActions is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) GroupReplicationMemberActions(ctx context.Context) (*mysql.GroupReplicationMemberActions, error) {
	fmd.mu.Lock()
	defer fmd.mu.Unlock()
	if fmd.GroupReplicationError != nil {
		return nil, fmd.GroupReplicationError
	}
	return &mysql.GroupReplicationMemberActions{SuperReadOnlyActionEnabled: !fmd.SuperReadOnlyActionDisabled, ConfigurationVersion: fmd.memberActionsVersion + 1}, nil
}

// SetGroupReplicationMemberWeight is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) SetGroupReplicationMemberWeight(ctx context.Context, weight int) error {
	fmd.mu.Lock()
	defer fmd.mu.Unlock()
	if fmd.GroupReplicationError != nil {
		return fmd.GroupReplicationError
	}
	if fmd.GroupReplication == nil {
		fmd.GroupReplication = &replicationdatapb.GroupReplicationStatus{MemberState: mysql.GroupMemberStateOffline}
	}
	fmd.GroupReplication.MemberWeight = int32(weight)
	fmd.SetGroupReplicationMemberWeightCalls++
	return nil
}

// DisableGroupReplicationSuperReadOnlyAction is part of the MysqlDaemon interface. Like MySQL, it
// requires super_read_only OFF (errno 1123).
func (fmd *FakeMysqlDaemon) DisableGroupReplicationSuperReadOnlyAction(ctx context.Context) error {
	fmd.mu.Lock()
	defer fmd.mu.Unlock()
	if fmd.GroupReplicationError != nil {
		return fmd.GroupReplicationError
	}
	if fmd.SuperReadOnly.Load() {
		return sqlerror.NewSQLError(1123, "HY000", "Can't initialize function 'group_replication_disable_member_action'; Server must have super_read_only=0.")
	}
	fmd.SuperReadOnlyActionDisabled = true
	fmd.SuperReadOnlyActionOnlineDisables++
	fmd.memberActionsVersion++
	return nil
}

// fakeGroupIncarnations numbers the group incarnations that fake daemons bootstrap.
var fakeGroupIncarnations atomic.Int64

// StopGroupReplication is part of the MysqlDaemon interface. Like MySQL, it leaves the member
// super_read_only, and the member only sees itself afterwards.
func (fmd *FakeMysqlDaemon) StopGroupReplication(ctx context.Context) error {
	if fmd.StopGroupReplicationHook != nil {
		fmd.StopGroupReplicationHook()
	}
	fmd.mu.Lock()
	defer fmd.mu.Unlock()
	fmd.GroupReplicationStopCalls++
	if fmd.GroupReplicationError != nil {
		return fmd.GroupReplicationError
	}
	if fmd.startRunning != nil {
		// Like MySQL, a STOP is refused until the START in progress ends.
		return errGroupReplicationCommandRunning("STOP GROUP_REPLICATION")
	}
	if fmd.GroupReplication != nil {
		fmd.GroupReplication.MemberState = mysql.GroupMemberStateOffline
		fmd.GroupReplication.MemberRole = ""
		fmd.GroupReplication.PrimaryUuid = ""
		fmd.GroupReplication.HasQuorum = false
		fmd.GroupReplication.PrimaryElectionInProgress = false
		fmd.GroupReplication.Members = nil
		fmd.setOwnGroupMemberLocked(mysql.GroupMemberStateOffline, "")
	}
	fmd.SuperReadOnly.Store(true)
	fmd.ReadOnly = true
	return nil
}

// IsOfflineMode is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) IsOfflineMode(ctx context.Context) (bool, error) {
	return fmd.OfflineMode.Load(), nil
}

// SetOfflineMode is part of the MysqlDaemon interface.
func (fmd *FakeMysqlDaemon) SetOfflineMode(ctx context.Context, on bool) error {
	if fmd.SetOfflineModeError != nil {
		return fmd.SetOfflineModeError
	}
	fmd.OfflineMode.Store(on)
	return nil
}

// SetGroupReplicationPrimary is part of the MysqlDaemon interface. Like MySQL, it fails if the
// member is already the primary.
func (fmd *FakeMysqlDaemon) SetGroupReplicationPrimary(ctx context.Context, memberUUID string) error {
	fmd.mu.Lock()
	defer fmd.mu.Unlock()
	fmd.SetGroupReplicationPrimaryCalls++
	if fmd.GroupReplicationError != nil {
		return fmd.GroupReplicationError
	}
	if fmd.GroupReplication == nil || fmd.GroupReplication.MemberState != mysql.GroupMemberStateOnline {
		return errors.New("member is not ONLINE in a group")
	}
	if fmd.GroupReplication.PrimaryUuid == memberUUID {
		return errors.New("the requested member is already the current group primary")
	}
	fmd.GroupReplication.PrimaryUuid = memberUUID
	role := mysql.GroupMemberRoleSecondary
	self := memberUUID == fmd.serverUUIDLocked()
	if self {
		role = mysql.GroupMemberRolePrimary
	} else {
		fmd.GroupReplication.PrimaryElectionInProgress = false
		fmd.SuperReadOnly.Store(true)
		fmd.ReadOnly = true
	}
	fmd.GroupReplication.MemberRole = role
	for _, m := range fmd.GroupReplication.Members {
		switch m.MemberUuid {
		case memberUUID:
			m.Role = mysql.GroupMemberRolePrimary
		default:
			m.Role = mysql.GroupMemberRoleSecondary
		}
	}
	if self {
		// group_replication_set_as_primary returns once the election ended on the new primary.
		fmd.electGroupPrimaryLocked()
	}
	return nil
}

// SetGroupReplicationApplierStatus sets the status that GroupReplicationApplierStatus returns,
// safely while the daemon is in use.
func (fmd *FakeMysqlDaemon) SetGroupReplicationApplierStatus(status *mysql.GroupReplicationApplierStatus) {
	fmd.mu.Lock()
	defer fmd.mu.Unlock()
	fmd.GroupReplicationApplier = status
}

// SetGroupReplicationStatus replaces the group replication status, for tests that need a
// particular view of the group. It is safe to call while the daemon is in use.
func (fmd *FakeMysqlDaemon) SetGroupReplicationStatus(status *replicationdatapb.GroupReplicationStatus) {
	fmd.mu.Lock()
	defer fmd.mu.Unlock()
	fmd.GroupReplication = status
}

// GroupReplicationCalls returns how many times StartGroupReplication, StopGroupReplication and
// SetGroupReplicationPrimary were called. It is safe to call while the daemon is in use.
func (fmd *FakeMysqlDaemon) GroupReplicationCalls() (start, stop, setPrimary int) {
	fmd.mu.Lock()
	defer fmd.mu.Unlock()
	return fmd.GroupReplicationStartCalls, fmd.GroupReplicationStopCalls, fmd.SetGroupReplicationPrimaryCalls
}

func (fmd *FakeMysqlDaemon) serverUUIDLocked() string {
	if fmd.ServerUUID != "" {
		return fmd.ServerUUID
	}
	return "00000000-0000-0000-0000-000000000000"
}

// setOwnGroupMemberLocked updates this member's own row in the membership list, adding it if
// needed.
func (fmd *FakeMysqlDaemon) setOwnGroupMemberLocked(state, role string) {
	uuid := fmd.serverUUIDLocked()
	for _, m := range fmd.GroupReplication.Members {
		if m.MemberUuid == uuid {
			m.State = state
			m.Role = role
			return
		}
	}
	fmd.GroupReplication.Members = append(fmd.GroupReplication.Members, &replicationdatapb.GroupReplicationMember{
		MemberUuid: uuid,
		State:      state,
		Role:       role,
	})
}
