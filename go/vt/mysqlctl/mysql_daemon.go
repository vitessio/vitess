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
	"time"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/dbconnpool"
	"vitess.io/vitess/go/vt/mysqlctl/tmutils"

	mysqlctlpb "vitess.io/vitess/go/vt/proto/mysqlctl"
	querypb "vitess.io/vitess/go/vt/proto/query"
	replicationdatapb "vitess.io/vitess/go/vt/proto/replicationdata"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
)

// MysqlDaemon is the interface we use for abstracting Mysqld.
type MysqlDaemon interface {
	// methods related to mysql running or not
	Start(ctx context.Context, cnf *Mycnf, mysqldArgs ...string) error
	Shutdown(ctx context.Context, cnf *Mycnf, waitForMysqld bool, mysqlShutdownTimeout time.Duration) error
	RunMysqlUpgrade(ctx context.Context) error
	ApplyBinlogFile(ctx context.Context, req *mysqlctlpb.ApplyBinlogFileRequest) error
	ReadBinlogFilesTimestamps(ctx context.Context, req *mysqlctlpb.ReadBinlogFilesTimestampsRequest) (*mysqlctlpb.ReadBinlogFilesTimestampsResponse, error)
	ReinitConfig(ctx context.Context, cnf *Mycnf) error
	Wait(ctx context.Context, cnf *Mycnf) error
	StartAfterExit(ctx context.Context, cnf *Mycnf) error
	WaitForDBAGrants(ctx context.Context, waitTime time.Duration) (err error)

	// GetMysqlPort returns the current port mysql is listening on.
	GetMysqlPort(ctx context.Context) (int32, error)

	// GetServerUUID returns the servers UUID
	GetServerUUID(ctx context.Context) (string, error)

	// GetGlobalStatusVars returns the server's global status variables asked for.
	// An empty/nil variable name parameter slice means you want all of them.
	GetGlobalStatusVars(ctx context.Context, variables []string) (map[string]string, error)

	// replication related methods
	StartReplication(ctx context.Context, hookExtraEnv map[string]string) error
	RestartReplication(ctx context.Context, hookExtraEnv map[string]string) error
	StartReplicationUntilAfter(ctx context.Context, pos replication.Position) error
	StopReplication(ctx context.Context, hookExtraEnv map[string]string) error
	StopIOThread(ctx context.Context) error
	RestartReplicationReceiver(ctx context.Context, hookExtraEnv map[string]string) error
	ReplicationStatus(ctx context.Context) (replication.ReplicationStatus, error)
	PrimaryStatus(ctx context.Context) (replication.PrimaryStatus, error)
	CollectFullStatusData(ctx context.Context) (*replicationdatapb.FullStatus, error)
	GetGTIDPurged(ctx context.Context) (replication.Position, error)
	SetSemiSyncEnabled(ctx context.Context, source, replica bool) error
	SemiSyncEnabled(ctx context.Context) (source, replica bool)
	ReadSemiSyncEnabled(ctx context.Context) (source, replica bool, err error)
	SemiSyncExtensionLoaded(ctx context.Context) (mysql.SemiSyncType, error)
	SemiSyncStatus(ctx context.Context) (source, replica bool)
	SemiSyncReplicationStatus(ctx context.Context) (bool, error)
	IsSemiSyncBlocked(ctx context.Context) (bool, error)

	// Group Replication related methods
	GroupReplicationStatus(ctx context.Context) (*replicationdatapb.GroupReplicationStatus, error)
	// GroupReplicationApplierStatus returns the member's own state and how far its applier is
	// behind its group, with a single query, for replication lag tracking.
	GroupReplicationApplierStatus(ctx context.Context) (*mysql.GroupReplicationApplierStatus, error)
	// GroupReplicationFenceStatus returns the member's state, view and super_read_only, with a
	// single query, for the tablet's fast check of whether its MySQL must be fenced. The view id is
	// only read if withView is set: MySQL can hold it back for about a second while a START
	// GROUP_REPLICATION forms or joins a group.
	GroupReplicationFenceStatus(ctx context.Context, withView bool) (*mysql.GroupReplicationFenceStatus, error)
	// ConfigureGroupReplication applies cfg to a member that is not in a group, and disables the
	// member action mysql_disable_super_read_only_if_primary in its own configuration.
	ConfigureGroupReplication(ctx context.Context, cfg mysql.GroupReplicationConfig) error
	// GroupReplicationMemberActions returns the member actions configuration of the member: its
	// group's while it is in a group.
	GroupReplicationMemberActions(ctx context.Context) (*mysql.GroupReplicationMemberActions, error)
	// DisableGroupReplicationSuperReadOnlyAction disables mysql_disable_super_read_only_if_primary in
	// the configuration of the member's group; only the writable primary of the group may.
	DisableGroupReplicationSuperReadOnlyAction(ctx context.Context) error
	// SetGroupReplicationMemberWeight sets the member's group_replication_member_weight, which a
	// member of a group uses in the group's next primary election.
	SetGroupReplicationMemberWeight(ctx context.Context, weight int) error
	StartGroupReplication(ctx context.Context, bootstrap bool) error
	// ApplyGroupReplicationRelayLog applies, on a member that is not in a group, the transactions
	// that it received from its last group and had not applied when it left, until its executed
	// GTID set contains until or ctx ends. It then stops the applier again.
	ApplyGroupReplicationRelayLog(ctx context.Context, until replication.GTIDSet) error
	StopGroupReplication(ctx context.Context) error
	SetGroupReplicationPrimary(ctx context.Context, memberUUID string) error
	// IsOfflineMode returns whether offline_mode is ON. Group Replication's OFFLINE_MODE exit
	// state action sets it when a member leaves its group involuntarily.
	IsOfflineMode(ctx context.Context) (bool, error)
	// SetOfflineMode sets offline_mode. While it is ON, MySQL refuses the connections of users
	// without CONNECTION_ADMIN or SUPER, which are vttablet's app, allprivs and repl users.
	SetOfflineMode(ctx context.Context, on bool) error
	ResetReplicationParameters(ctx context.Context) error
	GetGTIDMode(ctx context.Context) (gtidMode string, err error)
	FlushBinaryLogs(ctx context.Context) (err error)
	GetBinaryLogs(ctx context.Context) (binaryLogs []string, err error)
	GetPreviousGTIDs(ctx context.Context, binlog string) (previousGtids string, err error)

	// reparenting related methods
	ResetReplication(ctx context.Context) error
	PrimaryPosition(ctx context.Context) (replication.Position, error)
	IsReadOnly(ctx context.Context) (bool, error)
	IsSuperReadOnly(ctx context.Context) (bool, error)
	SetReadOnly(ctx context.Context, on bool) error
	SetSuperReadOnly(ctx context.Context, on bool, opts ...SetSuperReadOnlyOption) (ResetSuperReadOnlyFunc, error)
	SetReplicationPosition(ctx context.Context, pos replication.Position) error
	SetReplicationSource(ctx context.Context, host string, port int32, heartbeatInterval float64, stopReplicationBefore bool, startReplicationAfter bool) error
	WaitForReparentJournal(ctx context.Context, timeCreatedNS int64) error

	WaitSourcePos(context.Context, replication.Position) error
	CatchupToGTID(context.Context, replication.Position) error

	// Promote makes the current server the primary. It will not change
	// the read_only state of the server.
	Promote(context.Context, map[string]string) (replication.Position, error)

	// Schema related methods
	GetSchema(ctx context.Context, dbName string, request *tabletmanagerdatapb.GetSchemaRequest) (*tabletmanagerdatapb.SchemaDefinition, error)
	GetColumns(ctx context.Context, dbName, table string) ([]*querypb.Field, []string, error)
	GetPrimaryKeyColumns(ctx context.Context, dbName, table string) ([]string, error)
	PreflightSchemaChange(ctx context.Context, dbName string, changes []string) ([]*tabletmanagerdatapb.SchemaChangeResult, error)
	ApplySchemaChange(ctx context.Context, dbName string, change *tmutils.SchemaChange) (*tabletmanagerdatapb.SchemaChangeResult, error)

	// GetAppConnection returns a app connection to be able to talk to the database.
	GetAppConnection(ctx context.Context) (*dbconnpool.PooledDBConnection, error)
	// GetDbaConnection returns a dba connection.
	GetDbaConnection(ctx context.Context) (*dbconnpool.DBConnection, error)
	// GetAllPrivsConnection returns an allprivs connection (for user with all privileges except SUPER).
	GetAllPrivsConnection(ctx context.Context) (*dbconnpool.DBConnection, error)
	// GetFilteredConnection returns an filtered connection for use primarily in VReplication.
	GetFilteredConnection(ctx context.Context) (*dbconnpool.DBConnection, error)

	// GetVersionString returns the database version as a string
	GetVersionString(ctx context.Context) (string, error)

	// HostMetrics returns some OS metrics
	HostMetrics(ctx context.Context, cnf *Mycnf) (*mysqlctlpb.HostMetricsResponse, error)

	// ExecuteSuperQuery executes a single query, no result
	ExecuteSuperQuery(ctx context.Context, query string) error

	// ExecuteSuperQueryList executes a list of queries, no result
	ExecuteSuperQueryList(ctx context.Context, queryList []string) error
	// ExecuteSuperQueryListMulti executes a list of queries, each of which may
	// hold several statements separated by a semicolon, no result
	ExecuteSuperQueryListMulti(ctx context.Context, queryList []string) error

	// ExecuteSuperQueryListTainted executes a list of queries whose session state
	// changes must not leak into pooled connections; the connection used is
	// discarded afterwards. Use for operator-supplied SQL.
	ExecuteSuperQueryListTainted(ctx context.Context, queryList []string) error

	// FetchSuperQuery executes one query, returns the result
	FetchSuperQuery(ctx context.Context, query string) (*sqltypes.Result, error)

	// AcquireGlobalReadLock acquires a global read lock and keeps the connection so
	// as to release it with the function below.
	AcquireGlobalReadLock(ctx context.Context) error

	// ReleaseGlobalReadLock release a lock acquired with the connection from the above function.
	ReleaseGlobalReadLock(ctx context.Context) error

	// Close will close this instance of Mysqld. It will wait for all dba
	// queries to be finished.
	Close()
}
