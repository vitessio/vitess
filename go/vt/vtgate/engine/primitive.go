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

package engine

import (
	"context"
	"time"

	"golang.org/x/sync/semaphore"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/key"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/srvtopo"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vtgate/vindexes"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtgatepb "vitess.io/vitess/go/vt/proto/vtgate"
)

const (
	// SeqVarName is a reserved bind var name for sequence values.
	SeqVarName = "__seq"
	// ListVarName is a reserved bind var name for list vars.
	// This is used for sending different IN clause values
	// to different shards.
	ListVarName = "__vals"
)

type (
	// VCursor defines the interface the engine will use
	// to execute routes.
	VCursor interface {
		GetKeyspace() string
		// MaxMemoryRows returns the maxMemoryRows flag value.
		MaxMemoryRows() int

		// ExceedsMaxMemoryRows returns a boolean indicating whether
		// the maxMemoryRows value has been exceeded. Returns false
		// if the max memory rows override directive is set to true
		ExceedsMaxMemoryRows(numRows int) bool

		Execute(ctx context.Context, method string, query string, bindVars map[string]*querypb.BindVariable, rollbackOnError bool, co vtgatepb.CommitOrder) (*sqltypes.Result, error)
		AutocommitApproval() bool

		// Execute the given primitive
		ExecutePrimitive(ctx context.Context, primitive Primitive, bindVars map[string]*querypb.BindVariable, wantfields bool) (*sqltypes.Result, error)
		// Execute the given primitive in a new autocommit session
		ExecutePrimitiveStandalone(ctx context.Context, primitive Primitive, bindVars map[string]*querypb.BindVariable, wantfields bool) (*sqltypes.Result, error)

		// Execute the given primitive
		StreamExecutePrimitive(ctx context.Context, primitive Primitive, bindVars map[string]*querypb.BindVariable, wantfields bool, callback func(*sqltypes.Result) error) error
		// Execute the given primitive in a new autocommit session
		StreamExecutePrimitiveStandalone(ctx context.Context, primitive Primitive, bindVars map[string]*querypb.BindVariable, wantfields bool, callback func(result *sqltypes.Result) error) error

		// Shard-level functions.
		ExecuteMultiShard(ctx context.Context, primitive Primitive, rss []*srvtopo.ResolvedShard, queries []*querypb.BoundQuery, rollbackOnError, canAutocommit, fetchLastInsertID bool) (*sqltypes.Result, []error)
		ExecuteStandalone(ctx context.Context, primitive Primitive, query string, bindVars map[string]*querypb.BindVariable, rs *srvtopo.ResolvedShard, fetchLastInsertID bool) (*sqltypes.Result, error)
		StreamExecuteMulti(ctx context.Context, primitive Primitive, query string, rss []*srvtopo.ResolvedShard, bindVars []map[string]*querypb.BindVariable, rollbackOnError, autocommit, fetchLastInsertID bool, callback func(reply *sqltypes.Result) error) []error

		// Keyspace ID level functions.
		ExecuteKeyspaceID(ctx context.Context, keyspace string, ksid []byte, query string, bindVars map[string]*querypb.BindVariable, rollbackOnError, autocommit bool) (*sqltypes.Result, error)

		// Resolver methods, from key.ShardDestination to srvtopo.ResolvedShard.
		// Will replace all of the Topo functions.
		ResolveDestinations(ctx context.Context, keyspace string, ids []*querypb.Value, destinations []key.ShardDestination) ([]*srvtopo.ResolvedShard, [][]*querypb.Value, error)

		ResolveDestinationsMultiCol(ctx context.Context, keyspace string, ids [][]sqltypes.Value, destinations []key.ShardDestination) ([]*srvtopo.ResolvedShard, [][][]sqltypes.Value, error)

		ExecuteVSchema(ctx context.Context, keyspace string, vschemaDDL *sqlparser.AlterVschema) error

		Session() SessionActions

		ConnCollation() collations.ID
		Environment() *vtenv.Environment
		TimeZone() *time.Location
		SQLMode() string

		ExecuteLock(ctx context.Context, rs *srvtopo.ResolvedShard, query *querypb.BoundQuery, lockFuncType sqlparser.LockingFuncType) (*sqltypes.Result, error)

		InTransactionAndIsDML() bool

		LookupRowLockShardSession() vtgatepb.CommitOrder

		FindRoutedTable(tablename sqlparser.TableName) (*vindexes.BaseTable, error)

		// GetDBDDLPlugin gets the configured plugin for DROP/CREATE DATABASE
		GetDBDDLPluginName() string

		// KeyspaceAvailable returns true when a keyspace is visible from vtgate
		KeyspaceAvailable(ks string) bool

		MessageStream(ctx context.Context, rss []*srvtopo.ResolvedShard, tableName string, callback func(*sqltypes.Result) error) error

		VStream(ctx context.Context, rss []*srvtopo.ResolvedShard, filter *binlogdatapb.Filter, gtid string, callback func(evs []*binlogdatapb.VEvent) error) error

		// ShowExec takes in show command and use executor to execute the query, they are used when topo access is involved.
		ShowExec(ctx context.Context, command sqlparser.ShowCommandType, filter *sqlparser.ShowFilter) (*sqltypes.Result, error)
		// SetExec takes in k,v pair and use executor to set them in topo metadata.
		SetExec(ctx context.Context, name string, value string) error
		// ThrottleApp sets a ThrottlerappRule in topo
		ThrottleApp(ctx context.Context, throttleAppRule *topodatapb.ThrottledAppRule) error

		// CanUseSetVar returns true if system_settings can use SET_VAR hint.
		CanUseSetVar() bool

		// ReleaseLock releases all the held advisory locks.
		ReleaseLock(ctx context.Context) error

		// GetWarmingReadsPercent gets the percentage of queries to clone to replicas for bufferpool warming
		GetWarmingReadsPercent() int

		// GetWarmingReadsSemaphore returns the semaphore for limiting concurrent warming reads
		GetWarmingReadsSemaphore() *semaphore.Weighted

		// GetQueryPriority returns the current session's query priority as an int, defaulting to 0 if unset
		GetQueryPriority() (int, error)

		// CloneForReplicaWarming clones the VCursor for re-use in warming queries to replicas.
		// The clone must be created before launching the warming goroutine to avoid
		// concurrent access to the original VCursor. Use WarmingReadsContext on the
		// clone to obtain a timeout-bounded context for the warming query.
		CloneForReplicaWarming(ctx context.Context) VCursor

		// WarmingReadsContext returns a timeout-bounded context for a warming query
		// and a cancel function that must be called when the warming query completes.
		WarmingReadsContext(ctx context.Context) (context.Context, context.CancelFunc)

		// CloneForMirroring clones the VCursor for re-use in mirroring queries to other keyspaces
		CloneForMirroring(ctx context.Context) VCursor
		//
		// ReadTransaction reads the state of the given transaction from the metadata manager
		ReadTransaction(ctx context.Context, transactionID string) (*querypb.TransactionMetadata, error)

		// UnresolvedTransactions reads the state of all the unresolved atomic transactions in the given keyspace.
		UnresolvedTransactions(ctx context.Context, keyspace string) ([]*querypb.TransactionMetadata, error)

		// StartPrimitiveTrace starts a trace for the given primitive,
		// and returns a function to get the trace logs after the primitive execution.
		StartPrimitiveTrace() func() Stats

		// RecordMirrorStats is used to record stats about a mirror query.
		RecordMirrorStats(time.Duration, time.Duration, error)

		SetLastInsertID(uint64)

		GetExecutionMetrics() *Metrics

		// PlanPrepareStatement plans the given statement text on behalf of a
		// SQL-level PREPARE or EXECUTE statement.
		PlanPrepareStatement(ctx context.Context, query string) (*Plan, error)

		// SetExecutedPrimitive records the post-PlanSwitcher root primitive that
		// was actually executed. Per-query state set by PlanSwitcher when it
		// picks a branch.
		SetExecutedPrimitive(Primitive)
		// ExecutedPrimitive returns the value previously recorded by
		// SetExecutedPrimitive, or nil if none was recorded.
		ExecutedPrimitive() Primitive
	}

	// SessionActions gives primitives ability to interact with the session state
	SessionActions interface {
		// RecordWarning stores the given warning in the current session
		RecordWarning(warning *querypb.QueryWarning)

		SetTarget(target string) error

		SetUDV(key string, value any) error
		GetUDV(key string) *querypb.BindVariable

		// StorePrepareData registers a SQL-level prepared statement in the
		// session under the given name.
		StorePrepareData(name string, v *vtgatepb.PrepareData)
		// GetPrepareData returns the prepared statement registered in the
		// session under the given name, or nil if there is none.
		GetPrepareData(name string) *vtgatepb.PrepareData
		// ClearPrepareData removes the named prepared statement from the
		// session.
		ClearPrepareData(name string)

		SetSysVar(name string, expr string)

		// GetSysVar returns the session's value of the system variable name.
		GetSysVar(name string) (string, bool)

		// SysVarVersioned reports whether the session stores name with a
		// version. A vtgate that keeps no versions stores a value without
		// one, so a connection may not hold it.
		SysVarVersioned(name string) bool

		// HoldsSettings reports whether the connection the session has on
		// rs holds the session's settings: it is at the session's version
		// with no marks, or the tablet applies the settings to each query.
		HoldsSettings(rs *srvtopo.ResolvedShard) bool

		// SetSysVarToSend stores the system variable ahead of a set sent to
		// the shard sessions on rss. It returns a func that restores the
		// previous value for a send that failed, or nil when nothing changed.
		SetSysVarToSend(name string, expr string, rss []*srvtopo.ResolvedShard) (restore func())

		// ReservedConnShards returns the shards of the shard sessions that
		// hold a reserved connection.
		ReservedConnShards() []*srvtopo.ResolvedShard

		// InTransactionWithoutReservedConn reports whether a shard session
		// on rss has a transaction open with no reserved connection.
		InTransactionWithoutReservedConn(rss []*srvtopo.ResolvedShard) bool

		// InTransactionOn reports whether a shard session on rss has a
		// transaction open.
		InTransactionOn(rss []*srvtopo.ResolvedShard) bool

		// SetExecReadQuery sets whether the queries that follow count as
		// reads for a SINGLE transaction's shard limit.
		SetExecReadQuery(bool)

		// SetRunsAfterRefusedCatchUp sets whether the queries that follow
		// belong to a SET, so they run after MySQL refuses their
		// connection's catch-up, as the SET's own set does.
		SetRunsAfterRefusedCatchUp(bool)

		// LockSession returns the shard of the session's lock connection, or
		// nil when the session holds none.
		LockSession() *srvtopo.ResolvedShard

		// MarkSysVarUncertain marks name on the reserved connection the
		// session has on the target, where a set of name ended with no known
		// outcome.
		MarkSysVarUncertain(target *querypb.Target, name string)

		// MarkSysVarKept marks name on the reserved connection the session
		// has on the target, where a failed set of a value the session keeps
		// may not have reached it. A 1766 doesn't clear the mark.
		MarkSysVarKept(target *querypb.Target, name string)

		// NeedsReservedConn marks this session as needing a dedicated connection to underlying database
		NeedsReservedConn()

		// ResetReservedConn clears the mark NeedsReservedConn set. It is for a
		// caller that marked the session for an operation that then failed
		// before any connection was reserved; the caller checks ShardSession
		// for that, as a failed reservation is still recorded there.
		ResetReservedConn()

		// InReservedConn provides whether this session is using reserved connection
		InReservedConn() bool

		// ShardSession returns shard info about open connections
		ShardSession() []*srvtopo.ResolvedShard

		SetAutocommit(ctx context.Context, autocommit bool) error
		SetClientFoundRows(context.Context, bool) error
		SetSkipQueryPlanCache(context.Context, bool) error
		SetSQLSelectLimit(int64) error
		SetTransactionMode(vtgatepb.TransactionMode)
		SetWorkload(querypb.ExecuteOptions_Workload)
		SetPlannerVersion(querypb.ExecuteOptions_PlannerVersion)
		SetExecQueryTimeout(timeout *int)
		SetFoundRows(uint64)
		SetInDMLExecution(inDMLExec bool)

		SetDDLStrategy(string)
		GetDDLStrategy() string
		SetMigrationContext(string)
		GetMigrationContext() string

		GetSessionUUID() string

		SetSessionEnableSystemSettings(context.Context, bool) error
		GetSessionEnableSystemSettings() bool

		GetSystemVariables(func(k string, v string))
		HasSystemVariables() bool

		// SetReadAfterWriteGTID sets the GTID that the user expects a replica to have caught up with before answering a query
		SetReadAfterWriteGTID(string)
		SetReadAfterWriteTimeout(float64)
		SetSessionTrackGTIDs(bool)

		// HasCreatedTempTable will mark the session as having created temp tables
		HasCreatedTempTable()
		GetWarnings() []*querypb.QueryWarning

		// AnyAdvisoryLockTaken returns true of any advisory lock is taken
		AnyAdvisoryLockTaken() bool
		// AddAdvisoryLock adds advisory lock to the session
		AddAdvisoryLock(name string)
		// RemoveAdvisoryLock removes advisory lock from the session
		RemoveAdvisoryLock(name string)

		// VExplainLogging enables logging of all interactions to the tablets so
		// VEXPLAIN QUERIES/ALL can report what's being done
		VExplainLogging()

		// GetVExplainLogs retrieves the vttablet interaction logs
		GetVExplainLogs() []ExecuteEntry

		// SetCommitOrder sets the commit order for the shard session in respect of the type of vindex lookup.
		// This is used to select the right shard session to perform the vindex lookup query.
		SetCommitOrder(co vtgatepb.CommitOrder)

		// SetQueryTimeout sets the query timeout
		SetQueryTimeout(queryTimeout int64)

		// SetTransactionTimeout sets the transaction timeout.
		SetTransactionTimeout(transactionTimeout int64)

		// InTransaction returns true if the session has already opened transaction or
		// will start a transaction on the query execution.
		InTransaction() bool

		Commit(ctx context.Context) error
	}

	// Match is used to check if a Primitive matches
	Match func(node Primitive) bool

	// Primitive is the building block of the engine execution plan. They form a tree structure, where the leaves typically
	// issue queries to one or more vttablet.
	// During execution, the Primitive's pass Result objects up the tree structure, until reaching the root,
	// and its result is passed to the client.
	Primitive interface {
		GetFields(ctx context.Context, vcursor VCursor, bindVars map[string]*querypb.BindVariable) (*sqltypes.Result, error)
		NeedsTransaction() bool

		TryExecute(ctx context.Context, vcursor VCursor, bindVars map[string]*querypb.BindVariable, wantfields bool) (*sqltypes.Result, error)
		TryStreamExecute(ctx context.Context, vcursor VCursor, bindVars map[string]*querypb.BindVariable, wantfields bool, callback func(*sqltypes.Result) error) error

		// Inputs is a slice containing the inputs to this Primitive.
		// The returned map has additional information about the inputs, that is used in the description.
		Inputs() ([]Primitive, []map[string]any)

		// description is the description, sans the inputs, of this Primitive.
		// to get the plan description with all children, use PrimitiveToPlanDescription()
		description() PrimitiveDescription
	}

	// MultiShardErrorsExecutor is an optional interface a VCursor may implement
	// to run ExecuteMultiShard and also get back the error each shard's query
	// failed with, aligned by index to rss. An error from the settings
	// catch-up before the query counts as the query's. A shard that succeeded,
	// or that failed before it reached its tablet, has a nil entry. A SET
	// type-asserts to it to mark only the shards that may hold its value. It
	// is kept separate from VCursor so that adding it does not break
	// out-of-tree VCursor implementations.
	MultiShardErrorsExecutor interface {
		ExecuteMultiShardWithShardErrors(ctx context.Context, primitive Primitive, rss []*srvtopo.ResolvedShard, queries []*querypb.BoundQuery, rollbackOnError, canAutocommit, fetchLastInsertID bool) (*sqltypes.Result, []error, []error)
	}

	// MultiShardPerShardExecutor is an optional interface a VCursor may implement
	// to run one read query per shard and get each shard's result back separately
	// (rather than merged, as ExecuteMultiShard returns them). VEXPLAIN MYSQLPLAN
	// type-asserts to this interface to run EXPLAIN FORMAT=JSON against every
	// resolved shard and attribute each plan to its shard. Its shard queries are
	// counted in the normal ShardQueries stats. It is kept separate from VCursor so
	// that adding it does not break out-of-tree VCursor implementations.
	MultiShardPerShardExecutor interface {
		ExecuteMultiShardPerShard(ctx context.Context, primitive Primitive, rss []*srvtopo.ResolvedShard, queries []*querypb.BoundQuery) ([]*sqltypes.Result, []error)
	}

	// noInputs default implementation for Primitives that are leaves
	noInputs struct{}

	// noTxNeeded is a default implementation for Primitives that don't need transaction handling
	noTxNeeded struct{}

	// txNeeded is a default implementation for Primitives that need transaction handling
	txNeeded struct{}

	// noFields is a default implementation for Primitives that do not return fields
	noFields struct{}
)

// Find will return the first Primitive that matches the evaluate function. If no match is found, nil will be returned
func Find(isMatch Match, start Primitive) Primitive {
	if isMatch(start) {
		return start
	}
	inputs, _ := start.Inputs()
	for _, input := range inputs {
		result := Find(isMatch, input)
		if result != nil {
			return result
		}
	}
	return nil
}

// Visit will traverse the Primitive tree structure, calling the visitor function on each node.
func Visit(start Primitive, visitor func(node Primitive)) {
	visitor(start)
	inputs, _ := start.Inputs()
	for _, input := range inputs {
		Visit(input, visitor)
	}
}

// Exists traverses recursively down the Primitive tree structure, and returns true when Match returns true
func Exists(m Match, p Primitive) bool {
	return Find(m, p) != nil
}

// Inputs implements no inputs
func (noInputs) Inputs() ([]Primitive, []map[string]any) {
	return nil, nil
}

func (noTxNeeded) NeedsTransaction() bool {
	return false
}

func (txNeeded) NeedsTransaction() bool {
	return true
}

func (noFields) GetFields(context.Context, VCursor, map[string]*querypb.BindVariable) (*sqltypes.Result, error) {
	return &sqltypes.Result{}, nil
}
