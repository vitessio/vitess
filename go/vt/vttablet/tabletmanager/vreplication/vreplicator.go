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

package vreplication

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"vitess.io/vitess/go/constants/sidecar"
	"vitess.io/vitess/go/mysql/capabilities"
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/sqlescape"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/timer"
	"vitess.io/vitess/go/vt/binlog/binlogplayer"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/mysqlctl"
	"vitess.io/vitess/go/vt/schema"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"
	vttablet "vitess.io/vitess/go/vt/vttablet/common"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/throttlerapp"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

var (
	// idleTimeout is set to slightly above 1s, compared to heartbeatTime
	// set by VStreamer at slightly below 1s. This minimizes conflicts
	// between the two timeouts.
	idleTimeout = 1100 * time.Millisecond

	dbLockRetryDelay = 1 * time.Second

	// vreplicationMinimumHeartbeatUpdateInterval overrides vreplicationHeartbeatUpdateInterval if the latter is higher than this
	// to ensure that it satisfies liveness criteria implicitly expected by internal processes like Online DDL
	vreplicationMinimumHeartbeatUpdateInterval = 60

	// buildColInfoMapMaxAttempts and buildColInfoMapInitialDelay bound the
	// retry of the information_schema.columns query when MySQL has just
	// created a table but has not yet populated its column metadata
	// (issue #19989).
	buildColInfoMapMaxAttempts  = 5
	buildColInfoMapInitialDelay = 100 * time.Millisecond
)

const (
	getSQLModeQuery = `SELECT @@session.sql_mode AS sql_mode`
	// SQLMode should be used whenever performing a schema change as part of a vreplication
	// workflow to ensure that you set a permissive SQL mode as defined by
	// VReplication. We follow MySQL's model for recreating database objects
	// on a target -- using SQL statements generated from a source -- which
	// ensures that we can recreate them regardless of the sql_mode that was
	// in effect on the source when it was created:
	//   https://github.com/mysql/mysql-server/blob/3290a66c89eb1625a7058e0ef732432b6952b435/client/mysqldump.cc#L795-L818
	SQLMode          = "NO_AUTO_VALUE_ON_ZERO"
	StrictSQLMode    = "STRICT_ALL_TABLES,NO_AUTO_VALUE_ON_ZERO"
	setSQLModeQueryf = `SET @@session.sql_mode='%s'`

	sqlCreatePostCopyAction = `insert into _vt.post_copy_action(vrepl_id, table_name, action)
	values(%a, %a, convert(%a using utf8mb4))`
	sqlGetPostCopyActions = `select id, action from _vt.post_copy_action where vrepl_id=%a and
	table_name=%a`
	// sqlGetPostCopyActionsForTable gets a write lock on all post_copy_action
	// rows for the table and should only be called from within an explicit
	// multi-statement transaction in order to hold those locks until the
	// related work is finished as this is a concurrency control mechanism.
	sqlGetAndLockPostCopyActionsForTable = `select id, vrepl_id, action from _vt.post_copy_action where id in
	(
		select pca.id from _vt.post_copy_action as pca inner join _vt.vreplication as vr on (pca.vrepl_id = vr.id)
		where pca.table_name=%a
	) for update`
	sqlGetPostCopyActionTaskByType = `select json_unquote(json_extract(action, '$.task')) as task from _vt.post_copy_action where
	json_unquote(json_extract(action, '$.type'))=%a and vrepl_id=%a and table_name=%a`
	sqlDeletePostCopyAction = `delete from _vt.post_copy_action where vrepl_id=%a and
	table_name=%a and id=%a`
	sqlGetTableStatsAutoRecalc = `select engine, create_options, @@global.innodb_stats_persistent, @@global.innodb_stats_auto_recalc from information_schema.tables where table_schema=%a and table_name=%a`
	SqlMaxAllowedPacket        = "select @@session.max_allowed_packet as max_allowed_packet"
	maxQuerySizeHeadroom       = int64(64)
)

// vreplicator provides the core logic to start vreplication streams
type vreplicator struct {
	vre      *Engine
	id       int32
	dbClient *vdbClient
	// source
	source          *binlogdatapb.BinlogSource
	sourceVStreamer VStreamerClient
	// state is the workflow state as last written by setState*. It is read
	// by worker goroutines (updateFKCheck) and the controller while the
	// parallel commitLoop may be writing it, so access goes through
	// getState/storeState.
	state atomic.Int32 // binlogdatapb.VReplicationWorkflowState
	// inCopyPhase reports whether the workflow still has tables to copy
	// (_vt.copy_state is non-empty). It is refreshed from the durable row
	// on every loadSettings call, so — unlike state, which is only updated
	// by setState calls — it is truthful immediately after a tablet
	// restart. That matters for AtomicCopy: its copy path (copyAll) never
	// calls setState(Copying) — only initTablesForCopy does, on first
	// start — so after a restart the in-memory state stays at zero for the
	// whole remaining copy. The controller's AtomicCopy terminal-error
	// guard reads this from another goroutine, hence atomic.
	inCopyPhase atomic.Bool
	stats       *binlogplayer.Stats
	// mysqld is used to fetch the local schema.
	mysqld     mysqlctl.MysqlDaemon
	colInfoMap map[string][]*ColumnInfo

	originalFKCheckSetting int64
	originalSQLMode        string
	originalFKRestrict     int64

	WorkflowType    int32
	WorkflowSubType int32
	WorkflowName    string

	throttleUpdatesRateLimiter *timer.RateLimiter
	workflowConfig             *vttablet.VReplicationConfig

	// parallelApplyErr is the error that ended the parallel applier, if it
	// ran. The controller falls back to the serial applier when it is a
	// duplicate-key or FK error (see isParallelApplyConflictError). The
	// apply goroutine sets it before fetchAndApply, which waits for that
	// goroutine, returns.
	parallelApplyErr error
	// parallelApplyStuck is set when the parallel applier stalled the relay log
	// without having made progress (see vplayer.committed). A worker's
	// transaction is rolled back when the stream fails, so the next run may well
	// do the same again. The controller then falls back to the serial applier,
	// which commits a transaction that it has all of even when that stalls the
	// relay log.
	parallelApplyStuck bool
	// preserveMessage is set by the controller when this vreplicator runs
	// for a retry. The stream's message then holds the error that made the
	// previous run fail, so setState with an empty message does not clear it
	// while the state stays the same. The position saves of the copy phase
	// (catch-up, fast-forward and copy) keep it too: they do not show that
	// this run got past the error. The kept error is cleared once the run
	// makes progress: in the copy phase by
	// clearPreservedMessageOnCopyProgress after the first copied rows, and
	// in the replicate phase by the first position save or, on a source
	// with no writes, by clearPreservedMessageOnIdle on the first idle
	// heartbeat. It is also cleared once the run is throttled, by
	// updateTimeThrottled, as the run may then wait without making progress
	// for as long as the throttling lasts.
	preserveMessage atomic.Bool
	// rowsCopiedAtStart is the copy row count when this vreplicator was
	// created, so the copy phase can tell when this run has copied rows.
	rowsCopiedAtStart int64
}

// newVReplicator creates a new vreplicator. The valid fields from the source are:
// Keyspace, Shard, Filter, OnDdl, ExternalMySql and StopAfterCopy.
// The Filter consists of Rules. Each Rule has a Match and an (inner) Filter field.
// The Match can be a table name or, if it begins with a "/", a wildcard.
// The Filter can be empty: get all rows and columns.
// The Filter can be a keyrange, like "-80": get all rows that are within the keyrange.
// The Filter can be a select expression. Examples.
//
//	"select * from t", same as an empty Filter,
//	"select * from t where in_keyrange('-80')", same as "-80",
//	"select * from t where in_keyrange(col1, 'hash', '-80')",
//	"select col1, col2 from t where...",
//	"select col1, keyspace_id() as ksid from t where...",
//	"select id, count(*), sum(price) from t group by id",
//	"select * from t where customer_id=1 and val = 'newton'".
//	Only "in_keyrange" expressions, integer and string comparisons are supported in the where clause.
//	The select expressions can be any valid non-aggregate expressions,
//	or count(*), or sum(col).
//	If the target column name does not match the source expression, an
//	alias like "a+b as targetcol" must be used.
//	More advanced constructs can be used. Please see the table plan builder
//	documentation for more info.
func newVReplicator(id int32, source *binlogdatapb.BinlogSource, sourceVStreamer VStreamerClient, stats *binlogplayer.Stats,
	dbClient binlogplayer.DBClient, mysqld mysqlctl.MysqlDaemon, vre *Engine, workflowConfig *vttablet.VReplicationConfig,
) *vreplicator {
	if workflowConfig == nil {
		workflowConfig = vttablet.DefaultVReplicationConfig
	}
	if workflowConfig.HeartbeatUpdateInterval > vreplicationMinimumHeartbeatUpdateInterval {
		log.Warn("The supplied value for vreplication-heartbeat-update-interval is larger than the maximum allowed, vreplication will fallback to the maximum",
			slog.Int("stream_id", int(id)),
			slog.Int("heartbeat_update_interval_seconds", workflowConfig.HeartbeatUpdateInterval),
			slog.Int("max_heartbeat_update_interval_seconds", vreplicationMinimumHeartbeatUpdateInterval),
		)
	}
	vttablet.InitVReplicationConfigDefaults()
	vr := &vreplicator{
		vre:             vre,
		id:              id,
		source:          source,
		sourceVStreamer: sourceVStreamer,
		stats:           stats,
		dbClient:        newVDBClient(dbClient, stats, workflowConfig.RelayLogMaxItems),
		mysqld:          mysqld,
		workflowConfig:  workflowConfig,
	}
	vr.setExistingRowsCopied()
	vr.rowsCopiedAtStart = vr.stats.CopyRowCount.Get()
	return vr
}

// Replicate starts a vreplication stream. It can be in one of three phases:
// 1. Init: If a request is issued with no starting position, we assume that the
// contents of the tables must be copied first. During this phase, the list of
// tables to be copied is inserted into the copy_state table. A successful insert
// gets us out of this phase.
// 2. Copy: If the copy_state table has rows, then we are in this phase. During this
// phase, we repeatedly invoke copyNext until all the tables are copied. After each
// table is successfully copied, it's removed from the copy_state table. We exit this
// phase when there are no rows left in copy_state.
// 3. Replicate: In this phase, we replicate binlog events indefinitely, unless
// a stop position was requested. This phase differs from the Init phase because
// there is a replication position.
// If a request had a starting position, then we go directly into phase 3.
// During these phases, the state of vreplication is reported as 'Init', 'Copying',
// or 'Running'. They all mean the same thing. The difference in the phases depends
// on the criteria defined above. The different states reported are mainly
// informational. The 'Stopped' state is, however, honored.
// All phases share the same plan building framework. We leverage the fact the
// row representation of a read (during copy) and a binlog event are identical.
// However, there are some subtle differences, explained in the plan builder
// code.
func (vr *vreplicator) Replicate(ctx context.Context) error {
	err := vr.replicate(ctx)
	if err == nil {
		return nil
	}
	if vr.dbClient.IsClosed() {
		// Connection was possible terminated by the server. We should renew it.
		if cerr := vr.dbClient.Connect(); cerr != nil {
			return vterrors.Wrapf(err, "failed to reconnect to the database: %v", cerr)
		}
	}
	if err := vr.setMessage(err.Error()); err != nil {
		log.Error("Failed to set error state",
			vr.logAttrs(
				slog.String("error", binlogplayer.MessageTruncate(err.Error())),
			)...)
	}
	return err
}

// logAttrs returns the attributes that identify the stream in the
// vreplicator's log records, followed by attrs. The workflow is left out
// until loadSettings has read it.
func (vr *vreplicator) logAttrs(attrs ...slog.Attr) []slog.Attr {
	logAttrs := make([]slog.Attr, 0, 2+len(attrs))
	if vr.WorkflowName != "" {
		logAttrs = append(logAttrs, slog.String("workflow", vr.WorkflowName))
	}
	logAttrs = append(logAttrs, slog.Int("stream_id", int(vr.id)))
	return append(logAttrs, attrs...)
}

// We do not support "minimal" at the moment. "noblob" will provide significant performance improvements. Implementing
// "minimal" will result in a lot of edge cases which will not work, in Online DDL and Materialize. We will be
// soon supporting MySQL binlog compression which should provide some benefits similar to "minimal" in terms of storage
// and performance.
// To start with, we only allow "noblob" for MoveTables, Reshard and Online DDL. We need to identify edge cases for
// other workflow types like Materialize and add validations before we open it up for all workflow types.
func (vr *vreplicator) validateBinlogRowImage() error {
	rs, err := vr.dbClient.Execute("select @@binlog_row_image")
	if err != nil {
		return err
	}
	if len(rs.Rows) != 1 {
		return vterrors.New(vtrpcpb.Code_INTERNAL, fmt.Sprintf("'select @@binlog_row_image' returns an invalid result: %+v", rs.Rows))
	}

	binlogRowImage := strings.ToLower(rs.Rows[0][0].ToString())
	switch binlogRowImage {
	case "full":
	case "noblob":
		switch binlogdatapb.VReplicationWorkflowType(vr.WorkflowType) {
		case binlogdatapb.VReplicationWorkflowType_MoveTables,
			binlogdatapb.VReplicationWorkflowType_Reshard,
			binlogdatapb.VReplicationWorkflowType_OnlineDDL:
		case 0:
		// used in unit tests only
		default:
			return vterrors.New(vtrpcpb.Code_INTERNAL,
				"noblob binlog_row_image is not supported for "+binlogdatapb.VReplicationWorkflowType_name[vr.WorkflowType])
		}
	default:
		return vterrors.New(vtrpcpb.Code_INTERNAL, binlogRowImage+" binlog_row_image is not supported by Vitess VReplication")
	}
	return nil
}

// waitForPreviousRun waits for a commit that a previous run of the stream left
// behind to land or roll back, for at most the connection's
// innodb_lock_wait_timeout. When the connection of the parallel applier is
// closed during a commit, for example one that waits for a semi-sync
// acknowledgement, mysqld still finishes that commit. Starting from the
// position before it would apply its transaction again. That transaction holds
// the lock on the stream's row since it updated the position. This run may use
// the serial applier even if the previous one didn't.
func (vr *vreplicator) waitForPreviousRun(ctx context.Context) error {
	// ExecuteFetch does not end with the context, so don't start a wait that
	// would only delay the stop of the stream.
	if err := ctx.Err(); err != nil {
		return err
	}
	query := fmt.Sprintf("select pos from _vt.vreplication where id=%d for update", vr.id)
	if _, err := vr.dbClient.ExecuteFetch(query, 1); err != nil {
		return vterrors.Wrapf(err, "failed to wait for a commit of the stream's previous run")
	}
	return nil
}

func (vr *vreplicator) replicate(ctx context.Context) error {
	// This comes before anything reads the position. It also comes before
	// loadSettings, so an atomic copy retries when the wait times out: once it
	// has loaded its settings, any error is terminal for it.
	if err := vr.waitForPreviousRun(ctx); err != nil {
		return err
	}

	// Manage SQL_MODE in the same way that mysqldump does.
	// Save the original sql_mode, set it to a permissive mode,
	// and then reset it back to the original value at the end.
	resetFunc, err := vr.setSQLMode(ctx, vr.dbClient)
	defer resetFunc()
	if err != nil {
		return err
	}

	colInfo, err := vr.buildColInfoMap(ctx)
	if err != nil {
		return err
	}
	vr.colInfoMap = colInfo
	if err := vr.getSettingFKCheck(); err != nil {
		return err
	}
	// defensive guard, should be a no-op since it should happen after copy is done
	defer vr.resetFKCheckAfterCopy(vr.dbClient)
	if err := vr.getSettingFKRestrict(); err != nil {
		return err
	}
	defer vr.resetFKRestrictAfterCopy(vr.dbClient)

	vr.throttleUpdatesRateLimiter = timer.NewRateLimiter(time.Second)
	defer vr.throttleUpdatesRateLimiter.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		default:
		}
		// This rollback is a no-op. It's here for safety
		// in case the functions below leave transactions open.
		vr.dbClient.Rollback()

		settings, numTablesToCopy, err := vr.loadSettings(ctx, vr.dbClient)
		if err != nil {
			return err
		}

		if err := vr.validateBinlogRowImage(); err != nil {
			return err
		}

		// If any of the operations below changed state to Stopped or Error, we should return.
		if settings.State == binlogdatapb.VReplicationWorkflowState_Stopped || settings.State == binlogdatapb.VReplicationWorkflowState_Error {
			return nil
		}
		switch {
		case numTablesToCopy != 0:
			if err := vr.clearFKCheck(vr.dbClient); err != nil {
				log.Warn("Unable to clear FK check",
					vr.logAttrs(
						slog.Any("error", err),
					)...)
				return err
			}
			if err := vr.clearFKRestrict(vr.dbClient); err != nil {
				log.Warn("Unable to clear FK restrict",
					vr.logAttrs(
						slog.Any("error", err),
					)...)
				return err
			}
			if vr.WorkflowSubType == int32(binlogdatapb.VReplicationWorkflowSubType_AtomicCopy) {
				if err := newVCopier(vr).copyAll(ctx, settings); err != nil {
					log.Info("Error atomically copying all tables",
						vr.logAttrs(
							slog.Any("error", err),
							slog.String("error_code", vterrors.Code(err).String()),
						)...)
					vr.stats.ErrorCounts.Add([]string{"CopyAll"}, 1)
					return err
				}
			} else {
				if vr.getState() != binlogdatapb.VReplicationWorkflowState_Copying {
					if err := vr.setState(binlogdatapb.VReplicationWorkflowState_Copying, ""); err != nil {
						vr.stats.ErrorCounts.Add([]string{"Copy"}, 1)
						return err
					}
					vr.insertLog(LogCopyRestart, fmt.Sprintf("Copy phase restarted for %d table(s)", numTablesToCopy))
				}
				if err := newVCopier(vr).copyNext(ctx, settings); err != nil {
					vr.stats.ErrorCounts.Add([]string{"Copy"}, 1)
					return err
				}
				settings, numTablesToCopy, err = vr.loadSettings(ctx, vr.dbClient)
				if err != nil {
					return err
				}
				if numTablesToCopy == 0 {
					vr.insertLog(LogCopyEnd, fmt.Sprintf("Copy phase completed at gtid %s", settings.StartPos))
				}
			}
		case settings.StartPos.IsZero():
			if err := newVCopier(vr).initTablesForCopy(ctx); err != nil {
				vr.stats.ErrorCounts.Add([]string{"Copy"}, 1)
				return err
			}
		default:
			if err := vr.resetFKCheckAfterCopy(vr.dbClient); err != nil {
				log.Warn("Unable to reset FK check",
					vr.logAttrs(
						slog.Any("error", err),
					)...)
				return err
			}
			if err := vr.resetFKRestrictAfterCopy(vr.dbClient); err != nil {
				log.Warn("Unable to reset FK restrict",
					vr.logAttrs(
						slog.Any("error", err),
					)...)
				return err
			}
			if vr.source.StopAfterCopy {
				return vr.setState(binlogdatapb.VReplicationWorkflowState_Stopped, "Stopped after copy.")
			}
			if err := vr.setState(binlogdatapb.VReplicationWorkflowState_Running, ""); err != nil {
				vr.stats.ErrorCounts.Add([]string{"Replicate"}, 1)
				return err
			}
			return newVPlayer(vr, settings, nil, replication.Position{}, replicatePhase).play(ctx)
		}
	}
}

// ColumnInfo is used to store charset and collation
type ColumnInfo struct {
	Name        string
	CharSet     string
	Collation   string
	DataType    string
	ColumnType  string
	IsPK        bool
	IsGenerated bool
}

func (vr *vreplicator) buildColInfoMap(ctx context.Context) (map[string][]*ColumnInfo, error) {
	req := &tabletmanagerdatapb.GetSchemaRequest{
		Tables: []string{"/.*/"},
		ExcludeTables: []string{
			"/" + schema.GCTableNameExpression + "/",
		},
	}
	schema, err := vr.mysqld.GetSchema(ctx, vr.dbClient.DBName(), req)
	if err != nil {
		return nil, err
	}
	colInfoMap := make(map[string][]*ColumnInfo)
	for _, td := range schema.TableDefinitions {
		colInfo, err := vr.readColumnInfo(ctx, td)
		if err != nil {
			return nil, err
		}

		var pks []string
		if len(td.PrimaryKeyColumns) != 0 {
			// Use the PK.
			pks = td.PrimaryKeyColumns
		} else {
			// Use a PK equivalent if one exists.
			executeFetch := func(query string, maxrows int, wantfields bool) (*sqltypes.Result, error) {
				// This sets wantfields to true.
				return vr.dbClient.ExecuteFetch(query, maxrows)
			}
			if pks, _, err = mysqlctl.GetPrimaryKeyEquivalentColumns(ctx, executeFetch, vr.dbClient.DBName(), td.Name); err != nil {
				return nil, err
			}
			// Fall back to using every column in the table if there's no PK or PKE.
			if len(pks) == 0 {
				pks = td.Columns
			}
		}
		for _, column := range colInfo {
			column.IsPK = slices.Contains(pks, column.Name)
		}
		colInfoMap[td.Name] = colInfo
	}
	return colInfoMap, nil
}

// readColumnInfo reads the columns of a target table, as the target has them now.
// It leaves out IsPK, which depends on more than the columns.
func (vr *vreplicator) readColumnInfo(
	ctx context.Context, td *tabletmanagerdatapb.TableDefinition,
) ([]*ColumnInfo, error) {
	queryTemplate := "select character_set_name, collation_name, column_name, data_type, column_type, extra from information_schema.columns where table_schema=%s and table_name=%s;"
	query := fmt.Sprintf(queryTemplate, encodeString(vr.dbClient.DBName()), encodeString(td.Name))
	qr, err := vr.fetchInfoSchemaColumns(ctx, query, td.Name)
	if err != nil {
		return nil, err
	}
	var colInfo []*ColumnInfo
	for _, row := range qr.Rows {
		charSet := ""
		collation := ""
		columnName := row[2].ToString()
		var currentField *querypb.Field
		for _, field := range td.Fields {
			if field.Name == columnName {
				currentField = field
				break
			}
		}
		if currentField == nil {
			continue
		}
		dataType := row[3].ToString()
		columnType := row[4].ToString()
		if sqltypes.IsText(currentField.Type) {
			charSet = row[0].ToString()
			collation = row[1].ToString()
		}
		if dataType == "" || columnType == "" {
			return nil, fmt.Errorf("no dataType/columnType found in information_schema.columns for table %s, column %s", td.Name, columnName)
		}
		extra := strings.ToLower(row[5].ToString())
		isGenerated := strings.Contains(extra, "stored generated") ||
			strings.Contains(extra, "virtual generated")
		colInfo = append(colInfo, &ColumnInfo{
			Name:        columnName,
			CharSet:     charSet,
			Collation:   collation,
			DataType:    dataType,
			ColumnType:  columnType,
			IsGenerated: isGenerated,
		})
	}
	return colInfo, nil
}

// fetchInfoSchemaColumns runs the information_schema.columns query with
// bounded exponential backoff for the documented MySQL race where a newly
// created table appears in information_schema.tables before its column
// metadata is queryable (issue #19989). A real query error short-circuits
// the retry; only an empty result triggers a backoff.
func (vr *vreplicator) fetchInfoSchemaColumns(ctx context.Context, query, tableName string) (*sqltypes.Result, error) {
	delay := buildColInfoMapInitialDelay
	for attempt := 1; ; attempt++ {
		qr, err := vr.mysqld.FetchSuperQuery(ctx, query)
		if err != nil {
			return nil, err
		}
		if len(qr.Rows) > 0 {
			return qr, nil
		}
		if attempt >= buildColInfoMapMaxAttempts {
			return nil, vterrors.Errorf(vtrpcpb.Code_INTERNAL,
				"no data returned from information_schema.columns for table %s after %d attempts",
				tableName, buildColInfoMapMaxAttempts)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(delay):
		}
		delay *= 2
	}
}

// Same as readSettings, but stores some of the results on this vr.
func (vr *vreplicator) loadSettings(ctx context.Context, dbClient *vdbClient) (settings binlogplayer.VRSettings, numTablesToCopy int64, err error) {
	settings, numTablesToCopy, err = vr.readSettings(ctx, dbClient)
	if err == nil {
		vr.WorkflowType = int32(settings.WorkflowType)
		vr.WorkflowSubType = int32(settings.WorkflowSubType)
		vr.WorkflowName = settings.WorkflowName
		vr.inCopyPhase.Store(numTablesToCopy != 0)
		// Reconcile the exported state metric with the row we just read
		// from _vt.vreplication, which is the source of truth. setState()
		// advances stats.State before its DB UPDATE is sent, while vr.state
		// is only updated after a successful write; when that UPDATE fails
		// (e.g. the target is read-only during a reparent) the metric is
		// left out of sync with the persisted row. Re-syncing it here on
		// every successful read recovers the metric once the stream
		// resumes. vr.state is deliberately left alone: it already matches
		// the persisted row, and overwriting it would break the state
		// transitions Replicate() relies on. See #20012.
		vr.stats.State.Store(settings.State.String())
	}
	return settings, numTablesToCopy, err
}

func (vr *vreplicator) readSettings(ctx context.Context, dbClient *vdbClient) (settings binlogplayer.VRSettings, numTablesToCopy int64, err error) {
	settings, err = binlogplayer.ReadVRSettings(dbClient, vr.id)
	if err != nil {
		return settings, numTablesToCopy, fmt.Errorf("error reading VReplication settings: %v", err)
	}

	query := fmt.Sprintf("select count(distinct table_name) from _vt.copy_state where vrepl_id=%d", vr.id)
	qr, err := vr.dbClient.ExecuteFetch(query, maxRows)
	if err != nil {
		return settings, numTablesToCopy, err
	}
	if len(qr.Rows) == 0 || len(qr.Rows[0]) == 0 {
		return settings, numTablesToCopy, fmt.Errorf("unexpected result from %s: %v", query, qr)
	}
	numTablesToCopy, err = qr.Rows[0][0].ToCastInt64()
	if err != nil {
		return settings, numTablesToCopy, err
	}
	return settings, numTablesToCopy, nil
}

func (vr *vreplicator) setMessage(message string) (err error) {
	message = binlogplayer.MessageTruncate(message)
	vr.stats.History.Add(&binlogplayer.StatsHistoryRecord{
		Time:    time.Now(),
		Message: message,
	})
	buf := sqlparser.NewTrackedBuffer(nil)
	buf.Myprintf("update _vt.vreplication set message=%s where id=%s", encodeString(message), strconv.Itoa(int(vr.id)))
	query := buf.ParsedQuery().Query
	if _, err := vr.dbClient.Execute(query); err != nil {
		// Wrap the real failure, not the query: the query quotes the message,
		// which quotes an earlier MySQL error carrying its own "(errno N) ...
		// during query:" marker, and reading that marker would log the wrong
		// mysql_errno for a failure that has nothing to do with it.
		return fmt.Errorf("could not set message: %w", err)
	}
	insertLog(vr.dbClient, LogMessage, vr.id, vr.getState().String(), message)
	return nil
}

func (vr *vreplicator) maxQuerySize(dbc *vdbClient) int64 {
	maxQuerySize := int64(vr.workflowConfig.RelayLogMaxSize)
	res, err := dbc.DBClient.ExecuteFetch(SqlMaxAllowedPacket, 1)
	if err != nil {
		log.Error("Error getting max_allowed_packet, will use the relay-log-max-size value",
			vr.logAttrs(
				slog.Int("relay_log_max_size", vr.workflowConfig.RelayLogMaxSize),
				slog.Any("error", err),
			)...)
	} else {
		if maxQuerySize, err = res.Rows[0][0].ToInt64(); err != nil {
			log.Error("Error getting max_allowed_packet, will use the relay-log-max-size value",
				vr.logAttrs(
					slog.Int("relay_log_max_size", vr.workflowConfig.RelayLogMaxSize),
					slog.Any("error", err),
					slog.String("error_code", vterrors.Code(err).String()),
				)...)
			maxQuerySize = int64(vr.workflowConfig.RelayLogMaxSize)
		}
	}
	if maxQuerySize > maxQuerySizeHeadroom {
		maxQuerySize -= maxQuerySizeHeadroom
	}
	return maxQuerySize
}

func (vr *vreplicator) insertLog(typ, message string) {
	insertLog(vr.dbClient, typ, vr.id, vr.getState().String(), message)
}

// isInCopyPhase reports whether the workflow had tables left to copy as of
// the last loadSettings call.
func (vr *vreplicator) isInCopyPhase() bool {
	return vr.inCopyPhase.Load()
}

// getState returns the workflow state as last recorded by setState*.
func (vr *vreplicator) getState() binlogdatapb.VReplicationWorkflowState {
	return binlogdatapb.VReplicationWorkflowState(vr.state.Load())
}

// storeState records the workflow state. Use setState* to also persist it.
func (vr *vreplicator) storeState(state binlogdatapb.VReplicationWorkflowState) {
	vr.state.Store(int32(state))
}

func (vr *vreplicator) setState(state binlogdatapb.VReplicationWorkflowState, message string) error {
	return vr.setStateWithDBClient(vr.dbClient, state, message)
}

// setStateWithDBClientImmediate is setStateWithDBClient; the name survives at
// call sites (e.g. the parallel commitLoop) to document that the stop-state
// write executes immediately within the connection's open transaction.
func (vr *vreplicator) setStateWithDBClientImmediate(dbClient *vdbClient, state binlogdatapb.VReplicationWorkflowState, message string) error {
	return vr.setStateWithDBClient(dbClient, state, message)
}

// setStateWithDBClient writes the workflow's state/message row to
// _vt.vreplication using the supplied connection. Mid-batch, it flushes the
// pending batch first and executes its own writes immediately (still inside
// the same open MySQL transaction), marking the buffer flushed so nothing
// double-executes on the later batch commit.
func (vr *vreplicator) setStateWithDBClient(dbClient *vdbClient, state binlogdatapb.VReplicationWorkflowState, message string) error {
	if message != "" {
		vr.stats.History.Add(&binlogplayer.StatsHistoryRecord{
			Time:    time.Now(),
			Message: message,
		})
	}
	vr.stats.State.Store(state.String())
	query := fmt.Sprintf("update _vt.vreplication set state=%v, message=left(%v, 1000) where id=%v", encodeString(state.String()), encodeString(binlogplayer.MessageTruncate(message)), vr.id)
	// On a retry, the row is usually already in this state and its message
	// is the error that made the previous run fail. Keep that error instead
	// of clearing it before the retry has made any progress. A change to
	// another state still clears the message.
	if message == "" && vr.preserveMessage.Load() {
		query += fmt.Sprintf(" and (state != %v or ifnull(message, '') = '')", encodeString(state.String()))
	}
	// In batch-commit mode, queries run via ExecuteFetch execute on the wire
	// AND get appended to the trx batch buffer (for Retry). A later
	// CommitTrxQueryBatch would replay them in a fresh MySQL transaction,
	// doubling the state UPDATE and the vreplication_log SELECT/INSERT that
	// insertLog below issues, and breaking atomicity with the position
	// write. So mid-batch we always: flush the pending batch first (the
	// flush stays inside the same open MySQL transaction, preserving
	// stop-path atomicity with the position update), run the state write
	// and insertLog immediately, and mark the buffer flushed on EVERY exit
	// path so the caller's CommitTrxQueryBatch only sends "commit".
	// (Deferring the state UPDATE into the batch instead is not an option:
	// insertLog must read getLastLog and cannot be batched, so its
	// statements would double-execute on replay.)
	if dbClient.InTransaction && dbClient.maxBatchSize > 0 {
		if _, err := dbClient.ExecuteTrxQueryBatch(); err != nil {
			return fmt.Errorf("could not flush pending batched queries before set state: %w", err)
		}
		defer dbClient.markTrxBatchedQueriesFlushed()
	}
	if _, err := dbClient.ExecuteFetch(query, 1); err != nil {
		// Wrap the real failure, not the query: the query quotes the
		// message, which quotes an earlier MySQL error carrying its own
		// "(errno N) ... during query:" marker, and reading that marker
		// would log the wrong mysql_errno for a failure that has nothing to
		// do with it.
		return fmt.Errorf("could not set state: %w", err)
	}
	if state == vr.getState() {
		return nil
	}
	insertLog(dbClient, LogStateChange, vr.id, state.String(), message)
	vr.storeState(state)

	return nil
}

// generateUpdatePos returns the statement that saves pos for the stream. It
// clears the message unless keepMessage is set and the message is the error
// kept from a failed run (preserveMessage).
func (vr *vreplicator) generateUpdatePos(pos replication.Position, txTimestamp int64, keepMessage bool) string {
	if keepMessage && vr.preserveMessage.Load() {
		return binlogplayer.GenerateUpdatePosKeepMessage(vr.id, pos, time.Now().Unix(), txTimestamp, vr.stats.CopyRowCount.Get(), vr.workflowConfig.StoreCompressedGTID)
	}
	return binlogplayer.GenerateUpdatePos(vr.id, pos, time.Now().Unix(), txTimestamp, vr.stats.CopyRowCount.Get(), vr.workflowConfig.StoreCompressedGTID)
}

// clearPreservedMessageOnCopyProgress clears the message kept from a failed
// run once this run has copied rows. The position saves of the copy phase
// keep the message, so without it, a retry that recovers in the copy phase
// keeps showing the old error until the copy phase ends.
func (vr *vreplicator) clearPreservedMessageOnCopyProgress() {
	if !vr.preserveMessage.Load() || vr.stats.CopyRowCount.Get() <= vr.rowsCopiedAtStart {
		return
	}
	vr.clearPreservedMessage()
}

// clearPreservedMessageOnIdle clears the message kept from a failed run when
// the vplayer of the replicate phase receives a heartbeat with no transaction
// open: the source is idle and every event it sent has been applied. Without
// it, a retry that recovers while replicating, on a source with no writes,
// keeps showing the old error until the first position save.
func (vr *vreplicator) clearPreservedMessageOnIdle() {
	if !vr.preserveMessage.Load() {
		return
	}
	vr.clearPreservedMessage()
}

func (vr *vreplicator) clearPreservedMessage() {
	query := fmt.Sprintf("update _vt.vreplication set message='' where id=%v", vr.id)
	if _, err := vr.dbClient.Execute(query); err != nil {
		log.Warn("Unable to clear the message kept from the previous run", vr.logAttrs(slog.Any("error", err))...)
		return
	}
	vr.preserveMessage.Store(false)
}

func encodeString(in string) string {
	return sqltypes.EncodeStringSQL(in)
}

func (vr *vreplicator) getSettingFKCheck() error {
	qr, err := vr.dbClient.Execute("select @@foreign_key_checks")
	if err != nil {
		return err
	}
	if len(qr.Rows) != 1 || len(qr.Fields) != 1 {
		return errors.New("unable to select @@foreign_key_checks")
	}
	vr.originalFKCheckSetting, err = qr.Rows[0][0].ToCastInt64()
	if err != nil {
		return err
	}
	return nil
}

func (vr *vreplicator) needFKRestrict() bool {
	ok, err := vr.dbClient.SupportsCapability(capabilities.RestrictFKOnNonStandardKey)
	if err != nil {
		return false
	}
	return ok
}

func (vr *vreplicator) getSettingFKRestrict() error {
	if !vr.needFKRestrict() {
		return nil
	}
	qr, err := vr.dbClient.Execute("select @@session.restrict_fk_on_non_standard_key")
	if err != nil {
		return err
	}
	if len(qr.Rows) != 1 || len(qr.Fields) != 1 {
		return errors.New("unable to select @@session.restrict_fk_on_non_standard_key")
	}
	vr.originalFKRestrict, err = qr.Rows[0][0].ToCastInt64()
	if err != nil {
		return err
	}
	return nil
}

func (vr *vreplicator) resetFKCheckAfterCopy(dbClient *vdbClient) error {
	_, err := dbClient.Execute(fmt.Sprintf("set @@session.foreign_key_checks=%d", vr.originalFKCheckSetting))
	if err != nil {
		return err
	}
	// Keep the connection's cached FK session state coherent: updateFKCheck
	// skips its SET when the cache says the session already matches, so a
	// session mutation here must be reflected in the cache or the applier
	// will silently run with the wrong foreign_key_checks setting.
	dbClient.foreignKeyChecksEnabled = vr.originalFKCheckSetting != 0
	dbClient.foreignKeyChecksStateInitialized = true
	return nil
}

func (vr *vreplicator) resetFKRestrictAfterCopy(dbClient *vdbClient) error {
	if !vr.needFKRestrict() {
		return nil
	}
	_, err := dbClient.Execute(fmt.Sprintf("set @@session.restrict_fk_on_non_standard_key=%d", vr.originalFKRestrict))
	return err
}

func (vr *vreplicator) setSQLMode(ctx context.Context, dbClient *vdbClient) (func(), error) {
	resetFunc := func() {}
	// First save the original SQL mode if we have not already done so
	if vr.originalSQLMode == "" {
		res, err := dbClient.Execute(getSQLModeQuery)
		if err != nil || len(res.Rows) != 1 {
			return resetFunc, fmt.Errorf("could not get the original sql_mode on target: %v", err)
		}
		vr.originalSQLMode = res.Named().Row().AsString("sql_mode", "")
	}

	// Create a callback function for resetting the original
	// SQL mode back at the end of the vreplication operation.
	// You should defer this callback wherever you call setSQLMode()
	resetFunc = func() {
		query := fmt.Sprintf(setSQLModeQueryf, vr.originalSQLMode)
		_, err := dbClient.Execute(query)
		if err != nil {
			log.Warn("Could not reset sql_mode on target",
				vr.logAttrs(
					slog.String("query", query),
					slog.Any("error", err),
				)...)
		}
	}
	vreplicationSQLMode := SQLMode
	settings, _, err := vr.readSettings(ctx, dbClient)
	if err != nil {
		return resetFunc, err
	}
	if settings.WorkflowType == binlogdatapb.VReplicationWorkflowType_OnlineDDL {
		vreplicationSQLMode = StrictSQLMode
	}

	// Now set it to a permissive mode that will allow us to recreate
	// any database object that exists on the source in full on the
	// target
	query := fmt.Sprintf(setSQLModeQueryf, vreplicationSQLMode)
	if _, err := dbClient.Execute(query); err != nil {
		return resetFunc, fmt.Errorf("could not set the permissive sql_mode on target using %s: %v", query, err)
	}

	return resetFunc, nil
}

// throttlerAppName returns the app name to be used by throttlerClient for this particular workflow
// example results:
//   - "vreplication" for most flows
//   - "vreplication:online-ddl" for online ddl flows.
//     Note that with such name, it's possible to throttle
//     the workflow by either "vreplication" and/or "online-ddl"
//     This is useful when we want to throttle all migrations. We throttle "online-ddl".
func (vr *vreplicator) throttlerAppName() string {
	names := []string{vr.WorkflowName, throttlerapp.VReplicationName.String()}
	if vr.WorkflowType == int32(binlogdatapb.VReplicationWorkflowType_OnlineDDL) {
		names = append(names, throttlerapp.OnlineDDLName.String())
	}
	return throttlerapp.Concatenate(names...)
}

// updateTimeThrottled updates the time_throttled field in the _vt.vreplication record
// with a rate limit so that it's only saved in the database at most once per
// throttleUpdatesRateLimiter.tickerTime.
// It also increments the throttled count in the stats to keep track of how many
// times a VReplication workflow, and the specific sub-component, is throttled by the
// tablet throttler over time. It also increments the global throttled count to keep
// track of how many times in total vreplication has been throttled across all workflows
// (both ones that currently exist and ones that no longer do).
// Once time_throttled is saved, it also clears the message kept from a failed
// run (preserveMessage): time_throttled and component_throttled then explain
// why the stream is not progressing, whereas the kept error would stay for as
// long as the throttling lasts.
func (vr *vreplicator) updateTimeThrottled(appThrottled throttlerapp.Name, reasonThrottled string) error {
	appName := appThrottled.String()
	vr.stats.ThrottledCounts.Add([]string{"tablet", appName}, 1)
	globalStats.ThrottledCount.Add(1)
	err := vr.throttleUpdatesRateLimiter.Do(func() error {
		tm := time.Now().Unix()
		update, err := binlogplayer.GenerateUpdateTimeThrottled(vr.id, tm, appName, reasonThrottled)
		if err != nil {
			return err
		}
		if _, err := vr.dbClient.ExecuteFetch(update, maxRows); err != nil {
			return fmt.Errorf("error %v updating time throttled", err)
		}
		if vr.preserveMessage.Load() {
			vr.clearPreservedMessage()
		}
		return nil
	})
	return err
}

func (vr *vreplicator) updateHeartbeatTime(tm int64) error {
	update, err := binlogplayer.GenerateUpdateHeartbeat(vr.id, tm)
	if err != nil {
		return err
	}
	if _, err := vr.dbClient.ExecuteFetch(update, maxRows); err != nil {
		return fmt.Errorf("error %v updating time", err)
	}
	return nil
}

func (vr *vreplicator) clearFKCheck(dbClient *vdbClient) error {
	_, err := dbClient.Execute("set @@session.foreign_key_checks=0")
	if err != nil {
		return err
	}
	// See resetFKCheckAfterCopy: the cached FK session state must follow
	// every out-of-band session mutation.
	dbClient.foreignKeyChecksEnabled = false
	dbClient.foreignKeyChecksStateInitialized = true
	return nil
}

func (vr *vreplicator) clearFKRestrict(dbClient *vdbClient) error {
	if !vr.needFKRestrict() {
		return nil
	}
	_, err := dbClient.Execute("set @@session.restrict_fk_on_non_standard_key=0")
	return err
}

func recalculatePKColsInfoByColumnNames(uniqueKeyColumnNames []string, colInfos []*ColumnInfo) (pkColInfos []*ColumnInfo) {
	pkColInfos = colInfos[:]
	columnOrderMap := map[string]int64{}
	for _, colInfo := range pkColInfos {
		columnOrderMap[colInfo.Name] = math.MaxInt64
	}

	isPKMap := map[string]bool{}
	for i, colName := range uniqueKeyColumnNames {
		columnOrderMap[colName] = int64(i)
		isPKMap[colName] = true
	}
	sort.SliceStable(pkColInfos, func(i, j int) bool { return columnOrderMap[pkColInfos[i].Name] < columnOrderMap[pkColInfos[j].Name] })
	for i := range pkColInfos {
		pkColInfos[i].IsPK = isPKMap[pkColInfos[i].Name]
	}
	return pkColInfos
}

// stashSecondaryKeys temporarily DROPs all secondary keys from the table schema
// and stashes an ALTER TABLE statement that will be used to recreate them at the
// end of the copy phase.
func (vr *vreplicator) stashSecondaryKeys(ctx context.Context, tableName string) error {
	if !vr.supportsDeferredSecondaryKeys() {
		return fmt.Errorf("deferring secondary key creation is not supported for %s workflows",
			binlogdatapb.VReplicationWorkflowType_name[vr.WorkflowType])
	}
	secondaryKeys, err := vr.getTableSecondaryKeys(ctx, tableName)
	if err != nil {
		return err
	}
	if len(secondaryKeys) > 0 {
		alterDrop := &sqlparser.AlterTable{
			Table: sqlparser.TableName{
				Qualifier: sqlparser.NewIdentifierCS(vr.dbClient.DBName()),
				Name:      sqlparser.NewIdentifierCS(tableName),
			},
		}
		alterReAdd := &sqlparser.AlterTable{
			Table: sqlparser.TableName{
				Qualifier: sqlparser.NewIdentifierCS(vr.dbClient.DBName()),
				Name:      sqlparser.NewIdentifierCS(tableName),
			},
		}
		for _, secondaryKey := range secondaryKeys {
			// Primary should never happen. Fulltext keys are
			// not supported for deferral and retained during
			// the copy phase as they have some unique
			// behaviors and constraints:
			// - Adding a fulltext key requires a full table
			//   rebuild to add the internal FTS_DOC_ID field
			//   to each record.
			// - You can not add/remove multiple fulltext keys
			//   in a single ALTER statement.
			if secondaryKey.Info.Type == sqlparser.IndexTypePrimary || secondaryKey.Info.Type == sqlparser.IndexTypeFullText {
				continue
			}
			alterDrop.AlterOptions = append(alterDrop.AlterOptions,
				&sqlparser.DropKey{
					Name: secondaryKey.Info.Name,
					Type: sqlparser.NormalKeyType,
				},
			)
			alterReAdd.AlterOptions = append(alterReAdd.AlterOptions,
				&sqlparser.AddIndexDefinition{
					IndexDefinition: secondaryKey,
				},
			)
		}
		action, err := json.Marshal(PostCopyAction{
			Type: PostCopyActionSQL,
			Task: sqlparser.String(alterReAdd),
		})
		if err != nil {
			return err
		}
		insert, err := sqlparser.ParseAndBind(sqlCreatePostCopyAction, sqltypes.Int32BindVariable(vr.id),
			sqltypes.StringBindVariable(tableName), sqltypes.StringBindVariable(string(action)))
		if err != nil {
			return err
		}
		// Use a new DB client to avoid interfering with open transactions
		// in the shared client as DDL includes an implied commit.
		// We're also NOT using a DBA connection here because we want to
		// be sure that the commit fails if the instance is somehow in
		// READ-ONLY mode.
		dbClient, err := vr.newClientConnection(ctx)
		if err != nil {
			log.Error("Unable to connect to the database when saving secondary keys for deferred creation",
				vr.logAttrs(
					slog.String("table", tableName),
					slog.Any("error", err),
					slog.String("error_code", vterrors.Code(err).String()),
				)...)
			return vterrors.Wrap(err, "unable to connect to the database when saving secondary keys for deferred creation")
		}
		defer dbClient.Close()
		if _, err := dbClient.ExecuteFetch(insert, 1); err != nil {
			return err
		}
		if _, err := dbClient.ExecuteFetch(sqlparser.String(alterDrop), 1); err != nil {
			// If they've already been dropped, e.g. by another controller running on the tablet
			// when doing a shard merge, then we can ignore the error.
			if sqlErr, ok := err.(*sqlerror.SQLError); ok && sqlErr.Num == sqlerror.ERCantDropFieldOrKey {
				secondaryKeys, err := vr.getTableSecondaryKeys(ctx, tableName)
				if err == nil && len(secondaryKeys) == 0 {
					return nil
				}
			}
			return err
		}
	}

	return nil
}

func (vr *vreplicator) getTableSecondaryKeys(ctx context.Context, tableName string) ([]*sqlparser.IndexDefinition, error) {
	tableSpec, err := vr.getTargetTableSpec(ctx, tableName)
	if err != nil {
		return nil, err
	}
	return extractSecondaryKeys(tableSpec), nil
}

// extractSecondaryKeys returns the non-PK, non-FK-backed secondary
// indexes on a parsed CreateTable. Indexes that exist only to satisfy
// a foreign-key constraint are filtered out because dropping them
// would break the constraint.
func extractSecondaryKeys(tableSpec *sqlparser.TableSpec) []*sqlparser.IndexDefinition {
	if tableSpec == nil {
		return nil
	}
	var secondaryKeys []*sqlparser.IndexDefinition
	fkIndexCols := make(map[string]bool)
	for _, constraint := range tableSpec.Constraints {
		if fkDef, ok := constraint.Details.(*sqlparser.ForeignKeyDefinition); ok {
			fkCols := make([]string, len(fkDef.Source))
			for i, fkCol := range fkDef.Source {
				fkCols[i] = fkCol.Lowered()
			}
			fkIndexCols[strings.Join(fkCols, ",")] = true
		}
	}
	for _, index := range tableSpec.Indexes {
		if index.Info.Type != sqlparser.IndexTypePrimary {
			cols := make([]string, len(index.Columns))
			for i, col := range index.Columns {
				cols[i] = col.Column.Lowered()
			}
			if fkIndexCols[strings.Join(cols, ",")] {
				// This index is needed for a FK constraint so we cannot drop it.
				continue
			}
			secondaryKeys = append(secondaryKeys, index)
		}
	}
	return secondaryKeys
}

// getTargetTableSpec fetches the target-side CREATE TABLE for the
// named table and returns its parsed TableSpec. Used by helpers that
// need to reason about target structure after the stream is running —
// e.g. detecting extra unique secondary indexes that affect the
// parallel applier's conflict detection.
func (vr *vreplicator) getTargetTableSpec(ctx context.Context, tableName string) (*sqlparser.TableSpec, error) {
	definition, err := vr.getTargetTableDefinition(ctx, tableName)
	if err != nil {
		return nil, err
	}
	return vr.parseTableSpec(definition)
}

// getTargetTableDefinition reads the named table's definition on the target.
func (vr *vreplicator) getTargetTableDefinition(
	ctx context.Context, tableName string,
) (*tabletmanagerdatapb.TableDefinition, error) {
	if vr.mysqld == nil || vr.vre == nil || vr.vre.env == nil {
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "missing schema lookup dependencies for %s", tableName)
	}
	req := &tabletmanagerdatapb.GetSchemaRequest{Tables: []string{tableName}}
	schema, err := vr.mysqld.GetSchema(ctx, vr.dbClient.DBName(), req)
	if err != nil {
		return nil, err
	}
	// schema should never be nil, but check to be extra safe.
	if schema == nil || len(schema.TableDefinitions) != 1 {
		return nil, fmt.Errorf("unexpected number of table definitions returned from GetSchema call for table %q: %d",
			tableName, len(schema.TableDefinitions))
	}
	definition := schema.TableDefinitions[0]
	if definition.Schema == "" {
		// GetSchema leaves the statement out, without an error, for a table that is
		// dropped while it reads the schema. The stream retries on this code.
		return nil, vterrors.Errorf(vtrpcpb.Code_NOT_FOUND,
			"no CREATE TABLE statement returned from GetSchema call for table %q", tableName)
	}
	return definition, nil
}

// parseTableSpec parses the CREATE TABLE statement of a table's definition.
func (vr *vreplicator) parseTableSpec(
	definition *tabletmanagerdatapb.TableDefinition,
) (*sqlparser.TableSpec, error) {
	tableSchema := definition.Schema
	parsedDDL, err := vr.vre.env.Parser().ParseStrictDDL(tableSchema)
	if err != nil {
		return nil, err
	}
	createTable, ok := parsedDDL.(*sqlparser.CreateTable)
	// createTable or createTable.TableSpec should never be nil
	// if it was a valid cast, but check to be extra safe.
	if !ok || createTable == nil || createTable.GetTableSpec() == nil {
		return nil, fmt.Errorf("could not determine CREATE TABLE statement from table schema %q", tableSchema)
	}
	return createTable.GetTableSpec(), nil
}

// analyzeWriteset fills in what the parallel applier needs from the target's
// table to build writesets for a new plan: how the streamed columns compare to
// the table's, and its unique keys. It reads the columns now, because a DDL can
// have changed their types and collations since the stream started, which is when
// the ones in colInfoMap were read.
func (vr *vreplicator) analyzeWriteset(ctx context.Context, plan *TablePlan) error {
	definition, err := vr.getTargetTableDefinition(ctx, plan.TargetName)
	if err != nil {
		return err
	}
	columns, err := vr.readColumnInfo(ctx, definition)
	if err != nil {
		return err
	}
	plan.compareTargetColumns(columns, vr.vre.env.CollationEnv())
	uniqueKeys, serializeReason, err := vr.writesetUniqueKeysFromDefinition(ctx, definition, plan)
	if err != nil {
		return err
	}
	plan.UniqueKeyColumns = uniqueKeys
	plan.HasExtraUniqueSecondary = serializeReason != ""
	plan.ExtraUniqueSecondaryReason = serializeReason
	return nil
}

// writesetUniqueKeys analyzes the target table's unique secondary indexes, and
// the ones that a copy phase has dropped for now, for parallel-apply writeset
// hashing. nil plan -> (nil, "", nil).
func (vr *vreplicator) writesetUniqueKeys(
	ctx context.Context, tableName string, plan *TablePlan,
) (uniqueKeys [][]string, serializeReason string, err error) {
	if plan == nil {
		return nil, "", nil
	}
	definition, err := vr.getTargetTableDefinition(ctx, tableName)
	if err != nil {
		return nil, "", err
	}
	return vr.writesetUniqueKeysFromDefinition(ctx, definition, plan)
}

// writesetUniqueKeysFromDefinition is writesetUniqueKeys for a table definition
// that was just read. If the parser rejects the definition, the table's keys are
// unknown, so its transactions must run alone.
func (vr *vreplicator) writesetUniqueKeysFromDefinition(
	ctx context.Context, definition *tabletmanagerdatapb.TableDefinition, plan *TablePlan,
) (uniqueKeys [][]string, serializeReason string, err error) {
	tableSpec, err := vr.parseTableSpec(definition)
	if err != nil {
		// Don't fail: MySQL has accepted the definition, so a retry would fail in
		// the same way, and the serial applier can replicate the table.
		return nil, writesetReasonUnparsedDefinition + err.Error(), nil
	}
	// Read the deferred keys after the schema. A stream saves its keys before it
	// drops them, and deletes the saved ones after it has added them again. So a
	// key that both reads miss was added again in between, and a conflict on it
	// makes the applier fail and fall back to the serial applier. (Or the stream
	// was deleted, and nothing adds the key again.) The other way around, a key
	// that is dropped in between would be missed until the end of that stream's
	// copy.
	deferredKeys, err := vr.deferredSecondaryKeys(ctx, definition.Name)
	if err != nil {
		return nil, "", err
	}
	uniqueKeys, serializeReason = writesetUniqueKeysFromSpec(plan, tableSpec, deferredKeys)
	return uniqueKeys, serializeReason, nil
}

// deferredSecondaryKeys returns the secondary keys that streams have dropped
// from the target table for their copy phase and not added again yet (see
// stashSecondaryKeys). When several streams copy into the table, the last one to
// finish adds the keys, while the others replicate already. Its ALTER TABLE fails
// if they write a value again before they free it. Several streams can have saved
// the same key.
func (vr *vreplicator) deferredSecondaryKeys(
	ctx context.Context, tableName string,
) ([]*sqlparser.IndexDefinition, error) {
	query := fmt.Sprintf("select action from %s.%s where table_name = %s",
		sidecar.GetIdentifier(), postCopyActionTableName, encodeString(tableName))
	qr, err := vr.mysqld.FetchSuperQuery(ctx, query)
	if err != nil {
		return nil, vterrors.Wrapf(err, "failed to read the deferred secondary keys of table %s",
			tableName)
	}
	var keys []*sqlparser.IndexDefinition
	for _, row := range qr.Rows {
		var action PostCopyAction
		if err := json.Unmarshal(row[0].Raw(), &action); err != nil {
			return nil, vterrors.Wrapf(err, "failed to decode a post copy action of table %s",
				tableName)
		}
		statement, err := vr.vre.env.Parser().ParseStrictDDL(action.Task)
		if err != nil {
			return nil, vterrors.Wrapf(err, "failed to parse a post copy action of table %s",
				tableName)
		}
		alter, ok := statement.(*sqlparser.AlterTable)
		if !ok {
			return nil, vterrors.Errorf(vtrpcpb.Code_INTERNAL,
				"unexpected post copy action of table %s: %s", tableName, action.Task)
		}
		for _, option := range alter.AlterOptions {
			if addKey, ok := option.(*sqlparser.AddIndexDefinition); ok {
				keys = append(keys, addKey.IndexDefinition)
			}
		}
	}
	return keys, nil
}

// writesetReasonUnparsedDefinition, followed by the parser's error, is why a
// table whose definition on the target the parser rejects serializes (see
// writesetUniqueKeysFromDefinition).
const writesetReasonUnparsedDefinition = "the target table's definition can't be parsed: "

// The reasons that writesetUniqueKeysFromSpec returns.
const (
	writesetReasonAutoIncrement = "MySQL can generate the values of an " +
		"AUTO_INCREMENT column, which the source doesn't send or sends as nullable"
	writesetReasonUniqueWithoutIdentity = "a unique index exists without a usable " +
		"replication identity"
	writesetReasonDerivedPrimaryKey  = "the primary key is on a prefix or an expression"
	writesetReasonPrimaryKeyIdentity = "the primary key differs from the replication identity"
	writesetReasonNoPrimaryKey       = "the table has neither a primary key nor a " +
		"primary key equivalent"
	writesetReasonDerivedUniqueKey   = "a unique index is on a prefix or an expression"
	writesetReasonUniqueKeyCollation = "a unique index's collation differs between " +
		"source and target"
	writesetReasonUniqueKeyType = "a unique index's column type differs between " +
		"source and target"
)

// writesetUniqueKeysFromSpec analyzes the target table's unique secondary
// indexes, and its deferred ones (see deferredSecondaryKeys), for
// parallel-apply writeset hashing, mirroring MySQL's WRITESET
// dependency tracking (which hashes every unique key, not just the PK:
// uniqueness constraints make transactions on DIFFERENT rows order-dependent,
// e.g. one txn freeing a unique value and another claiming it).
// It returns:
//   - uniqueKeys: ordered column-name lists (lowercased, index order) of each
//     plain-column unique secondary index not covered by the identity. The
//     writeset builder emits additional conflict keys for these.
//   - serializeReason: why the table's transactions force-serialize, or ""
//     when they don't: the table carries uniqueness the hasher cannot reason
//     about — prefix or expression index columns, a PK that does not
//     match the replication identity, or unique secondaries with no usable
//     identity — or when it has neither a PK nor a PK equivalent, or when
//     the target can generate AUTO_INCREMENT values for it, in which case the
//     table's transactions force-serialize.
func writesetUniqueKeysFromSpec(
	plan *TablePlan, tableSpec *sqlparser.TableSpec, deferredKeys []*sqlparser.IndexDefinition,
) (uniqueKeys [][]string, serializeReason string) {
	if plan == nil || tableSpec == nil {
		return nil, ""
	}
	if generatesAutoIncrement(plan, tableSpec) {
		return nil, writesetReasonAutoIncrement
	}
	// No early return when the table has no secondary indexes: the primary
	// key itself still has to match the identity (no prefix or expression).
	// Unlike extractSecondaryKeys, keep the indexes that back a foreign key:
	// the FK keys do not cover a unique one when its FK is not in fkRefs (a
	// parent in another schema), or when it is a prefix index, which cannot
	// back the FK at all.
	var secondaryKeys []*sqlparser.IndexDefinition
	for _, index := range tableSpec.Indexes {
		if index != nil && index.Info != nil && index.Info.Type != sqlparser.IndexTypePrimary {
			secondaryKeys = append(secondaryKeys, index)
		}
	}
	enforcedKeys := slices.Concat(secondaryKeys, deferredKeys)

	identityCols := plan.IdentityColumns
	if len(identityCols) == 0 {
		// No usable identity but the table has secondary indexes that may
		// enforce uniqueness we cannot reason about via PK-based writeset
		// keys. Force serialization for any unique-not-null secondary so two
		// parallel inserts cannot collide at apply time.
		for _, secondaryKey := range enforcedKeys {
			if secondaryKey == nil || secondaryKey.Info == nil {
				continue
			}
			if secondaryKey.Info.IsUnique() {
				return nil, writesetReasonUniqueWithoutIdentity
			}
		}
		return nil, ""
	}

	identityColSet := make(map[string]struct{}, len(identityCols))
	for _, col := range identityCols {
		identityColSet[col] = struct{}{}
	}

	// The replication identity leaves out generated primary key columns
	// (analyzePK), and hashing the remaining columns misses no conflict, as
	// equal primary keys have equal remaining columns, so leave them out of
	// the comparison too.
	generatedColumns := make(map[string]struct{})
	for _, col := range tableSpec.Columns {
		if col != nil && col.Type != nil && col.Type.Options != nil && col.Type.Options.As != nil {
			generatedColumns[col.Name.Lowered()] = struct{}{}
		}
	}

	primaryKeyMatchesIdentity := true
	primaryKeyMatchesIdentitySet := len(identityColSet) == len(identityCols)
	primaryKeyColumnCount := 0
	hasPrimaryKey := false
	for _, index := range tableSpec.Indexes {
		if index == nil || index.Info == nil || index.Info.Type != sqlparser.IndexTypePrimary {
			continue
		}
		hasPrimaryKey = true
		var primaryKeyColumns []string
		for _, idxCol := range index.Columns {
			if idxCol.Expression != nil || idxCol.Length != nil {
				// Uniqueness over a derived value: no column list can match.
				return nil, writesetReasonDerivedPrimaryKey
			}
			colName := idxCol.Column.Lowered()
			if _, generated := generatedColumns[colName]; generated {
				continue
			}
			primaryKeyColumns = append(primaryKeyColumns, colName)
		}
		primaryKeyColumnCount = len(primaryKeyColumns)
		if primaryKeyColumnCount != len(identityCols) {
			return nil, writesetReasonPrimaryKeyIdentity
		}
		for i, colName := range primaryKeyColumns {
			if colName != identityCols[i] {
				primaryKeyMatchesIdentity = false
			}
			if _, ok := identityColSet[colName]; !ok {
				primaryKeyMatchesIdentitySet = false
			}
		}
		break
	}
	if primaryKeyColumnCount > 0 && !primaryKeyMatchesIdentity && !primaryKeyMatchesIdentitySet {
		return nil, writesetReasonPrimaryKeyIdentity
	}
	if !hasPrimaryKey && !hasUniqueIndexOnColumns(secondaryKeys, identityColSet, generatedColumns) {
		// With neither a primary key nor a PK equivalent, the identity is
		// every non-generated column, which no unique index covers, so the
		// target may have to scan the table to find the row of each UPDATE
		// and DELETE. Applied in parallel, such transactions get in each
		// other's way far beyond their writesets. MySQL's own replica
		// doesn't parallelize them by writeset either. A deferred key does
		// not count, as no row can be found by it yet.
		return nil, writesetReasonNoPrimaryKey
	}

	for _, secondaryKey := range enforcedKeys {
		if secondaryKey == nil || secondaryKey.Info == nil || !secondaryKey.Info.IsUnique() {
			continue
		}
		// A unique secondary index can only enforce conflicts beyond the
		// identity if its raw column set does not contain the identity. If
		// the index covers (id, anything-else) and id is the identity, two
		// rows with different identity values cannot collide on the index.
		// Functional expressions and prefix lengths break that reasoning
		// because uniqueness is enforced over a derived value rather than
		// the raw column, so identity uniqueness no longer implies index
		// uniqueness, and we cannot hash a faithful writeset key for them.
		indexColNames := make([]string, 0, len(secondaryKey.Columns))
		indexColSet := make(map[string]struct{}, len(secondaryKey.Columns))
		hasDerivedColumn := false
		for _, idxCol := range secondaryKey.Columns {
			if idxCol == nil {
				continue
			}
			if idxCol.Expression != nil || idxCol.Length != nil {
				hasDerivedColumn = true
				break
			}
			colName := idxCol.Column.Lowered()
			indexColNames = append(indexColNames, colName)
			indexColSet[colName] = struct{}{}
		}
		if hasDerivedColumn {
			return nil, writesetReasonDerivedUniqueKey
		}
		containsIdentity := true
		for _, col := range identityCols {
			if _, ok := indexColSet[col]; !ok {
				containsIdentity = false
				break
			}
		}
		if containsIdentity {
			// The index's column set contains all identity columns, so two
			// rows with different identities cannot collide on it. No extra
			// writeset key needed.
			continue
		}
		for _, colName := range indexColNames {
			if _, ok := plan.WritesetCollationMismatchColumns[colName]; ok {
				// The index's uniqueness is enforced under the target's
				// collation but its values hash under the streamed one:
				// target-equal values could hash apart and miss conflicts, so
				// no faithful writeset key exists for this index.
				return nil, writesetReasonUniqueKeyCollation
			}
			if _, ok := plan.WritesetTypeMismatchColumns[colName]; ok {
				// The index's uniqueness is enforced over the target's
				// normalized values but the streamed bytes hash under the
				// source's type: target-equal values could hash apart and
				// miss conflicts, so no faithful writeset key exists for
				// this index.
				return nil, writesetReasonUniqueKeyType
			}
		}
		// Each further copy of the same key would only be hashed again.
		if !slices.ContainsFunc(uniqueKeys, func(columns []string) bool {
			return slices.Equal(columns, indexColNames)
		}) {
			uniqueKeys = append(uniqueKeys, indexColNames)
		}
	}
	return uniqueKeys, ""
}

// generatesAutoIncrement reports whether the target can generate a value for the
// table's AUTO_INCREMENT column when the stream inserts a row: the source doesn't
// send the column, or it can send a NULL for it. (It can send a zero too, but the
// stream's sql_mode has NO_AUTO_VALUE_ON_ZERO.) MySQL picks the value when a
// worker runs the INSERT, so with several workers a row can get a lower value than
// one that has already committed. A reader that polls for values above the last
// one it saw would then miss it.
func generatesAutoIncrement(plan *TablePlan, tableSpec *sqlparser.TableSpec) bool {
	for _, column := range tableSpec.Columns {
		if column == nil || column.Type == nil || column.Type.Options == nil ||
			!column.Type.Options.Autoincrement {
			continue
		}
		// A table has at most one AUTO_INCREMENT column.
		return !slices.ContainsFunc(plan.Fields, func(field *querypb.Field) bool {
			return column.Name.EqualString(strings.Trim(field.Name, "`")) &&
				field.Flags&uint32(querypb.MySqlFlag_NOT_NULL_FLAG) != 0
		})
	}
	return false
}

// hasUniqueIndexOnColumns reports whether one of indexes is a unique index
// whose column set, without the generated columns, is exactly columns. The
// replication identity leaves out generated columns, as for the primary key
// in writesetUniqueKeysFromSpec. A prefix or expression index counts here;
// writesetUniqueKeysFromSpec serializes its table anyway.
func hasUniqueIndexOnColumns(
	indexes []*sqlparser.IndexDefinition, columns, generatedColumns map[string]struct{},
) bool {
	for _, index := range indexes {
		if index == nil || index.Info == nil || !index.Info.IsUnique() {
			continue
		}
		indexColumns := make(map[string]struct{}, len(index.Columns))
		for _, idxCol := range index.Columns {
			if idxCol == nil {
				continue
			}
			colName := idxCol.Column.Lowered()
			if _, generated := generatedColumns[colName]; !generated {
				indexColumns[colName] = struct{}{}
			}
		}
		if maps.Equal(indexColumns, columns) {
			return true
		}
	}
	return false
}

// killActionsConnectionTimeout bounds the single attempt to kill the
// connection executing the post copy actions when interrupted.
const killActionsConnectionTimeout = 10 * time.Second

// analyzeLockWaitTimeout bounds how long the ANALYZE TABLE at the end of a copy
// cycle waits for a metadata lock, such as one held by LOCK TABLES or LOCK
// INSTANCE FOR BACKUP, so that a lock holder can't stall the copy indefinitely.
// Its wait for the table's rows in mysql.innodb_table_stats and
// mysql.innodb_index_stats is bounded by the global innodb_lock_wait_timeout.
var analyzeLockWaitTimeout = 60 * time.Second

// execPostCopyActions executes any post copy actions recorded for the given
// table, e.g. re-adding deferred secondary keys. ctx bounds the work itself
// and typically carries the copy phase duration timeout, whose expiry must
// NOT interrupt an action already in progress (it would prevent actions that
// take longer than the copy phase duration from ever completing). stopCtx's
// cancellation means that the controller is stopping -- because the engine
// is closing or the workflow is being stopped, deleted, or updated -- and
// any in-flight action is then killed so that the controller shuts down
// promptly instead of blocking, e.g. a PRS or a workflow delete, until the
// action completes. A killed action is retried when the workflow restarts.
func (vr *vreplicator) execPostCopyActions(ctx, stopCtx context.Context, tableName string) error {
	defer vr.stats.PhaseTimings.Record("postCopyActions", time.Now())

	// Use a new DB client to avoid interfering with open transactions
	// in the shared client as DDL includes an implied commit.
	// We're also NOT using a DBA connection here because we want to be
	// sure that the work fails if the instance is somehow in READ-ONLY
	// mode.
	dbClient, err := vr.newClientConnection(ctx)
	if err != nil {
		log.Error("Unable to connect to the database when executing post copy actions",
			vr.logAttrs(
				slog.String("table", tableName),
				slog.Any("error", err),
				slog.String("error_code", vterrors.Code(err).String()),
			)...)
		return vterrors.Wrap(err, "unable to connect to the database when executing post copy actions")
	}
	defer dbClient.Close()

	query, err := sqlparser.ParseAndBind(sqlGetPostCopyActions, sqltypes.Int32BindVariable(vr.id),
		sqltypes.StringBindVariable(tableName))
	if err != nil {
		return err
	}
	qr, err := dbClient.ExecuteFetch(query, -1)
	if err != nil {
		return err
	}
	// qr should never be nil, but check anyway to be extra safe.
	if qr == nil || len(qr.Rows) == 0 {
		return nil
	}

	vr.insertLog(LogCopyStart, fmt.Sprintf("Executing %d post copy action(s) for %s table", len(qr.Rows), tableName))

	deleteAction := func(dbc *vdbClient, id int64, vid int32, tn string) error {
		delq, err := sqlparser.ParseAndBind(sqlDeletePostCopyAction, sqltypes.Int32BindVariable(vid),
			sqltypes.StringBindVariable(tn), sqltypes.Int64BindVariable(id))
		if err != nil {
			return err
		}
		if _, err := dbc.ExecuteFetch(delq, 1); err != nil {
			return fmt.Errorf("failed to delete post copy action for the %q table with id %d: %v",
				tableName, id, err)
		}
		return nil
	}

	// This could take hours, so interrupt the actions if the controller
	// stops or the engine closes. A failed/killed ALTER will be tried
	// again when the copy phase starts up again on the (new) PRIMARY.
	stopKillWatch, err := vr.killConnectionOnStop(stopCtx, dbClient, tableName,
		func(attrs ...slog.Attr) { log.Info("Interrupting post copy actions", attrs...) },
		func(attrs ...slog.Attr) {
			log.Error("Failed to kill the connection executing post copy actions", attrs...)
		})
	if err != nil {
		return err
	}
	defer stopKillWatch()

	for _, row := range qr.Named().Rows {
		select {
		// Stop any further actions if the vreplicator's context is
		// cancelled -- most likely due to hitting the
		// vreplication-copy-phase-duration
		case <-ctx.Done():
			return vterrors.Errorf(vtrpcpb.Code_CANCELED, "context has expired")
		default:
		}
		id, err := row["id"].ToInt64()
		if err != nil {
			return err
		}
		action := PostCopyAction{}
		actionBytes, err := row["action"].ToBytes()
		if err != nil {
			return err
		}
		if err := json.Unmarshal(actionBytes, &action); err != nil {
			return err
		}

		// There can be multiple vreplicators/controllers running on
		// the same tablet for the same table e.g. when doing shard
		// merges. Let's check for that and if there are still others
		// that have not finished the copy phase for the table, with
		// the same action, then we skip executing it as an individual
		// action on a table should only be done by the last vreplicator
		// to finish. We use a transaction because we select matching
		// rows with FOR UPDATE in order to serialize the execution of
		// the post copy actions for the same workflow and table.
		// This ensures that the actions are only performed once after
		// all streams have completed the copy phase for the table.
		redundant := false
		_, err = dbClient.ExecuteFetch("start transaction", 1)
		if err != nil {
			return err
		}
		vrsq, err := sqlparser.ParseAndBind(sqlGetAndLockPostCopyActionsForTable, sqltypes.StringBindVariable(tableName))
		if err != nil {
			return err
		}
		vrsres, err := dbClient.ExecuteFetch(vrsq, -1)
		if err != nil {
			return fmt.Errorf("failed to get post copy actions for the %q table: %v", tableName, err)
		}
		if vrsres != nil && len(vrsres.Rows) > 1 {
			// We have more than one planned post copy action on the table.
			for _, row := range vrsres.Named().Rows {
				vrid, err := row["vrepl_id"].ToInt32()
				if err != nil {
					return err
				}
				ctlaction := row["action"].ToString()
				// Let's make sure that it's a different controller/vreplicator
				// and that the action is the same.
				if vrid != vr.id && strings.EqualFold(ctlaction, string(actionBytes)) {
					// We know that there's another controller/vreplicator yet
					// to finish its copy phase for the table and it will perform
					// the same action on the same table when it completes, so we
					// skip doing the action and simply delete our action record
					// to mark this controller/vreplicator's post copy action work
					// as being done for the table before it finishes the copy
					// phase for the table.
					if err := deleteAction(dbClient, id, vr.id, tableName); err != nil {
						return err
					}
					redundant = true
					break
				}
			}
		}
		_, err = dbClient.ExecuteFetch("commit", 1)
		if err != nil {
			return err
		}
		if redundant {
			// Skip this action as it will be executed by a later vreplicator.
			continue
		}

		switch action.Type {
		case PostCopyActionSQL:
			log.Info("Executing post copy SQL action",
				vr.logAttrs(
					slog.String("table", tableName),
					slog.String("query", action.Task),
				)...)
			// This will return an io.EOF / MySQL CRServerLost (errno 2013)
			// error if it is killed by the monitoring goroutine.
			if _, err := dbClient.ExecuteFetch(action.Task, -1); err != nil {
				failedAlterErr := err
				// It's possible that we previously executed the ALTER but
				// the subsequent DELETE of the post_copy_action record failed.
				// For example, the context could be cancelled in-between.
				// It's also possible that the user has modified the schema on
				// the target side.
				// If we get a duplicate key/index error then let's see if the
				// index definitions that we would have added already exist in
				// the table schema and if so move forward and delete the
				// post_copy_action record.
				if sqlErr, ok := err.(*sqlerror.SQLError); ok && sqlErr.Number() == sqlerror.ERDupKeyName {
					stmt, err := vr.vre.env.Parser().ParseStrictDDL(action.Task)
					if err != nil {
						return failedAlterErr
					}
					alterStmt, ok := stmt.(*sqlparser.AlterTable)
					if !ok {
						return failedAlterErr
					}
					currentSKs, err := vr.getTableSecondaryKeys(ctx, tableName)
					if err != nil {
						return failedAlterErr
					}
					if len(currentSKs) < len(alterStmt.AlterOptions) {
						return failedAlterErr
					}
					for _, alterOption := range alterStmt.AlterOptions {
						addKey, ok := alterOption.(*sqlparser.AddIndexDefinition)
						if !ok {
							return failedAlterErr
						}
						found := false
						for _, currentSK := range currentSKs {
							if sqlparser.Equals.RefOfIndexDefinition(addKey.IndexDefinition, currentSK) {
								found = true
								break
							}
						}
						if !found {
							return failedAlterErr
						}
					}
					// All of the keys we wanted to add in the ALTER already
					// exist in the live table schema.
				} else {
					return failedAlterErr
				}
			}
			if err := deleteAction(dbClient, id, vr.id, tableName); err != nil {
				return err
			}
		default:
			return fmt.Errorf("unsupported post copy action type: %v", action.Type)
		}
	}

	vr.insertLog(LogCopyStart, fmt.Sprintf("Completed all post copy actions for %s table", tableName))

	return nil
}

// killConnectionOnStop watches for the cancellations which indicate that the
// controller is stopping: engine shutdown (tablet shutdown or transition) or
// controller stop (the workflow is being stopped, deleted, or updated). If
// either happens before the returned function is called, it KILLs dbClient's
// connection, using a DBA connection, so that any in-flight statement on it
// (e.g. an ALTER, or an ANALYZE TABLE waiting for a lock) is aborted and any
// subsequent statement on the connection fails immediately. Without this we
// could e.g. cause a PRS to fail as the running statement will block setting
// [super_]read_only, or cause a workflow delete to time out as the engine
// cannot process it until the controller has stopped. logInterrupt and
// logKillFailed log, with the given attributes, when it interrupts the work
// done on the connection and when that fails. The caller must call the returned
// function once that work is done.
func (vr *vreplicator) killConnectionOnStop(stopCtx context.Context, dbClient *vdbClient, tableName string, logInterrupt, logKillFailed func(attrs ...slog.Attr)) (func(), error) {
	// Save our connection ID so we can use it to easily KILL any
	// running SQL statement we may execute later if needed.
	idqr, err := dbClient.ExecuteFetch("select connection_id()", 1)
	if err != nil {
		return nil, err
	}
	// qr should never be nil, but check anyway to be extra safe.
	if idqr == nil || len(idqr.Rows) != 1 {
		return nil, vterrors.Errorf(vtrpcpb.Code_INTERNAL, "unexpected number of rows returned (%d) from connection_id() query", len(idqr.Rows))
	}
	connID, err := idqr.Rows[0][0].ToInt64()
	if err != nil || connID == 0 {
		return nil, vterrors.Errorf(vtrpcpb.Code_INTERNAL, "unexpected result (%d) from connection_id() query, error: %v", connID, err)
	}

	done := make(chan struct{})
	// killConnection is deliberately independent of which statement --
	// if any -- is currently executing so that a cancellation which
	// arrives between statements cannot be lost.
	killConnection := func() error {
		// The attempt is bounded: the connection setup honors the
		// context, and if the KILL query itself stalls the goroutine
		// below closes the connection, which unblocks it. We don't
		// parent this context on the ones whose cancellation got us
		// here -- they are already done -- but we keep their values.
		killCtx, cancel := context.WithTimeout(context.WithoutCancel(stopCtx), killActionsConnectionTimeout)
		defer cancel()
		killdbc, err := vr.mysqld.GetDbaConnection(killCtx)
		if err != nil {
			// Only ever logged: keep it on one line, which a wrapped vterrors
			// error's %v formatting is not.
			return fmt.Errorf("unable to connect to the database when attempting to kill the connection: %v", err)
		}
		defer killdbc.Close()
		go func() {
			// killCtx is always cancelled when the attempt returns, so
			// this goroutine cannot leak. Close is idempotent and safe
			// to call concurrently with an in-flight query.
			<-killCtx.Done()
			killdbc.Close()
		}()
		_, kerr := killdbc.ExecuteFetch(fmt.Sprintf("kill %d", connID), 1, false)
		return kerr
	}
	go func() {
		var reason string
		select {
		// Only kill the connection if the engine is closing or the
		// controller is stopping.
		case <-vr.vre.ctx.Done():
			reason = "the engine is closing"
		case <-stopCtx.Done():
			reason = "the controller is stopping"
		case <-done:
			// We're done, so no longer need to listen for cancellation.
			return
		}
		logInterrupt(vr.logAttrs(
			slog.String("table", tableName),
			slog.String("reason", reason),
		)...)
		// We make a single kill attempt: retrying a failed kill could
		// exhaust DB connections when the DBA path is stalled -- the
		// very state a failed kill tends to indicate. On failure we log
		// the error and leave the in-flight statement to complete, as it
		// would have before the interruption support existed, and the
		// interrupted operation can be retried by the user/caller.
		if err := killConnection(); err != nil {
			logKillFailed(vr.logAttrs(
				slog.String("table", tableName),
				slog.Any("error", err),
			)...)
		}
	}()
	return func() { close(done) }, nil
}

// analyzeTableIfStatsAutoRecalcDisabled runs ANALYZE TABLE on an InnoDB target
// table whose persistent statistics are not recalculated automatically: because
// it was created with STATS_AUTO_RECALC=0 like its source, or because it leaves
// the option at its default and innodb_stats_auto_recalc is off. InnoDB saves
// empty statistics for such a table when it is created and never refreshes them
// on its own, so after a restart the optimizer would see an empty table. ANALYZE
// TABLE is written to the binary log, so the target's replicas refresh their
// statistics too. This is best effort: a failure is logged and does not fail
// the copy. stopCtx is cancelled when the controller stops, not when a copy
// phase cycle ends.
//
// It returns true if the table needed analyzing but the controller stopped or
// the engine closed, so the ANALYZE TABLE may not have run. A copy that can
// resume then keeps the table's copy state, so that the table is analyzed when
// the copy resumes.
func (vr *vreplicator) analyzeTableIfStatsAutoRecalcDisabled(stopCtx context.Context, tableName string) bool {
	tableAttrs := vr.logAttrs(slog.String("table", tableName))
	errAttrs := func(err error) []slog.Attr {
		return slices.Concat(tableAttrs, []slog.Attr{slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String())})
	}
	// Failures also go to the workflow's log, where Workflow show surfaces
	// them, as a table that isn't analyzed can keep empty statistics.
	optionsFailed := func(err error) bool {
		log.Warn("Unable to check the table options", errAttrs(err)...)
		vr.insertLog(LogMessage, fmt.Sprintf("Unable to check whether the %s table needs ANALYZE TABLE to refresh its statistics: %v", tableName, err))
		return false
	}
	dbName := vr.dbClient.DBName()
	query, err := sqlparser.ParseAndBind(sqlGetTableStatsAutoRecalc, sqltypes.StringBindVariable(dbName), sqltypes.StringBindVariable(tableName))
	if err != nil {
		return optionsFailed(err)
	}
	qr, err := vr.dbClient.ExecuteFetch(query, 1)
	if err != nil {
		return optionsFailed(err)
	}
	if len(qr.Rows) == 0 || len(qr.Rows[0]) != 4 {
		return false
	}
	// STATS_AUTO_RECALC applies only to InnoDB's persistent statistics. Other
	// engines don't have them, and InnoDB recalculates transient statistics on
	// its own. A table's STATS_PERSISTENT and STATS_AUTO_RECALC options override
	// innodb_stats_persistent and innodb_stats_auto_recalc; create_options shows
	// them only when they aren't DEFAULT.
	row := qr.Rows[0]
	if !strings.EqualFold(row[0].ToString(), "InnoDB") {
		return false
	}
	createOptions := strings.ToLower(row[1].ToString())
	enabled := func(option string, global sqltypes.Value) bool {
		switch {
		case strings.Contains(createOptions, option+"=0"):
			return false
		case strings.Contains(createOptions, option+"=1"):
			return true
		default:
			return global.ToString() != "0"
		}
	}
	if !enabled("stats_persistent", row[2]) || enabled("stats_auto_recalc", row[3]) {
		return false
	}
	stopping := func() bool {
		return stopCtx.Err() != nil || vr.vre.ctx.Err() != nil
	}
	if stopping() {
		return true
	}
	warnUnableToConnect := func(attrs ...slog.Attr) { log.Warn("Unable to connect to the database to analyze the table", attrs...) }
	warnUnableToAnalyze := func(attrs ...slog.Attr) { log.Warn("Unable to analyze the table", attrs...) }
	// failed returns whether the controller stopped or the engine closed, which
	// kill the ANALYZE TABLE. Otherwise it logs the failure with logFailure and
	// records the cause in the workflow's log.
	failed := func(logFailure func(attrs ...slog.Attr), cause string, attrs []slog.Attr) bool {
		if stopping() {
			log.Info("The table was not analyzed, as the controller stopped", attrs...)
			return true
		}
		logFailure(attrs...)
		vr.insertLog(LogMessage, fmt.Sprintf("Unable to analyze the %s table, so its statistics may stay empty until a later copy cycle analyzes it or ANALYZE TABLE is run on it: %s", tableName, cause))
		return false
	}
	// ANALYZE TABLE causes an implicit commit, so use a new connection to not
	// interfere with any transaction open on the shared one.
	analyzeConn, err := vr.newClientConnection(stopCtx)
	if err != nil {
		return failed(warnUnableToConnect, err.Error(), errAttrs(err))
	}
	defer analyzeConn.Close()
	// Bound the metadata lock wait; a timeout comes back as a failure row. The
	// setting is not binlogged, so a replica applies the ANALYZE TABLE under its
	// own lock_wait_timeout, as it does any DDL.
	if _, err := analyzeConn.ExecuteFetch(fmt.Sprintf("set @@session.lock_wait_timeout = %d", int64(analyzeLockWaitTimeout/time.Second)), 0); err != nil {
		return failed(warnUnableToAnalyze, err.Error(), errAttrs(err))
	}
	// ANALYZE TABLE can wait for a lock on the table, so interrupt it if the
	// controller stops or the engine closes.
	stopKillWatch, err := vr.killConnectionOnStop(stopCtx, analyzeConn, tableName,
		func(attrs ...slog.Attr) { log.Info("Interrupting ANALYZE TABLE", attrs...) },
		func(attrs ...slog.Attr) { log.Error("Failed to kill the connection executing ANALYZE TABLE", attrs...) })
	if err != nil {
		return failed(warnUnableToAnalyze, err.Error(), errAttrs(err))
	}
	defer stopKillWatch()
	analyze := "analyze table " + sqlescape.EscapeID(dbName) + "." + sqlescape.EscapeID(tableName)
	analyzeResult, err := analyzeConn.ExecuteFetch(analyze, 10)
	if err != nil {
		return failed(warnUnableToAnalyze, err.Error(), errAttrs(err))
	}
	// ANALYZE TABLE reports most failures as rows rather than as an error: a
	// missing table as an error row, and a lock wait timeout on the table's
	// row in mysql.innodb_table_stats as a status row with "Operation failed".
	// Its columns are Table, Op, Msg_type and Msg_text. So the table was
	// analyzed only if it reports status OK.
	analyzed := false
	var result []string
	for _, row := range analyzeResult.Rows {
		if len(row) != 4 {
			continue
		}
		msgType, msgText := row[2].ToString(), row[3].ToString()
		if strings.EqualFold(msgType, "status") && strings.EqualFold(msgText, "OK") {
			analyzed = true
		}
		result = append(result, msgType+": "+msgText)
	}
	if !analyzed {
		cause := strings.Join(result, "; ")
		return failed(warnUnableToAnalyze, cause, slices.Concat(tableAttrs, []slog.Attr{slog.String("result", cause)}))
	}
	log.Info("Analyzed the table, as InnoDB does not recalculate its statistics automatically", tableAttrs...)
	return false
}

// supportsDeferredSecondaryKeys tells you if related work should be done
// for the workflow. Deferring secondary index generation is only supported
// with MoveTables, Migrate, and Reshard.
func (vr *vreplicator) supportsDeferredSecondaryKeys() bool {
	return vr.WorkflowType == int32(binlogdatapb.VReplicationWorkflowType_MoveTables) ||
		vr.WorkflowType == int32(binlogdatapb.VReplicationWorkflowType_Migrate) ||
		vr.WorkflowType == int32(binlogdatapb.VReplicationWorkflowType_Reshard)
}

func (vr *vreplicator) newClientConnection(ctx context.Context) (*vdbClient, error) {
	dbc := vr.vre.dbClientFactoryFiltered()
	if err := dbc.Connect(); err != nil {
		return nil, vterrors.Wrap(err, "can't connect to database")
	}
	dbClient := newVDBClient(dbc, vr.stats, vr.workflowConfig.RelayLogMaxItems)
	if _, err := vr.setSQLMode(ctx, dbClient); err != nil {
		return nil, vterrors.Wrap(err, "failed to set sql_mode")
	}
	if err := vr.clearFKCheck(dbClient); err != nil {
		return nil, vterrors.Wrap(err, "failed to clear foreign key check")
	}
	if err := vr.clearFKRestrict(dbClient); err != nil {
		return nil, vterrors.Wrap(err, "failed to clear foreign key restriction")
	}
	return dbClient, nil
}

// setExistingRowsCopied deals with the case where another tablet started
// the workflow and a reparent occurred, and now that we manage the
// workflow, we need to read the rows_copied that already exists and add
// them to our counter, otherwise it will look like the reparent wiped all the
// rows_copied. So in the event that our CopyRowCount counter is zero, and
// the existing rows_copied in the vreplication table is not, copy the value of
// vreplication.rows_copied into our CopyRowCount.
func (vr *vreplicator) setExistingRowsCopied() {
	if vr.stats.CopyRowCount.Get() == 0 {
		rowsCopiedExisting, err := vr.readExistingRowsCopied(vr.id)
		if err != nil {
			log.Warn("Failed to read existing rows copied value",
				vr.logAttrs(
					slog.Any("error", err),
					slog.String("error_code", vterrors.Code(err).String()),
				)...)
		} else if rowsCopiedExisting != 0 {
			log.Info("Resuming the vreplication workflow started on another tablet, setting rows copied counter",
				vr.logAttrs(
					slog.Int64("rows_copied", rowsCopiedExisting),
				)...)
			vr.stats.CopyRowCount.Set(rowsCopiedExisting)
		}
	}
}

func (vr *vreplicator) readExistingRowsCopied(id int32) (int64, error) {
	query, err := sqlparser.ParseAndBind(`SELECT rows_copied FROM _vt.vreplication WHERE id=%a`,
		sqltypes.Int32BindVariable(id),
	)
	if err != nil {
		return 0, err
	}
	r, err := vr.dbClient.Execute(query)
	if err != nil {
		return 0, err
	}
	if len(r.Rows) != 1 {
		return 0, vterrors.Errorf(vtrpcpb.Code_INTERNAL, "did not get expected single row value when getting rows_copied for workflow id: %d", id)
	}
	return r.Rows[0][0].ToInt64()
}
