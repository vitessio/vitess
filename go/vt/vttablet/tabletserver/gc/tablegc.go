/*
Copyright 2020 The Vitess Authors.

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

package gc

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/spf13/pflag"

	"vitess.io/vitess/go/mysql/capabilities"
	"vitess.io/vitess/go/mysql/sqlerror"

	"vitess.io/vitess/go/sqlescape"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/timer"
	"vitess.io/vitess/go/vt/dbconnpool"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/schema"
	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/utils"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/connpool"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/tabletenv"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/base"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/throttlerapp"
)

const (
	// evacHours is a hard coded, reasonable time for a table to spend in EVAC state
	evacHours = 72
)

var (
	checkInterval                 = 1 * time.Hour
	purgeReentranceInterval       = 1 * time.Minute
	nextPurgeReentry              = 1 * time.Second
	checkTablesReentryMinInterval = 10 * time.Second
	NextChecksIntervals           = []time.Duration{time.Second, checkTablesReentryMinInterval + 5*time.Second}
	gcLifecycle                   = "hold,purge,evac,drop"
)

func init() {
	servenv.OnParseFor("vtcombo", registerGCFlags)
	servenv.OnParseFor("vttablet", registerGCFlags)
}

func registerGCFlags(fs *pflag.FlagSet) {
	// checkInterval marks the interval between looking for tables in mysql server/schema
	utils.SetFlagDurationVar(fs, &checkInterval, "gc-check-interval", checkInterval, "Interval between garbage collection checks")
	// purgeReentranceInterval marks the interval between searching tables to purge
	utils.SetFlagDurationVar(fs, &purgeReentranceInterval, "gc-purge-check-interval", purgeReentranceInterval, "Interval between purge discovery checks")
	// gcLifecycle is the sequence of steps the table goes through in the process of getting dropped
	utils.SetFlagStringVar(fs, &gcLifecycle, "table-gc-lifecycle", gcLifecycle, "States for a DROP TABLE garbage collection cycle. Default is 'hold,purge,evac,drop', use any subset ('drop' implicitly always included)")
}

var (
	// The table name is escaped by the caller with sqlescape.EscapeID before it is
	// written into %a, which sqlparser.BuildParsedQuery does verbatim. The name
	// passed schema.AnalyzeGCTableName, but that is no guarantee: its [0-f] ranges
	// also accept punctuation such as ';' and the back quote.
	sqlPurgeTable   = `delete from %a limit 50`
	sqlShowVtTables = `show full tables like '\_vt\_%'`
	sqlDropTable    = "drop table if exists %a"
	sqlDropView     = "drop view if exists %a"
)

type gcTable struct {
	tableName   string
	isBaseTable bool
}

// transitionRequest encapsulates a request to transition a table to next state
type transitionRequest struct {
	fromTableName string
	isBaseTable   bool
	toGCState     schema.TableGCState
	uuid          string
}

// logAttrs returns the attributes that identify the transition in log
// records, followed by attrs.
func (t *transitionRequest) logAttrs(attrs ...slog.Attr) []slog.Attr {
	return append([]slog.Attr{
		slog.String("table", t.fromTableName),
		slog.Bool("is_base_table", t.isBaseTable),
		slog.String("to_gc_state", string(t.toGCState)),
		slog.String("uuid", t.uuid),
	}, attrs...)
}

// TableGC is the main entity in the table garbage collection mechanism.
// This service "garbage collects" tables:
// - it checks for magically-named tables (e.g. _vt_EVAC_f6338b2af8af11eaa210f875a4d24e90_20200920063522)
// - it analyzes a table's state from its name
// - it applies operations on the table (namely purge for PURGE tables)
// - when due time, it transitions a table (via RENAME TABLE) to the next state
// - finally, it issues a DROP TABLE
// The sequence of steps is controlled by the command line variable --table-gc-lifecycle
type TableGC struct {
	keyspace string
	shard    string
	dbName   string

	isOpen          int64
	cancelOperation context.CancelFunc

	purgeReentranceFlag atomic.Int64
	readReentranceFlag  atomic.Int64
	checkRequestChan    chan bool

	throttlerClient *throttle.Client

	env  tabletenv.Env
	pool *connpool.Pool
	ts   *topo.Server

	stateMutex sync.Mutex
	purgeMutex sync.Mutex

	purgingTables map[string]bool
	// lifecycleStates indicates what states a GC table goes through. The user can set
	// this with --table-gc-lifecycle, such that some states can be skipped.
	lifecycleStates map[schema.TableGCState]bool
}

type capabilityConn interface {
	ExecuteFetch(query string, maxrows int, wantfields bool) (*sqltypes.Result, error)
	SupportsCapability(capabilities.FlavorCapability) (bool, error)
}

// Status published some status values from the collector
type Status struct {
	Keyspace string
	Shard    string

	IsOpen bool

	purgingTables []string
}

// NewTableGC creates a table collector
func NewTableGC(env tabletenv.Env, ts *topo.Server, lagThrottler *throttle.Throttler) *TableGC {
	collector := &TableGC{
		throttlerClient: throttle.NewBackgroundClient(lagThrottler, throttlerapp.TableGCName, base.UndefinedScope),
		isOpen:          0,

		env: env,
		ts:  ts,
		pool: connpool.NewPool(env, "TableGCPool", tabletenv.ConnPoolConfig{
			Size:        2,
			IdleTimeout: env.Config().OltpReadPool.IdleTimeout,
		}),

		purgingTables:    map[string]bool{},
		checkRequestChan: make(chan bool),
	}

	return collector
}

// InitDBConfig initializes keyspace and shard
func (collector *TableGC) InitDBConfig(keyspace, shard, dbName string) {
	log.Info("TableGC: init")
	collector.keyspace = keyspace
	collector.shard = shard
	collector.dbName = dbName
}

// Open opens database pool and initializes the schema
func (collector *TableGC) Open() (err error) {
	collector.stateMutex.Lock()
	defer collector.stateMutex.Unlock()
	if collector.isOpen > 0 {
		// already open
		return nil
	}
	if !collector.env.Config().EnableTableGC {
		return nil
	}

	collector.lifecycleStates, err = schema.ParseGCLifecycle(gcLifecycle)
	if err != nil {
		return fmt.Errorf("Error parsing --table-gc-lifecycle flag: %+v", err)
	}

	log.Info("TableGC: opening")
	collector.pool.Open(collector.env.Config().DB.AllPrivsWithDB(), collector.env.Config().DB.DbaWithDB(), collector.env.Config().DB.AppDebugWithDB())
	atomic.StoreInt64(&collector.isOpen, 1)

	conn, err := dbconnpool.NewDBConnection(context.Background(), collector.env.Config().DB.AllPrivsWithDB())
	if err != nil {
		return err
	}
	defer conn.Close()
	collector.lifecycleStates, err = adjustLifecycleForFastDrops(conn, collector.lifecycleStates)
	if err != nil {
		return err
	}
	lifecycleStates := make([]string, 0, len(collector.lifecycleStates))
	for state := range collector.lifecycleStates {
		lifecycleStates = append(lifecycleStates, string(state))
	}
	sort.Strings(lifecycleStates)
	log.Info("TableGC: MySQL version and lifecycle states",
		slog.String("mysql_version", conn.ServerVersion),
		slog.Any("lifecycle_states", lifecycleStates),
	)

	ctx := context.Background()
	ctx, collector.cancelOperation = context.WithCancel(ctx)
	go collector.operate(ctx)

	return nil
}

// adjustLifecycleForFastDrops adjusts the default lifecycle phases because MySQL 8.0.23 and onwards
// supports fast DROP TABLE operations. This means we don't have to go through the purge & evac
// cycles: once the table has been held for long enough, we can just move on to dropping it. Dropping
// a large table in 8.0.23 is expected to take several seconds, and should not block other queries
// or place any locks on the buffer pool.
func adjustLifecycleForFastDrops(conn capabilityConn, lifecycleStates map[schema.TableGCState]bool) (map[schema.TableGCState]bool, error) {
	if len(lifecycleStates) == 0 {
		return lifecycleStates, nil
	}

	serverSupportsFastDrops, err := conn.SupportsCapability(capabilities.FastDropTableFlavorCapability)
	if err != nil {
		return lifecycleStates, err
	}
	if !serverSupportsFastDrops {
		return lifecycleStates, nil
	}

	// Unfortunately you can still encounter problems if the Adaptive Hash Indexes are enabled: https://bugs.mysql.com/bug.php?id=113312
	// So if AHI is enabled, we cannot safely skip PURGE and EVAC even on MySQL versions that support fast DROP TABLE.
	res, err := conn.ExecuteFetch("SELECT variable_value FROM performance_schema.global_variables WHERE variable_name = 'innodb_adaptive_hash_index'", 1, false)
	if err != nil {
		return nil, vterrors.Wrap(err, "failed to check innodb_adaptive_hash_index setting")
	}
	if res == nil || len(res.Rows) == 0 || len(res.Rows[0]) == 0 {
		return nil, errors.New("failed to check innodb_adaptive_hash_index setting: unexpected result")
	}
	if strings.ToLower(res.Rows[0][0].ToString()) == "on" {
		return lifecycleStates, nil
	}

	updated := make(map[schema.TableGCState]bool, len(lifecycleStates))
	maps.Copy(updated, lifecycleStates)
	delete(updated, schema.PurgeTableGCState)
	delete(updated, schema.EvacTableGCState)
	return updated, nil
}

// Close frees resources
func (collector *TableGC) Close() {
	log.Info("TableGC - started execution of Close. Acquiring initMutex lock")
	collector.stateMutex.Lock()
	defer collector.stateMutex.Unlock()
	log.Info("TableGC - acquired lock")
	if collector.isOpen == 0 {
		log.Info("TableGC - no collector is open")
		// not open
		return
	}

	log.Info("TableGC: closing")
	if collector.cancelOperation != nil {
		collector.cancelOperation()
	}
	log.Info("TableGC - closing pool")
	collector.pool.Close()
	atomic.StoreInt64(&collector.isOpen, 0)
	log.Info("TableGC - finished execution of Close")
}

// RequestChecks requests that the GC will do a table check right away, as well as in a few seconds.
// Calling this function is useful to modules that are performing operations that affect GC tables. Those modules
// _know_ that changes have been made, and now have a way to tell TableGC: "please take a look asap rather
// than in the next hour".
func (collector *TableGC) RequestChecks() {
	for _, d := range NextChecksIntervals {
		time.AfterFunc(d, func() { collector.checkRequestChan <- true })
	}
}

// operate is the main entry point for the table garbage collector operation and logic.
func (collector *TableGC) operate(ctx context.Context) {
	dropTablesChan := make(chan *gcTable)
	purgeRequestsChan := make(chan bool)
	transitionRequestsChan := make(chan *transitionRequest)

	tickers := [](*timer.SuspendableTicker){}
	addTicker := func(d time.Duration) *timer.SuspendableTicker {
		t := timer.NewSuspendableTicker(d, false)
		tickers = append(tickers, t)
		return t
	}
	tableCheckTicker := addTicker(checkInterval)
	purgeReentranceTicker := addTicker(purgeReentranceInterval)

	for _, t := range tickers {
		defer t.Stop()
		// since we just started the tickers now, speed up the ticks by forcing an immediate tick
		go t.TickNow()
	}

	log.Info("TableGC: operating")
	for {
		select {
		case <-ctx.Done():
			log.Info("TableGC: done operating")
			return
		case <-collector.checkRequestChan:
			// Got a request to check tables. Probably some event took place and we will
			// find something new to do.
			go tableCheckTicker.TickNow()
		case <-tableCheckTicker.C:
			if err := collector.readAndCheckTables(ctx, dropTablesChan, transitionRequestsChan); err != nil {
				log.Error("TableGC: error reading and checking tables", slog.Any("error", err))
			}
		case <-purgeReentranceTicker.C:
			// relay the request, unless operate exits first and nothing will ever read it
			go func() {
				select {
				case purgeRequestsChan <- true:
				case <-ctx.Done():
				}
			}()
		case <-purgeRequestsChan:
			go func() {
				tableName, err := collector.purge(ctx)
				if err != nil {
					log.Error("TableGC: error purging table", slog.String("table", tableName), slog.Any("error", err))
					return
				}
				if tableName == "" {
					// No table purged (or at least not to completion)
					// Either because there _is_ nothing to purge, or because PURGE isn't a handled state
					return
				}
				// The table has been purged! Let's move the table into the next phase:
				_, _, uuid, _, _ := schema.AnalyzeGCTableName(tableName)
				collector.submitTransitionRequest(ctx, transitionRequestsChan, schema.PurgeTableGCState, tableName, true, uuid)
				collector.removePurgingTable(tableName)
				// Chances are, there's more tables waiting to be purged. Let's speed things by
				// requesting another purge, instead of waiting a full purgeReentranceInterval cycle
				purgeReentranceTicker.TickAfter(nextPurgeReentry)
			}()
		case dropTable := <-dropTablesChan:
			log.Info("TableGC: found table in dropTablesChan", slog.String("table", dropTable.tableName))
			if err := collector.dropTable(ctx, dropTable.tableName, dropTable.isBaseTable); err != nil {
				log.Error("TableGC: error dropping table", slog.String("table", dropTable.tableName), slog.Any("error", err))
			}
		case transition := <-transitionRequestsChan:
			log.Info("TableGC: transitionRequestsChan", transition.logAttrs()...)
			if err := collector.transitionTable(ctx, transition); err != nil {
				log.Error("TableGC: error transitioning table", transition.logAttrs(slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))...)
			}
		}
	}
}

// nextState evaluates what the next state should be, given a state; this takes into account
// lifecycleStates (as generated by user supplied --table-gc-lifecycle flag)
func (collector *TableGC) nextState(fromState schema.TableGCState) *schema.TableGCState {
	var state schema.TableGCState
	switch fromState {
	case schema.HoldTableGCState:
		state = schema.PurgeTableGCState
	case schema.PurgeTableGCState:
		state = schema.EvacTableGCState
	case schema.EvacTableGCState:
		state = schema.DropTableGCState
	case schema.DropTableGCState:
		return nil
	default:
		return nil
	}
	if _, ok := collector.lifecycleStates[state]; !ok {
		return collector.nextState(state)
	}
	return &state
}

// generateTansition creates a transition request, based on current state and taking configured lifecycleStates
// into consideration (we may skip some states)
func (collector *TableGC) generateTansition(ctx context.Context, fromState schema.TableGCState, fromTableName string, isBaseTable bool, uuid string) *transitionRequest {
	nextState := collector.nextState(fromState)
	if nextState == nil {
		return nil
	}
	return &transitionRequest{
		fromTableName: fromTableName,
		isBaseTable:   isBaseTable,
		toGCState:     *nextState,
		uuid:          uuid,
	}
}

// submitTransitionRequest generates and queues a transition request for a given table
func (collector *TableGC) submitTransitionRequest(ctx context.Context, transitionRequestsChan chan<- *transitionRequest, fromState schema.TableGCState, fromTableName string, isBaseTable bool, uuid string) {
	log.Info("TableGC: submitting transition request", slog.String("table", fromTableName))
	go func() {
		transition := collector.generateTansition(ctx, fromState, fromTableName, isBaseTable, uuid)
		if transition != nil {
			select {
			case transitionRequestsChan <- transition:
			case <-ctx.Done():
			}
		}
	}()
}

// shouldTransitionTable checks if the given table is a GC table and if it's time to transition it to next state
func (collector *TableGC) shouldTransitionTable(tableName string) (shouldTransition bool, state schema.TableGCState, uuid string, err error) {
	isGCTable, state, uuid, t, err := schema.AnalyzeGCTableName(tableName)
	if err != nil {
		return false, state, uuid, err
	}
	if !isGCTable {
		// irrelevant table
		return false, state, uuid, nil
	}
	if _, ok := collector.lifecycleStates[state]; ok {
		// this state is in our expected lifecycle. Let's check table's time hint:
		timeNow := time.Now().UTC()
		if timeNow.Before(t) {
			// not yet time to operate on this table
			return false, state, uuid, nil
		}
		// If the state is not in our expected lifecycle, we ignore the time hint and just move it to the next phase
	}
	return true, state, uuid, nil
}

// readAndCheckTables is the routine check for which GC tables exist, and which of those need to transition
// into the next state. The function is non-reentrant, and poses a minimal duration between any two executions.
func (collector *TableGC) readAndCheckTables(
	ctx context.Context,
	dropTablesChan chan<- *gcTable,
	transitionRequestsChan chan<- *transitionRequest,
) (err error) {
	if !collector.readReentranceFlag.CompareAndSwap(0, 1) {
		// An instance of this function is already running
		return nil
	}
	defer time.AfterFunc(checkTablesReentryMinInterval, func() {
		collector.readReentranceFlag.Store(0)
	})

	log.Info("TableGC: readAndCheckTables")
	gcTables, err := collector.readTables(ctx)
	if err != nil {
		return fmt.Errorf("TableGC: error while reading tables: %+v", err)
	}
	if err := collector.checkTables(ctx, gcTables, dropTablesChan, transitionRequestsChan); err != nil {
		return err
	}
	return nil
}

// readTables reads the list of _vt_% tables from the database
func (collector *TableGC) readTables(ctx context.Context) (gcTables []*gcTable, err error) {
	conn, err := collector.pool.Get(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer conn.Recycle()

	res, err := conn.Conn.Exec(ctx, sqlShowVtTables, -1, true)
	if err != nil {
		return nil, err
	}

	for _, row := range res.Rows {
		tableName := row[0].ToString()
		tableType := row[1].ToString()
		isBaseTable := (tableType == "BASE TABLE")
		gcTables = append(gcTables, &gcTable{tableName: tableName, isBaseTable: isBaseTable})
	}
	return gcTables, nil
}

// checkTables looks for potential GC tables in the MySQL server+schema.
// It lists _vt_% tables, then filters through those which are due-date.
// It then applies the necessary operation per table.
func (collector *TableGC) checkTables(ctx context.Context, gcTables []*gcTable, dropTablesChan chan<- *gcTable, transitionRequestsChan chan<- *transitionRequest) error {
	for i := range gcTables {
		table := gcTables[i] // we capture as local variable as we will later use this in a goroutine
		shouldTransition, state, uuid, err := collector.shouldTransitionTable(table.tableName)
		if err != nil {
			log.Error("TableGC: error while checking tables", slog.String("table", table.tableName), slog.Any("error", err))
			continue
		}
		if !shouldTransition {
			// irrelevant table
			continue
		}

		log.Info("TableGC: will operate on table", slog.String("table", table.tableName))

		if state == schema.HoldTableGCState {
			// Hold period expired. Moving to next state
			collector.submitTransitionRequest(ctx, transitionRequestsChan, state, table.tableName, table.isBaseTable, uuid)
		}
		if state == schema.PurgeTableGCState {
			if table.isBaseTable {
				// This table needs to be purged. Make sure to enlist it (we may already have)
				if !collector.addPurgingTable(table.tableName) {
					collector.submitTransitionRequest(ctx, transitionRequestsChan, state, table.tableName, table.isBaseTable, uuid)
				}
			} else {
				// This is a view. We don't need to delete rows from views. Just transition into next phase
				collector.submitTransitionRequest(ctx, transitionRequestsChan, state, table.tableName, table.isBaseTable, uuid)
			}
		}
		if state == schema.EvacTableGCState {
			// This table was in EVAC state for the required period. It will transition into DROP state
			collector.submitTransitionRequest(ctx, transitionRequestsChan, state, table.tableName, table.isBaseTable, uuid)
		}
		if state == schema.DropTableGCState {
			// This table needs to be dropped immediately.
			go func() {
				select {
				case dropTablesChan <- table:
				case <-ctx.Done():
				}
			}()
		}
	}

	return nil
}

// purge continuously purges rows from a table.
// This function is non-reentrant: there's only one instance of this function running at any given time.
// A timer keeps calling this function, so if it bails out (e.g. on error) it will later resume work
func (collector *TableGC) purge(ctx context.Context) (tableName string, err error) {
	if !collector.purgeReentranceFlag.CompareAndSwap(0, 1) {
		// An instance of this function is already running
		return "", nil
	}
	defer collector.purgeReentranceFlag.Store(0)

	tableName, found := collector.nextTableToPurge()
	if !found {
		// Nothing do do here...
		return "", nil
	}

	conn, err := dbconnpool.NewDBConnection(ctx, collector.env.Config().DB.DbaWithDB())
	if err != nil {
		return tableName, err
	}
	defer conn.Close()

	// Disable binary logging, re-enable afterwards
	// The idea is that DROP TABLE can be expensive, on the primary, if the table is not empty.
	// However, on replica the price is not as high. Therefore, we only purge the rows on the primary.
	// This saves a lot of load from the replication stream, avoiding excessive lags. It also
	// avoids excessive IO on the replicas.
	// (note that the user may skip the PURGE step if they want, but the step is on by default)

	// However, disabling SQL_LOG_BIN requires SUPER privileges, and we don't know that we have that.
	// Any externally managed database might not give SUPER privileges to the vitess accounts, and this is known to be the case for Amazon Aurora.
	// We therefore disable log bin on best-effort basis. The logic is still fine and sound if binary logging
	// is left enabled. We just lose some optimization.
	disableLogBin := func() (bool, error) {
		_, err := conn.ExecuteFetch("SET sql_log_bin = OFF", 0, false)
		if err == nil {
			return true, nil
		}
		if merr, ok := err.(*sqlerror.SQLError); ok {
			if merr.Num == sqlerror.ERSpecifiedAccessDenied {
				// We do not have privileges to disable binary logging. That's fine, we're on best effort,
				// so we're going to silently ignore this error.
				return false, nil
			}
		}
		// We do not tolerate other errors, though.
		return false, err
	}
	sqlLogBinDisabled, err := disableLogBin()
	if err != nil {
		return tableName, err
	}

	defer func() {
		if sqlLogBinDisabled && !conn.IsClosed() {
			if _, err := conn.ExecuteFetch("SET sql_log_bin = ON", 0, false); err != nil {
				log.Error("TableGC: error setting sql_log_bin = ON", slog.String("table", tableName), slog.Any("error", err))
				// a followup defer() will run conn.Close() at any case.
			}
		}
	}()

	// Disable foreign key checks: the rows we purge belong to a doomed table, and another doomed
	// table (e.g. a child table also being garbage collected) may still reference them. We must not
	// let an ON DELETE RESTRICT constraint block reclamation. The connection is dedicated and closed
	// when we're done, but we restore the value defensively, in case this ever becomes pooled.
	if _, err := conn.ExecuteFetch("SET SESSION foreign_key_checks = 0", 0, false); err != nil {
		return tableName, err
	}
	defer func() {
		if !conn.IsClosed() {
			if _, err := conn.ExecuteFetch("SET SESSION foreign_key_checks = 1", 0, false); err != nil {
				log.Error("TableGC: error setting foreign_key_checks = 1", slog.Any("error", err))
			}
		}
	}()

	log.Info("TableGC: purge begin", slog.String("table", tableName))
	for {
		if ctx.Err() != nil {
			// cancelled
			return tableName, err
		}
		if _, ok := collector.throttlerClient.ThrottleCheckOKOrWait(ctx); !ok {
			continue
		}
		// OK, we're clear to go!

		// Issue a DELETE
		parsed := sqlparser.BuildParsedQuery(sqlPurgeTable, sqlescape.EscapeID(tableName))
		res, err := conn.ExecuteFetch(parsed.Query, 1, true)
		if err != nil {
			return tableName, err
		}
		if res.RowsAffected == 0 {
			log.Info("TableGC: purge complete", slog.String("table", tableName))
			return tableName, nil
		}
	}
}

// dropTable runs an actual DROP TABLE statement, and marks the end of the line for the
// tables' GC lifecycle.
func (collector *TableGC) dropTable(ctx context.Context, tableName string, isBaseTable bool) error {
	conn, err := dbconnpool.NewDBConnection(ctx, collector.env.Config().DB.DbaWithDB())
	if err != nil {
		return err
	}
	defer conn.Close()

	sqlDrop := sqlDropTable
	if !isBaseTable {
		sqlDrop = sqlDropView
	}
	parsed := sqlparser.BuildParsedQuery(sqlDrop, sqlescape.EscapeID(tableName))

	// Disable foreign key checks so we can drop a table that is still referenced by another
	// (also-doomed) table's foreign key, regardless of the order in which the GC drops them. The
	// connection is dedicated and closed when we're done, but we restore the value defensively, in
	// case this ever becomes pooled.
	if _, err := conn.Conn.ExecuteFetch("SET SESSION foreign_key_checks = 0", 0, false); err != nil {
		return err
	}
	defer func() {
		if !conn.IsClosed() {
			if _, err := conn.Conn.ExecuteFetch("SET SESSION foreign_key_checks = 1", 0, false); err != nil {
				log.Error("TableGC: error setting foreign_key_checks = 1", slog.Any("error", err))
			}
		}
	}()

	log.Info("TableGC: dropping table", slog.String("table", tableName))
	_, err = conn.Conn.ExecuteFetch(parsed.Query, 1, false)
	if err != nil {
		return err
	}
	log.Info("TableGC: dropped table", slog.String("table", tableName), slog.Bool("is_base_table", isBaseTable))
	return nil
}

// transitionTable is called upon a transition request. The actual implementation of a transition
// is a RENAME TABLE statement.
func (collector *TableGC) transitionTable(ctx context.Context, transition *transitionRequest) error {
	conn, err := collector.pool.Get(ctx, nil)
	if err != nil {
		return err
	}
	defer conn.Recycle()

	// when we transition into PURGE, that means we want to begin purging immediately
	// when we transition into DROP, that means we want to drop immediately
	// Therefore the default timestamp is Now
	t := time.Now().UTC()
	switch transition.toGCState {
	case schema.EvacTableGCState:
		if transition.isBaseTable {
			// in EVAC state  we want the table pages to evacuate from the buffer pool. We therefore
			// set the timestamp to some point the future, which we self determine
			t = t.Add(evacHours * time.Hour)
		}
		// Views don't need evac. t remains "now"
	}

	renameStatement, toTableName, err := schema.GenerateRenameStatementWithUUID(transition.fromTableName, transition.toGCState, transition.uuid, t)
	if err != nil {
		return err
	}

	log.Info("TableGC: renaming table", slog.String("table", transition.fromTableName), slog.String("to_table", toTableName))
	_, err = conn.Conn.Exec(ctx, renameStatement, 1, true)
	if err != nil {
		return err
	}
	log.Info("TableGC: renamed table", slog.String("table", transition.fromTableName))
	// Since the table has transitioned, there is a potential for more work on this table or on other tables,
	// let's kick a check request.
	collector.RequestChecks()
	return nil
}

// addPurgingTable adds a table to the list of dropping purging (or pending purging) tables
func (collector *TableGC) addPurgingTable(tableName string) (added bool) {
	if _, ok := collector.lifecycleStates[schema.PurgeTableGCState]; !ok {
		// PURGE is not a handled state. We don't want to purge this table or any other table,
		// so we don't populate the purgingTables map.
		return false
	}
	isGCTable, state, _, _, err := schema.AnalyzeGCTableName(tableName)
	if err != nil {
		return false
	}
	if !isGCTable {
		return false
	}
	if state != schema.PurgeTableGCState {
		return false
	}

	collector.purgeMutex.Lock()
	defer collector.purgeMutex.Unlock()

	collector.purgingTables[tableName] = true
	return true
}

// removePurgingTable removes a table from the purging list; likely this is called when
// the table is fully purged and is renamed away to be dropped.
func (collector *TableGC) removePurgingTable(tableName string) {
	collector.purgeMutex.Lock()
	defer collector.purgeMutex.Unlock()

	delete(collector.purgingTables, tableName)
}

// nextTableToPurge returns the name of the next table we should start purging.
// We pick the table with the oldest timestamp.
func (collector *TableGC) nextTableToPurge() (tableName string, ok bool) {
	collector.purgeMutex.Lock()
	defer collector.purgeMutex.Unlock()

	if len(collector.purgingTables) == 0 {
		return "", false
	}
	tableNames := []string{}
	for tableName := range collector.purgingTables {
		tableNames = append(tableNames, tableName)
	}
	sort.SliceStable(tableNames, func(i, j int) bool {
		_, _, _, ti, _ := schema.AnalyzeGCTableName(tableNames[i])
		_, _, _, tj, _ := schema.AnalyzeGCTableName(tableNames[j])

		return ti.Before(tj)
	})
	return tableNames[0], true
}

// Status exports a status breakdown
func (collector *TableGC) Status() *Status {
	collector.purgeMutex.Lock()
	defer collector.purgeMutex.Unlock()

	status := &Status{
		Keyspace: collector.keyspace,
		Shard:    collector.shard,

		IsOpen: (atomic.LoadInt64(&collector.isOpen) > 0),
	}
	for tableName := range collector.purgingTables {
		status.purgingTables = append(status.purgingTables, tableName)
	}

	return status
}
