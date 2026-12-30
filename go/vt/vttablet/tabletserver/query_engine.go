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

package tabletserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"vitess.io/vitess/go/acl"
	"vitess.io/vitess/go/cache/theine"
	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/pools/smartconnpool"
	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/streamlog"
	"vitess.io/vitess/go/sync2"
	"vitess.io/vitess/go/trace"
	"vitess.io/vitess/go/vt/dbconnpool"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/tableacl"
	tacl "vitess.io/vitess/go/vt/tableacl/acl"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/connpool"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/planbuilder"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/rules"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/schema"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/tabletenv"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/txserializer"
)

// _______________________________________________

// TabletPlan wraps the planbuilder's exec plan to enforce additional rules
// and track stats.
type TabletPlan struct {
	*planbuilder.Plan
	Original   string
	Rules      *rules.Rules
	Authorized []*tableacl.ACLResult
	// AuthorizedUndetermined is the runtime part for 'TablesUndetermined':
	// the ACL a caller must be a member of to run a statement whose tables
	// cannot be determined. It is nil when the tables are determined.
	AuthorizedUndetermined *tableacl.ACLResult
	// functionCheckErr is set when MySQL couldn't be asked whether the statement calls
	// a stored function. TablesUndetermined is set too, and a caller that it denies
	// gets this error instead. Such a plan isn't cached.
	functionCheckErr error

	QueryCount   uint64
	Time         uint64
	MysqlTime    uint64
	RowsAffected uint64
	RowsReturned uint64
	ErrorCount   uint64
}

// AddStats updates the stats for the current TabletPlan.
func (ep *TabletPlan) AddStats(queryCount uint64, duration, mysqlTime time.Duration, rowsAffected, rowsReturned, errorCount uint64) {
	atomic.AddUint64(&ep.QueryCount, queryCount)
	atomic.AddUint64(&ep.Time, uint64(duration))
	atomic.AddUint64(&ep.MysqlTime, uint64(mysqlTime))
	atomic.AddUint64(&ep.RowsAffected, rowsAffected)
	atomic.AddUint64(&ep.RowsReturned, rowsReturned)
	atomic.AddUint64(&ep.ErrorCount, errorCount)
}

// Stats returns the current stats of TabletPlan.
func (ep *TabletPlan) Stats() (queryCount uint64, duration, mysqlTime time.Duration, rowsAffected, rowsReturned, errorCount uint64) {
	queryCount = atomic.LoadUint64(&ep.QueryCount)
	duration = time.Duration(atomic.LoadUint64(&ep.Time))
	mysqlTime = time.Duration(atomic.LoadUint64(&ep.MysqlTime))
	rowsAffected = atomic.LoadUint64(&ep.RowsAffected)
	rowsReturned = atomic.LoadUint64(&ep.RowsReturned)
	errorCount = atomic.LoadUint64(&ep.ErrorCount)
	return
}

// buildAuthorized builds 'Authorized', which is the runtime part for 'Permissions'.
func (ep *TabletPlan) buildAuthorized() {
	ep.Authorized = make([]*tableacl.ACLResult, len(ep.Permissions))
	for i, perm := range ep.Permissions {
		ep.Authorized[i] = tableacl.Authorized(perm.TableName, perm.Role)
	}
	// Resolved with 'Authorized', so that one plan checks every table against
	// the same configuration; a reload clears the plan cache.
	switch {
	case !ep.TablesUndetermined:
	case ep.PlanID == planbuilder.PlanCallProc || ep.PlanID == planbuilder.PlanLoad:
		// A CALL can run a SQL SECURITY DEFINER procedure with its definer's
		// privileges, and LOAD DATA INFILE reads files on the server. Table ACL
		// grants neither, so not even every role on every table covers them.
		ep.AuthorizedUndetermined = &tableacl.ACLResult{ACL: tacl.DenyAllACL{}}
	default:
		// This includes a statement that calls a stored function, although one can
		// have its definer's privileges too. MySQL lets a function do less than a
		// procedure: no dynamic SQL, and no DDL except to create and drop temporary
		// tables. But with the privileges for it, a function can still do what table
		// ACL doesn't grant, such as use files on the server, SET GLOBAL or SHUTDOWN.
		// We accept that risk: a caller with every role on every table must be trusted
		// with every function that the operator creates.
		ep.AuthorizedUndetermined = tableacl.AuthorizedForAllTables()
	}
}

func (ep *TabletPlan) IsValid(hasReservedCon, hasSysSettings bool) error {
	if !ep.NeedsReservedConn {
		return nil
	}
	return isValid(ep.PlanID, hasReservedCon, hasSysSettings)
}

func isValid(planType planbuilder.PlanType, hasReservedCon bool, hasSysSettings bool) error {
	switch planType {
	case planbuilder.PlanSelectLockFunc, planbuilder.PlanDDL, planbuilder.PlanFlush:
		if hasReservedCon {
			return nil
		}
	case planbuilder.PlanSet:
		if hasReservedCon || hasSysSettings {
			return nil
		}
	}
	return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "%s not allowed without reserved connection", planType.String())
}

// _______________________________________________

type (
	PlanCacheKey = theine.StringKey
	PlanCache    = theine.Store[PlanCacheKey, *TabletPlan]
)

type (
	SettingsCacheKey = theine.StringKey
	SettingsCache    = theine.Store[SettingsCacheKey, *smartconnpool.Setting]
)

type currentSchema struct {
	tables map[string]*schema.Table
	epoch  uint32
}

// QueryEngine implements the core functionality of tabletserver.
// It assumes that no requests will be sent to it before Open is
// called and succeeds.
// Shutdown is done in the following order:
//
// Close: There should be no more pending queries when this
// function is called.
type QueryEngine struct {
	isOpen atomic.Bool
	env    tabletenv.Env
	se     *schema.Engine

	// publishMysqlWaitTimeout, when set, receives mysqld's
	// @@global.wait_timeout for the temp-table idle timeout's auto mode. It
	// is set once at TabletServer construction, before the engine can open,
	// and fed when the query service opens and on the schema-reload cadence.
	publishMysqlWaitTimeout func(time.Duration)

	// mysqlWaitTimeoutRefreshInFlight guards the background wait_timeout
	// read: a trigger that finds one already running is dropped — the
	// running read publishes the same freshest-available value, and the
	// next schema reload retriggers anyway.
	mysqlWaitTimeoutRefreshInFlight atomic.Bool

	// mysqlLowerCaseTableNames is MySQL's @@global.lower_case_table_names as
	// the engine last read it when it opened, or -1 before the first read and
	// after a read that failed. It is exported as the MysqlLowerCaseTableNames
	// gauge.
	mysqlLowerCaseTableNames atomic.Int64

	// mu protects the following fields.
	schemaMu sync.Mutex
	epoch    uint32
	schema   atomic.Pointer[currentSchema]

	plans            *PlanCache
	settings         *SettingsCache
	queryRuleSources *rules.Map

	// settingsEpoch goes up when a cached setting can be one that is refused now.
	settingsEpoch atomic.Uint32

	// Pools
	conns       *connpool.Pool
	streamConns *connpool.Pool

	// Services
	consolidator       sync2.Consolidator
	streamConsolidator *StreamConsolidator
	// txSerializer protects vttablet from applications which try to concurrently
	// UPDATE (or DELETE) a "hot" row (or range of rows).
	// Such queries would be serialized by MySQL anyway. This serializer prevents
	// that we start more than one transaction per hot row (range).
	// For implementation details, please see BeginExecute() in tabletserver.go.
	txSerializer *txserializer.TxSerializer

	// Vars
	maxResultSize    atomic.Int64
	warnResultSize   atomic.Int64
	streamBufferSize atomic.Int64
	// tableaclExemptCount count the number of accesses allowed
	// based on membership in the superuser ACL
	tableaclExemptCount  atomic.Int64
	strictTableACL       bool
	enableTableACLDryRun bool
	// TODO(sougou) There are two acl packages. Need to rename.
	exemptACL tacl.ACL

	strictTransTables bool

	consolidatorMode atomic.Value

	// stats
	// Note: queryErrorCountsWithCode is similar to queryErrorCounts except it contains error code as an additional dimension
	queryCounts, queryCountsWithTabletType, queryTimes, queryErrorCounts, queryErrorCountsWithCode, queryRowsAffected, queryRowsReturned, queryTextCharsProcessed *stats.CountersWithMultiLabels
	queryEnginePlanCacheHits, queryEnginePlanCacheMisses                                                                                                          *stats.CounterFunc

	// stats flags
	enablePerWorkloadTableMetrics bool

	// functions finds the calls to stored functions, for table ACL.
	functions *functionChecker

	// Loggers
	accessCheckerLogger *logutil.ThrottledLogger
	// functionDryRunLogger logs the calls to stored functions that a table ACL dry run
	// allows and strict table ACL denies.
	functionDryRunLogger *logutil.ThrottledLogger

	redactUIQuery bool
}

// NewQueryEngine creates a new QueryEngine.
// This is a singleton class.
// You must call this only once.
func NewQueryEngine(env tabletenv.Env, se *schema.Engine) *QueryEngine {
	config := env.Config()

	qe := &QueryEngine{
		env:                           env,
		se:                            se,
		queryRuleSources:              rules.NewMap(),
		enablePerWorkloadTableMetrics: config.EnablePerWorkloadTableMetrics,
		redactUIQuery:                 streamlog.NewQueryLogConfigForTest().RedactDebugUIQueries,
	}

	// Cache for query plans: user configured size with a doorkeeper by default to prevent one-off queries
	// from thrashing the cache.
	qe.plans = theine.NewStore[PlanCacheKey, *TabletPlan](config.QueryCacheMemory, config.QueryCacheDoorkeeper)

	// cache for connection settings: default to 1/4th of the size for the query cache and do
	// not use a doorkeeper because custom connection settings are rarely one-off and we always
	// want to cache them
	settingsCacheMemory := config.QueryCacheMemory / 4
	qe.settings = theine.NewStore[SettingsCacheKey, *smartconnpool.Setting](settingsCacheMemory, false)

	qe.schema.Store(&currentSchema{
		tables: make(map[string]*schema.Table),
		epoch:  0,
	})

	qe.conns = connpool.NewPool(env, "ConnPool", config.OltpReadPool)
	qe.streamConns = connpool.NewPool(env, "StreamConnPool", config.OlapReadPool)
	qe.consolidatorMode.Store(config.Consolidator)
	qe.consolidator = sync2.NewConsolidator()
	if config.ConsolidatorStreamTotalSize > 0 && config.ConsolidatorStreamQuerySize > 0 {
		log.Info("Stream consolidator is enabled",
			slog.Int64("consolidator_stream_query_size", config.ConsolidatorStreamQuerySize),
			slog.Int64("consolidator_stream_total_size", config.ConsolidatorStreamTotalSize),
		)
		qe.streamConsolidator = NewStreamConsolidator(config.ConsolidatorStreamTotalSize, config.ConsolidatorStreamQuerySize, returnStreamResult)
	} else {
		log.Info("Stream consolidator is not enabled.")
	}
	qe.txSerializer = txserializer.New(env)

	qe.functions = newFunctionChecker(env)
	qe.strictTableACL = config.StrictTableACL
	qe.enableTableACLDryRun = config.EnableTableACLDryRun

	qe.strictTransTables = config.EnforceStrictTransTables

	if config.TableACLExemptACL != "" {
		if f, err := tableacl.GetCurrentACLFactory(); err == nil {
			if exemptACL, err := f.New([]string{config.TableACLExemptACL}); err == nil {
				log.Info("Setting Table ACL exempt rule", slog.String("exempt_acl", config.TableACLExemptACL))
				qe.exemptACL = exemptACL
			} else {
				log.Info("Cannot build exempt ACL for table ACL", slog.Any("error", err))
			}
		} else {
			log.Info("Cannot get current ACL Factory", slog.Any("error", err))
		}
	}

	qe.maxResultSize.Store(int64(config.Oltp.MaxRows))
	qe.warnResultSize.Store(int64(config.Oltp.WarnRows))
	qe.streamBufferSize.Store(int64(config.StreamBufferSize))
	qe.mysqlLowerCaseTableNames.Store(-1)

	planbuilder.PassthroughDMLs = config.PassthroughDML

	qe.accessCheckerLogger = logutil.NewThrottledLogger("accessChecker", 1*time.Second)
	qe.functionDryRunLogger = logutil.NewThrottledLogger("functionDryRun", time.Minute)

	env.Exporter().NewGaugeFunc("MaxResultSize", "Query engine max result size", qe.maxResultSize.Load)
	env.Exporter().NewGaugeFunc("WarnResultSize", "Query engine warn result size", qe.warnResultSize.Load)
	env.Exporter().NewGaugeFunc("StreamBufferSize", "Query engine stream buffer size", qe.streamBufferSize.Load)
	env.Exporter().NewCounterFunc("TableACLExemptCount", "Query engine table ACL exempt count", qe.tableaclExemptCount.Load)
	env.Exporter().NewGaugeFunc("MysqlLowerCaseTableNames", "MySQL's lower_case_table_names (Vitess supports only 0 in production), or -1 if it could not be read", qe.mysqlLowerCaseTableNames.Load)

	env.Exporter().NewGaugeFunc("QueryEnginePlanCacheLength", "Query engine query plan cache length", func() int64 {
		return int64(qe.plans.Len())
	})

	env.Exporter().NewGaugeFunc("QueryEnginePlanCacheSize", "Query engine query plan cache size", func() int64 {
		return int64(qe.plans.UsedCapacity())
	})

	env.Exporter().NewGaugeFunc("QueryEnginePlanCacheCapacity", "Query engine query plan cache capacity", func() int64 {
		return int64(qe.plans.MaxCapacity())
	})

	env.Exporter().NewCounterFunc("QueryEnginePlanCacheEvictions", "Query engine query plan cache evictions", func() int64 {
		return qe.plans.Metrics.Evicted()
	})

	qe.queryEnginePlanCacheHits = env.Exporter().NewCounterFunc("QueryEnginePlanCacheHits", "Query engine query plan cache hits", func() int64 {
		return qe.plans.Metrics.Hits()
	})

	qe.queryEnginePlanCacheMisses = env.Exporter().NewCounterFunc("QueryEnginePlanCacheMisses", "Query engine query plan cache misses", func() int64 {
		return qe.plans.Metrics.Misses()
	})

	labels := []string{"Table", "Plan"}
	if config.EnablePerWorkloadTableMetrics {
		labels = []string{"Table", "Plan", "Workload"}
	}

	qe.queryCounts = env.Exporter().NewCountersWithMultiLabels("QueryCounts", "query counts", labels)
	qe.queryCountsWithTabletType = env.Exporter().NewCountersWithMultiLabels("QueryCountsWithTabletType", "query counts with tablet type labels", []string{"Table", "Plan", "TabletType"})
	qe.queryTimes = env.Exporter().NewCountersWithMultiLabels("QueryTimesNs", "query times in ns", labels)
	qe.queryRowsAffected = env.Exporter().NewCountersWithMultiLabels("QueryRowsAffected", "query rows affected", labels)
	qe.queryRowsReturned = env.Exporter().NewCountersWithMultiLabels("QueryRowsReturned", "query rows returned", labels)
	qe.queryTextCharsProcessed = env.Exporter().NewCountersWithMultiLabels("QueryTextCharactersProcessed", "query text characters processed", labels)
	qe.queryErrorCounts = env.Exporter().NewCountersWithMultiLabels("QueryErrorCounts", "query error counts", labels)
	qe.queryErrorCountsWithCode = env.Exporter().NewCountersWithMultiLabels("QueryErrorCountsWithCode", "query error counts with error code", []string{"Table", "Plan", "Code"})

	env.Exporter().HandleFunc("/debug/hotrows", qe.txSerializer.ServeHTTP)
	env.Exporter().HandleFunc("/debug/tablet_plans", qe.handleHTTPQueryPlans)
	env.Exporter().HandleFunc("/debug/query_stats", qe.handleHTTPQueryStats)
	env.Exporter().HandleFunc("/debug/query_rules", qe.handleHTTPQueryRules)
	env.Exporter().HandleFunc("/debug/consolidations", qe.handleHTTPConsolidations)
	env.Exporter().HandleFunc("/debug/acl", qe.handleHTTPAclJSON)

	return qe
}

// Open must be called before sending requests to QueryEngine.
func (qe *QueryEngine) Open() error {
	if qe.isOpen.Load() {
		return nil
	}
	log.Info("Query Engine: opening")

	config := qe.env.Config()

	qe.conns.Open(config.DB.AppWithDB(), config.DB.DbaWithDB(), config.DB.AppDebugWithDB())

	conn, err := qe.conns.Get(tabletenv.LocalContext(), nil)
	if err != nil {
		qe.conns.Close()
		return err
	}
	err = conn.Conn.VerifyMode(qe.strictTransTables)
	if err == nil {
		qe.checkLowerCaseTableNames(conn.Conn)
	}
	// Recycle needs to happen before error check.
	// Otherwise, qe.conns.Close will hang.
	conn.Recycle()

	if err != nil {
		qe.conns.Close()
		return err
	}

	qe.streamConns.Open(config.DB.AppWithDB(), config.DB.DbaWithDB(), config.DB.AppDebugWithDB())
	qe.se.RegisterNotifier("qe", qe.schemaChanged, true)
	// The notifier has run and started this, so that the first queries don't have to.
	qe.functions.waitForFirstRefresh()
	qe.plans.EnsureOpen()
	qe.settings.EnsureOpen()
	qe.isOpen.Store(true)
	return nil
}

// Close must be called to shut down QueryEngine.
// You must ensure that no more queries will be sent
// before calling Close.
func (qe *QueryEngine) Close() {
	if !qe.isOpen.Swap(false) {
		return
	}
	// Close in reverse order of Open.
	qe.se.UnregisterNotifier("qe")

	qe.plans.Close()
	qe.settings.Close()

	qe.streamConns.Close()
	qe.conns.Close()
	log.Info("Query Engine: closed")
}

var errNoCache = errors.New("plan should not be cached")

func (qe *QueryEngine) getPlan(ctx context.Context, curSchema *currentSchema, sql string, noRowsLimit bool) (*TabletPlan, error) {
	statement, err := qe.env.Environment().Parser().Parse(sql)
	if err != nil {
		return nil, err
	}
	splan, err := planbuilder.Build(qe.env.Environment(), statement, curSchema.tables, qe.env.Config().DB.DBName, noRowsLimit)
	if err != nil {
		return nil, err
	}
	plan := &TabletPlan{Plan: splan, Original: sql}
	plan.Rules = qe.queryRuleSources.FilterByPlan(sql, []planbuilder.PlanType{plan.PlanID}, plan.TableNames()...)
	qe.checkFunctions(ctx, plan, statement)
	plan.buildAuthorized()
	if sqlparser.CachePlan(statement) && plan.functionCheckErr == nil {
		return plan, nil
	}

	return plan, errNoCache
}

// checkFunctions marks the plan's tables as undetermined when the statement calls a
// stored function, whose body can read and write tables that the statement doesn't name.
// It does so too when MySQL can't tell, and leaves the error in the plan: a caller that
// may run the statement either way shouldn't fail for it.
func (qe *QueryEngine) checkFunctions(
	ctx context.Context, plan *TabletPlan, statement sqlparser.Statement,
) {
	if !qe.functions.enabled || plan.TablesUndetermined {
		return
	}
	stored, err := qe.functions.firstStored(ctx, planbuilder.FunctionsCalled(statement))
	plan.StoredFunction = stored
	plan.functionCheckErr = err
	plan.TablesUndetermined = stored != "" || err != nil
}

// GetPlan returns the TabletPlan that for the query. Plans are cached in an LRU cache.
func (qe *QueryEngine) GetPlan(ctx context.Context, logStats *tabletenv.LogStats, sql string, skipQueryPlanCache bool, noRowsLimit bool) (*TabletPlan, error) {
	span, _ := trace.NewSpan(ctx, "QueryEngine.GetPlan")
	defer span.Finish()

	var plan *TabletPlan
	var err error

	curSchema := qe.schema.Load()

	if skipQueryPlanCache {
		plan, err = qe.getPlan(ctx, curSchema, sql, noRowsLimit)
	} else {
		plan, logStats.CachedPlan, err = qe.plans.GetOrLoad(PlanCacheKey(qe.getPlanCacheKey(sql, noRowsLimit)), curSchema.epoch, func() (*TabletPlan, error) {
			return qe.getPlan(ctx, curSchema, sql, noRowsLimit)
		})
	}

	if errors.Is(err, errNoCache) {
		err = nil
	}
	return plan, err
}

func (qe *QueryEngine) getStreamPlan(ctx context.Context, curSchema *currentSchema, sql string) (*TabletPlan, error) {
	statement, err := qe.env.Environment().Parser().Parse(sql)
	if err != nil {
		return nil, err
	}

	splan, err := planbuilder.BuildStreaming(qe.env.Environment(), statement, curSchema.tables, qe.env.Config().DB.DBName)
	if err != nil {
		return nil, err
	}

	plan := &TabletPlan{Plan: splan, Original: sql}
	// Rules keyed on a statement's pre-v25 streaming plan type keep matching
	// it here on the streaming path: the deprecated SelectStream name for
	// SELECT, UNION, EXPLAIN, and SHOW, and OtherRead for ANALYZE (which
	// plans as Select today). To be removed in v26 along with the
	// SelectStream plan name.
	ruleIDs := []planbuilder.PlanType{plan.PlanID}
	legacyID, hasLegacyID := planbuilder.LegacyStreamRulePlan(statement)
	if hasLegacyID {
		ruleIDs = append(ruleIDs, legacyID)
	}
	plan.Rules = qe.queryRuleSources.FilterByPlan(sql, ruleIDs, plan.TableNames()...)
	// The OtherRead plan name is not deprecated, so an ANALYZE rule match
	// through it cannot be flagged when the rules file is loaded; warn when the
	// legacy plan type is the sole reason a rule applied. (SelectStream rules
	// are flagged at rule-load time, so the warning is only for ANALYZE.)
	if _, isAnalyze := statement.(*sqlparser.Analyze); isAnalyze &&
		qe.queryRuleSources.PlanMatchesExclusively(sql, []planbuilder.PlanType{plan.PlanID}, legacyID, plan.TableNames()...) {
		warnAnalyzeLegacyRuleMatch(sql)
	}
	qe.checkFunctions(ctx, plan, statement)
	plan.buildAuthorized()

	if sqlparser.CachePlan(statement) && plan.functionCheckErr == nil {
		return plan, nil
	}

	return plan, errNoCache
}

// GetStreamPlan returns the TabletPlan that for the query. Plans are cached in an LRU cache.
func (qe *QueryEngine) GetStreamPlan(ctx context.Context, logStats *tabletenv.LogStats, sql string, skipQueryPlanCache bool) (*TabletPlan, error) {
	span, _ := trace.NewSpan(ctx, "QueryEngine.GetStreamPlan")
	defer span.Finish()

	var plan *TabletPlan
	var err error

	curSchema := qe.schema.Load()

	if skipQueryPlanCache {
		plan, err = qe.getStreamPlan(ctx, curSchema, sql)
	} else {
		plan, logStats.CachedPlan, err = qe.plans.GetOrLoad(PlanCacheKey(qe.getStreamPlanCacheKey(sql)), curSchema.epoch, func() (*TabletPlan, error) {
			return qe.getStreamPlan(ctx, curSchema, sql)
		})
	}

	if errors.Is(err, errNoCache) {
		err = nil
	}
	return plan, err
}

// analyzeLegacyRuleMatchOnce limits the ANALYZE legacy-rule warning to one
// line per process: the same statement can be re-planned on every schema
// change or cache eviction, and the warning is equally actionable however
// often it fires.
var analyzeLegacyRuleMatchOnce sync.Once

func warnAnalyzeLegacyRuleMatch(sql string) {
	analyzeLegacyRuleMatchOnce.Do(func() {
		log.Warn("a query rule matched a streamed ANALYZE statement only through its pre-v25 streaming plan type OtherRead; "+
			"this compatibility matching will be removed in v26, key the rule on the Select plan or a Query pattern to keep matching streamed ANALYZE",
			slog.String("query", sql))
	})
}

// gets key used to cache stream query plan
func (qe *QueryEngine) getStreamPlanCacheKey(sql string) string {
	return "__STREAM__" + sql
}

// gets key used to cache stream query plan
func (qe *QueryEngine) getPlanCacheKey(sql string, noRowsLimit bool) string {
	if noRowsLimit {
		return "__UNLIMITED__" + sql
	}
	return sql
}

// GetMessageStreamPlan builds a plan for Message streaming.
func (qe *QueryEngine) GetMessageStreamPlan(name string) (*TabletPlan, error) {
	splan, err := planbuilder.BuildMessageStreaming(name, qe.schema.Load().tables)
	if err != nil {
		return nil, err
	}
	plan := &TabletPlan{Plan: splan}
	plan.Rules = qe.queryRuleSources.FilterByPlan("stream from "+name, []planbuilder.PlanType{plan.PlanID}, plan.TableName().String())
	plan.buildAuthorized()
	return plan, nil
}

// GetConnSetting returns system settings for the connection.
func (qe *QueryEngine) GetConnSetting(ctx context.Context, settings []string) (*smartconnpool.Setting, error) {
	span, _ := trace.NewSpan(ctx, "QueryEngine.GetConnSetting")
	defer span.Finish()

	var buf strings.Builder
	for _, q := range settings {
		_, _ = buf.WriteString(q)
		_ = buf.WriteByte(';')
	}

	cacheKey := SettingsCacheKey(buf.String())
	// Read before the check, so that an answer from before the epoch went up isn't kept.
	epoch := qe.settingsEpoch.Load()
	connSetting, _, err := qe.settings.GetOrLoad(cacheKey, epoch, func() (*smartconnpool.Setting, error) {
		// build the setting queries
		parser := qe.env.Environment().Parser()
		rejectSubqueries, dryRunSetting := settingsRejectSubqueries(settings, parser, qe.strictTableACL, qe.enableTableACLDryRun)
		query, resetQuery, err := planbuilder.BuildSettingQuery(settings, parser, rejectSubqueries)
		if err != nil {
			return nil, err
		}
		if err := qe.functions.checkSettings(ctx, settings, parser); err != nil {
			return nil, err
		}
		logDryRunSetting(dryRunSetting, qe.env.Config().SanitizeLogMessages, parser)
		return smartconnpool.NewSetting(query, resetQuery), nil
	})
	return connSetting, err
}

var logSettingSubqueryDryRun = logutil.NewThrottledLogger("SettingSubqueryDryRun", 1*time.Minute)

// settingsRejectSubqueries reports whether connection settings with a subquery
// are refused. They are under strict table ACL, as a setting is applied with no
// table ACL check (see planbuilder.SettingWithSubquery). A dry run lets them
// through, as it does any request the table ACL would deny, and returns the
// setting that the ACL would refuse without it, for the caller to log with
// logDryRunSetting once the rest of the settings validation has passed.
func settingsRejectSubqueries(settings []string, parser *sqlparser.Parser, strictTableACL, dryRun bool) (reject bool, dryRunSetting string) {
	if !dryRun {
		return strictTableACL, ""
	}
	return false, planbuilder.SettingWithSubquery(settings, parser)
}

// logDryRunSetting logs a connection setting with a subquery that a table ACL
// dry run let through, redacted when sanitize is set. It does nothing when
// setting is empty.
func logDryRunSetting(setting string, sanitize bool, parser *sqlparser.Parser) {
	if setting == "" {
		return
	}
	logSettingSubqueryDryRun.Warn("table ACL dry run: allowing a connection setting with a subquery, which strict table ACL rejects", slog.String("query", settingForLog(setting, sanitize, parser)))
}

// settingForLog returns a connection setting as it may be logged. With
// sanitize (--sanitize-log-messages), only the variables it sets are kept: a
// setting has no bind variables, so its values, such as the literals in a
// subquery's filter, are in its text, and the redaction of a query does not
// apply to a SET statement.
func settingForLog(setting string, sanitize bool, parser *sqlparser.Parser) string {
	if !sanitize {
		return parser.TruncateForLog(setting)
	}
	stmt, err := parser.Parse(setting)
	set, ok := stmt.(*sqlparser.Set)
	if err != nil || !ok {
		return "[REDACTED]"
	}
	names := make([]string, 0, len(set.Exprs))
	for _, expr := range set.Exprs {
		names = append(names, sqlparser.String(expr.Var))
	}
	return parser.TruncateForLog("set " + strings.Join(names, ", ") + " [values REDACTED]")
}

// ClearQueryPlanCache should be called if query plan cache is potentially obsolete
func (qe *QueryEngine) ClearQueryPlanCache() {
	qe.schemaMu.Lock()
	defer qe.schemaMu.Unlock()

	qe.epoch++

	current := qe.schema.Load()
	qe.schema.Store(&currentSchema{
		tables: current.tables,
		epoch:  qe.epoch,
	})
}

// dropAllowedCalls drops the cached plans and connection settings, since they can call a
// function that MySQL no longer has built in. The function checker must have forgotten the
// function before, or the caches could take it back.
func (qe *QueryEngine) dropAllowedCalls() {
	qe.ClearQueryPlanCache()
	qe.settingsEpoch.Add(1)
}

func (qe *QueryEngine) ForEachPlan(each func(plan *TabletPlan) bool) {
	curSchema := qe.schema.Load()
	qe.plans.Range(curSchema.epoch, func(_ PlanCacheKey, plan *TabletPlan) bool {
		return each(plan)
	})
}

// IsMySQLReachable returns an error if it cannot connect to MySQL.
// This can be called before opening the QueryEngine.
func (qe *QueryEngine) IsMySQLReachable() error {
	conn, err := dbconnpool.NewDBConnection(context.TODO(), qe.env.Config().DB.AppWithDB())
	if err != nil {
		if sqlerror.IsTooManyConnectionsErr(err) {
			return nil
		}
		return err
	}
	conn.Close()
	return nil
}

func (qe *QueryEngine) schemaChanged(tables map[string]*schema.Table, created, altered, dropped []*schema.Table, _ bool) {
	// A loadable function can have been created, and a cached plan can deny a statement
	// that calls it, from before MySQL knew it.
	functionsStale := qe.functions.forgetStored()

	qe.schemaMu.Lock()

	if len(altered) != 0 || len(dropped) != 0 || functionsStale {
		qe.epoch++
	}

	qe.schema.Store(&currentSchema{
		tables: tables,
		epoch:  qe.epoch,
	})
	qe.schemaMu.Unlock()

	// The reverse: a stored function can have replaced a loadable one that cached plans
	// and connection settings call. Those go once MySQL says so.
	qe.functions.startRefresh(qe.dropAllowedCalls)

	// Piggyback on the schema-reload cadence (the notifier also runs when it
	// is registered at query-service open): mirror mysqld's wait_timeout for
	// the temp-table idle timeout's auto mode, so a runtime SET GLOBAL
	// converges without a tablet restart. The notifier runs under the schema
	// engine's locks, so it only triggers the read — the read itself runs in
	// the background. Startup deliberately gets the same treatment: auto
	// mode is off (zero) until the first read lands moments later, which the
	// timer selection tolerates by design, and a slow mysqld then cannot
	// delay query-service open.
	qe.triggerMysqlWaitTimeoutRefresh()
}

// mysqlWaitTimeoutQueryTimeout bounds the @@global.wait_timeout read so a
// wedged mysqld cannot pin the refresh's in-flight guard — and with it all
// future refreshes — indefinitely.
const mysqlWaitTimeoutQueryTimeout = 30 * time.Second

// triggerMysqlWaitTimeoutRefresh starts one background refresh of the
// wait_timeout mirror, dropping the trigger if a refresh is already
// running; see mysqlWaitTimeoutRefreshInFlight.
func (qe *QueryEngine) triggerMysqlWaitTimeoutRefresh() {
	if qe.publishMysqlWaitTimeout == nil || qe.env.Config().TempTableIdleTimeout >= 0 {
		return
	}
	if !qe.mysqlWaitTimeoutRefreshInFlight.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer qe.mysqlWaitTimeoutRefreshInFlight.Store(false)
		qe.refreshMysqlWaitTimeout()
	}()
}

// checkLowerCaseTableNames publishes MySQL's lower_case_table_names in the
// MysqlLowerCaseTableNames gauge, and logs a warning when it is other than 0,
// which Vitess does not support in production. Vitess compares database and
// table names exactly, as MySQL does with 0. With 1 or 2, MySQL also accepts a
// name that differs only in case, which the VSchema, routing rules, table ACLs
// and query rules (denied tables among them) do not match. It only warns:
// some development setups run with 1 or 2, such as local clusters on macOS,
// where 2 is MySQL's default.
func (qe *QueryEngine) checkLowerCaseTableNames(conn *connpool.Conn) {
	value, err := conn.LowerCaseTableNames()
	if err != nil {
		qe.mysqlLowerCaseTableNames.Store(-1)
		log.Warn("Could not read @@global.lower_case_table_names", slog.Any("error", err))
		return
	}
	qe.mysqlLowerCaseTableNames.Store(value)
	if value != 0 {
		log.Warn("MySQL runs with lower_case_table_names other than 0, which Vitess does not support in production",
			slog.Int64("lower_case_table_names", value))
	}
}

// refreshMysqlWaitTimeout mirrors mysqld's @@global.wait_timeout for the
// temp-table idle timeout's auto mode. A failed read logs a warning and
// retains the last successfully read value: a transient read error must not
// snap existing temp-table connections back to the much shorter pre-feature
// timer (auto mode simply stays off until the first successful read, since
// the cached value starts at zero).
func (qe *QueryEngine) refreshMysqlWaitTimeout() {
	if qe.publishMysqlWaitTimeout == nil || qe.env.Config().TempTableIdleTimeout >= 0 {
		return
	}
	waitTimeout, err := qe.readMysqlWaitTimeout()
	if err != nil {
		log.Warn("failed to read @@global.wait_timeout; the temp-table idle timeout keeps the last successfully read value",
			slog.Any("error", err))
		return
	}
	qe.publishMysqlWaitTimeout(waitTimeout)
}

// readMysqlWaitTimeout reads @@global.wait_timeout (seconds) from mysqld via
// the schema engine's dba pool.
func (qe *QueryEngine) readMysqlWaitTimeout() (time.Duration, error) {
	ctx, cancel := context.WithTimeout(tabletenv.LocalContext(), mysqlWaitTimeoutQueryTimeout)
	defer cancel()
	conn, err := qe.se.GetConnection(ctx)
	if err != nil {
		return 0, err
	}
	defer conn.Recycle()
	qr, err := conn.Conn.Exec(ctx, "select @@global.wait_timeout", 1, false)
	if err != nil {
		return 0, err
	}
	if len(qr.Rows) != 1 || len(qr.Rows[0]) != 1 {
		return 0, vterrors.Errorf(vtrpcpb.Code_INTERNAL, "unexpected result for @@global.wait_timeout: %d rows", len(qr.Rows))
	}
	seconds, err := qr.Rows[0][0].ToCastInt64()
	if err != nil {
		return 0, vterrors.Wrap(err, "failed to parse @@global.wait_timeout")
	}
	return time.Duration(seconds) * time.Second, nil
}

// QueryPlanCacheCap returns the capacity of the query cache.
func (qe *QueryEngine) QueryPlanCacheCap() int {
	return qe.plans.MaxCapacity()
}

// QueryPlanCacheLen returns the length (size in entries) of the query cache
func (qe *QueryEngine) QueryPlanCacheLen() (count int) {
	qe.ForEachPlan(func(plan *TabletPlan) bool {
		count++
		return true
	})
	return
}

// AddStats adds the given stats for the planName.tableName
func (qe *QueryEngine) AddStats(plan *TabletPlan, tableName, workload string, tabletType topodata.TabletType, queryCount int64, duration, mysqlTime time.Duration, rowsAffected, rowsReturned, errorCount int64, errorCode string) {
	// table names can contain "." characters, replace them!
	keys := []string{tableName, plan.PlanID.String()}
	// Only use the workload as a label if that's enabled in the configuration.
	if qe.enablePerWorkloadTableMetrics {
		keys = append(keys, workload)
	}
	qe.queryCounts.Add(keys, queryCount)
	qe.queryTimes.Add(keys, int64(duration))
	qe.queryErrorCounts.Add(keys, errorCount)
	if plan.FullQuery != nil {
		qe.queryTextCharsProcessed.Add(keys, int64(len(plan.FullQuery.Query)))
	}

	qe.queryCountsWithTabletType.Add([]string{tableName, plan.PlanID.String(), tabletType.String()}, queryCount)

	// queryErrorCountsWithCode is similar to queryErrorCounts except we have an additional dimension
	// of error code.
	if errorCount > 0 {
		errorKeys := []string{tableName, plan.PlanID.String(), errorCode}
		qe.queryErrorCountsWithCode.Add(errorKeys, errorCount)
	}

	// For certain plan types like select, we only want to add their metrics to rows returned
	// But there are special cases like `SELECT ... INTO OUTFILE ''` which return positive rows affected
	// So we check if it is positive and add that too.
	switch plan.PlanID {
	case planbuilder.PlanSelect, planbuilder.PlanSelectImpossible, planbuilder.PlanShow, planbuilder.PlanOtherRead:
		qe.queryRowsReturned.Add(keys, rowsReturned)
		if rowsAffected > 0 {
			qe.queryRowsAffected.Add(keys, rowsAffected)
		}
	default:
		qe.queryRowsAffected.Add(keys, rowsAffected)
		if rowsReturned > 0 {
			qe.queryRowsReturned.Add(keys, rowsReturned)
		}
	}
}

type perQueryStats struct {
	Query        string
	Table        string
	Plan         planbuilder.PlanType
	QueryCount   uint64
	Time         time.Duration
	MysqlTime    time.Duration
	RowsAffected uint64
	RowsReturned uint64
	ErrorCount   uint64
}

func (qe *QueryEngine) handleHTTPQueryPlans(response http.ResponseWriter, request *http.Request) {
	if err := acl.CheckAccessHTTP(request, acl.DEBUGGING); err != nil {
		acl.SendError(response, err)
		return
	}

	response.Header().Set("Content-Type", "text/plain")
	qe.ForEachPlan(func(plan *TabletPlan) bool {
		fmt.Fprintf(response, "%#v\n", qe.env.Environment().Parser().TruncateForUI(plan.Original))
		if b, err := json.MarshalIndent(plan.Plan, "", "  "); err != nil {
			response.Write([]byte(err.Error()))
		} else {
			response.Write(b)
		}
		response.Write(([]byte)("\n\n"))
		return true
	})
}

func (qe *QueryEngine) handleHTTPQueryStats(response http.ResponseWriter, request *http.Request) {
	if err := acl.CheckAccessHTTP(request, acl.DEBUGGING); err != nil {
		acl.SendError(response, err)
		return
	}
	response.Header().Set("Content-Type", "application/json; charset=utf-8")
	var qstats []perQueryStats
	qe.ForEachPlan(func(plan *TabletPlan) bool {
		var pqstats perQueryStats
		pqstats.Query = unicoded(qe.env.Environment().Parser().TruncateForUI(plan.Original))
		pqstats.Table = plan.TableName().String()
		pqstats.Plan = plan.PlanID
		pqstats.QueryCount, pqstats.Time, pqstats.MysqlTime, pqstats.RowsAffected, pqstats.RowsReturned, pqstats.ErrorCount = plan.Stats()

		qstats = append(qstats, pqstats)
		return true
	})
	if b, err := json.MarshalIndent(qstats, "", "  "); err != nil {
		response.Write([]byte(err.Error()))
	} else {
		response.Write(b)
	}
}

func (qe *QueryEngine) handleHTTPQueryRules(response http.ResponseWriter, request *http.Request) {
	if err := acl.CheckAccessHTTP(request, acl.DEBUGGING); err != nil {
		acl.SendError(response, err)
		return
	}
	response.Header().Set("Content-Type", "application/json; charset=utf-8")
	b, err := json.MarshalIndent(qe.queryRuleSources, "", " ")
	if err != nil {
		response.Write([]byte(err.Error()))
		return
	}
	buf := bytes.NewBuffer(nil)
	json.HTMLEscape(buf, b)
	response.Write(buf.Bytes())
}

func (qe *QueryEngine) handleHTTPAclJSON(response http.ResponseWriter, request *http.Request) {
	if err := acl.CheckAccessHTTP(request, acl.DEBUGGING); err != nil {
		acl.SendError(response, err)
		return
	}
	aclConfig := tableacl.GetCurrentConfig()
	if aclConfig == nil {
		response.WriteHeader(http.StatusNotFound)
		return
	}
	response.Header().Set("Content-Type", "application/json; charset=utf-8")
	b, err := json.MarshalIndent(aclConfig, "", " ")
	if err != nil {
		response.Write([]byte(err.Error()))
		return
	}
	buf := bytes.NewBuffer(nil)
	json.HTMLEscape(buf, b)
	response.Write(buf.Bytes())
}

// ServeHTTP lists the most recent, cached queries and their count.
func (qe *QueryEngine) handleHTTPConsolidations(response http.ResponseWriter, request *http.Request) {
	if err := acl.CheckAccessHTTP(request, acl.DEBUGGING); err != nil {
		acl.SendError(response, err)
		return
	}
	items := qe.consolidator.Items()
	response.Header().Set("Content-Type", "text/plain")
	if items == nil {
		response.Write([]byte("empty\n"))
		return
	}
	fmt.Fprintf(response, "Length: %d\n", len(items))
	for _, v := range items {
		var query string
		if qe.redactUIQuery {
			query = qe.redactConsolidationKey(v.Query)
		} else {
			query = v.Query
		}
		fmt.Fprintf(response, "%v: %s\n", v.Count, query)
	}
}

// redactConsolidationKey returns key, a consolidation key, redacted for the debug page.
// RedactSQLQuery keeps comments and the values of SET statements as they are, so it is
// given the query without the connection settings, which are left out.
func (qe *QueryEngine) redactConsolidationKey(key string) string {
	query, hasSettings := splitConsolidationKey(key)
	query, _ = qe.env.Environment().Parser().RedactSQLQuery(query)
	if hasSettings {
		query = "/* settings redacted */ " + query
	}
	return query
}

// unicoded returns a valid UTF-8 string that json won't reject
func unicoded(in string) (out string) {
	for i, v := range in {
		if v == 0xFFFD {
			return in[:i]
		}
	}
	return in
}
