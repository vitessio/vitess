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

package vstreamer

import (
	"context"
	"fmt"
	"log/slog"
	"net/url"
	"slices"
	"sync"
	"time"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/sqlescape"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/textutil"
	"vitess.io/vitess/go/timer"
	"vitess.io/vitess/go/vt/dbconfigs"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"
	vttablet "vitess.io/vitess/go/vt/vttablet/common"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/schema"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/throttlerapp"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

var (
	rowStreamertHeartbeatInterval = 10 * time.Second

	// rowStreamerBeforeReturn is an optional test hook called before streamQuery returns nil.
	rowStreamerBeforeReturn func()
)

type RowStreamerMode int32

const (
	RowStreamerModeSingleTable RowStreamerMode = iota
	RowStreamerModeAllTables
)

// rowStreamer is used for copying the existing rows of a table
// before vreplication begins streaming binlogs. The rowStreamer
// responds to a request with the GTID position as of which it
// streams the rows of a table. This allows vreplication to synchronize
// its events as of the returned GTID before adding the new rows.
// For every set of rows sent, the last pk value is also sent.
// This allows for the streaming to be resumed based on the last
// pk value processed.
type rowStreamer struct {
	ctx    context.Context
	cancel func()

	cp      dbconfigs.Connector
	se      *schema.Engine
	query   string
	lastpk  []sqltypes.Value
	send    func(*binlogdatapb.VStreamRowsResponse) error
	vschema *localVSchema

	plan          *Plan
	pkColumns     []int
	ukColumnNames []string
	sendQuery     string
	vse           *Engine
	pktsize       PacketSizer

	mode    RowStreamerMode
	conn    *snapshotConn
	options *binlogdatapb.VStreamOptions
	config  *vttablet.VReplicationConfig
	// throttlerApp is the app name this streamer checks the throttler with: rowstreamer, or
	// rowstreamer:vtgate-vstream for the copy phase of a VTGate VStream.
	throttlerApp throttlerapp.Name
}

func newRowStreamer(ctx context.Context, cp dbconfigs.Connector, se *schema.Engine, query string,
	lastpk []sqltypes.Value, vschema *localVSchema, send func(*binlogdatapb.VStreamRowsResponse) error, vse *Engine,
	mode RowStreamerMode, conn *snapshotConn, options *binlogdatapb.VStreamOptions,
) (*rowStreamer, error) {
	config, err := GetVReplicationConfig(options)
	if err != nil {
		return nil, vterrors.Wrapf(err, "invalid VStream options")
	}
	ctx, cancel := context.WithCancel(ctx)
	return &rowStreamer{
		ctx:     ctx,
		cancel:  cancel,
		cp:      cp,
		se:      se,
		query:   query,
		lastpk:  lastpk,
		send:    send,
		vschema: vschema,
		vse:     vse,
		pktsize: DefaultPacketSizer(config.VStreamDynamicPacketSize, config.VStreamPacketSize, config.VStreamMemoryBounds),
		mode:    mode,
		conn:    conn,
		options: options,
		config:  config,

		throttlerApp: throttlerAppName(throttlerapp.RowStreamerName, options),
	}, nil
}

func (rs *rowStreamer) Cancel() {
	log.Info("Rowstreamer Cancel() called")
	rs.cancel()
}

func (rs *rowStreamer) Stream() error {
	// Ensure se is Open. If vttablet came up in a non_serving role,
	// the schema engine may not have been initialized.
	if err := rs.se.Open(); err != nil {
		return err
	}
	if err := rs.buildPlan(); err != nil {
		return err
	}
	if rs.conn == nil {
		conn, err := snapshotConnect(rs.ctx, rs.cp)
		if err != nil {
			return err
		}
		rs.conn = conn
		defer rs.conn.Close()
		if _, err := rs.conn.ExecuteFetch("set names 'binary'", 1, false); err != nil {
			return err
		}
		if _, err := conn.ExecuteFetch(fmt.Sprintf("set @@session.net_read_timeout = %v", rs.config.NetReadTimeout), 1, false); err != nil {
			return err
		}
		if _, err := conn.ExecuteFetch(fmt.Sprintf("set @@session.net_write_timeout = %v", rs.config.NetReadTimeout), 1, false); err != nil {
			return err
		}
	}
	return rs.streamQuery(rs.send)
}

func (rs *rowStreamer) buildPlan() error {
	// This pre-parsing is required to extract the table name
	// and create its metadata.
	sel, fromTable, err := analyzeSelect(rs.query, rs.se.Environment().Parser())
	if err != nil {
		return err
	}

	st, err := rs.se.GetTableForPos(rs.ctx, fromTable, "")
	if err != nil {
		return err
	}
	ti := &Table{
		Name: st.Name,
	}

	ti.Fields, err = getFields(rs.ctx, rs.cp, rs.vse.se, st.Name, rs.cp.DBName(), st.Fields)
	if err != nil {
		return err
	}

	// The plan we build is identical to the one for vstreamer.
	// This is because the row format of a read is identical
	// to the row format of a binlog event. So, the same
	// filtering will work.
	rs.plan, err = buildTablePlan(rs.se.Environment(), ti, rs.vschema, rs.query)
	if err != nil {
		log.Error("Failed to build table plan in row streamer",
			slog.String("table", ti.Name),
			slog.String("error_code", vterrors.Code(err).String()),
			slog.Any("error", err),
		)
		return err
	}

	directives := sel.Comments.Directives()
	if s, found := directives.GetString("ukColumns", ""); found {
		rs.ukColumnNames, err = textutil.SplitUnescape(s, ",")
		if err != nil {
			return err
		}
	}
	if s, found := directives.GetString("ukForce", ""); found {
		st.PKIndexName, err = url.QueryUnescape(s)
		if err != nil {
			return err
		}
	}
	rs.pkColumns, err = rs.buildPKColumns(st)
	if err != nil {
		return err
	}
	rs.sendQuery, err = rs.buildSelect(st)
	if err != nil {
		return err
	}
	return err
}

// buildPKColumnsFromUniqueKey assumes a unique key is indicated,
func (rs *rowStreamer) buildPKColumnsFromUniqueKey() ([]int, error) {
	pkColumns := make([]int, 0)
	// We wish to utilize a UNIQUE KEY which is not the PRIMARY KEY/

	for _, colName := range rs.ukColumnNames {
		index := rs.plan.Table.FindColumn(sqlparser.NewIdentifierCI(colName))
		if index < 0 {
			return pkColumns, vterrors.Errorf(vtrpcpb.Code_INTERNAL, "column %v is listed as unique key, but not present in table %v", colName, rs.plan.Table.Name)
		}
		pkColumns = append(pkColumns, index)
	}
	return pkColumns, nil
}

func (rs *rowStreamer) buildPKColumns(st *binlogdatapb.MinimalTable) ([]int, error) {
	if len(rs.ukColumnNames) > 0 {
		return rs.buildPKColumnsFromUniqueKey()
	}
	pkColumns := make([]int, 0)
	if len(st.PKColumns) == 0 {
		// Use a PK equivalent if one exists.
		pkColumns, err := rs.vse.mapPKEquivalentCols(rs.ctx, rs.cp, st)
		if err == nil && len(pkColumns) != 0 {
			return pkColumns, nil
		}

		// Fall back to using every column in the table if there's no PK or PKE.
		pkColumns = make([]int, len(st.Fields))
		for i := range st.Fields {
			pkColumns[i] = i
		}
		return pkColumns, nil
	}
	for _, pk := range st.PKColumns {
		if pk >= int64(len(st.Fields)) {
			return nil, fmt.Errorf("primary key %d refers to non-existent column", pk)
		}
		pkColumns = append(pkColumns, int(pk))
	}
	st.PKIndexName = "PRIMARY"
	return pkColumns, nil
}

func (rs *rowStreamer) buildSelect(st *binlogdatapb.MinimalTable) (string, error) {
	buf := sqlparser.NewTrackedBuffer(nil)
	// We could have used select *, but being explicit is more predictable.
	buf.Myprintf("select ")
	if rs.options == nil || !rs.options.NoTimeouts { // We don't e.g. want to add the timeout for a VDiff query
		buf.Myprintf("%s", GetVReplicationMaxExecutionTimeQueryHint(rs.config.CopyPhaseDuration))
	}
	prefix := ""
	for _, col := range rs.plan.Table.Fields {
		if rs.plan.isConvertColumnUsingUTF8(col.Name) {
			buf.Myprintf("%sconvert(%v using utf8mb4) as %v", prefix, sqlparser.NewIdentifierCI(col.Name), sqlparser.NewIdentifierCI(col.Name))
		} else if funcExpr := rs.plan.getColumnFuncExpr(col.Name); funcExpr != nil {
			buf.Myprintf("%s%s as %v", prefix, sqlparser.String(funcExpr), sqlparser.NewIdentifierCI(col.Name))
		} else {
			buf.Myprintf("%s%v", prefix, sqlparser.NewIdentifierCI(col.Name))
		}
		prefix = ", "
	}

	addPushdownExpressions := func() {
		for i, expr := range rs.plan.whereExprsToPushDown {
			if i != 0 {
				// Only AND expressions are supported.
				buf.Myprintf(" and ")
			}
			buf.Myprintf("(%s)", sqlparser.String(expr))
		}
	}
	// If we know the index name that we should be using then tell MySQL
	// to use it if possible. This helps to ensure that we are able to
	// leverage the ordering from the index itself and avoid having to
	// do a FILESORT of all the results. This index should contain all
	// of the PK columns which are used in the ORDER BY clause below.
	var indexHint string
	// If we're pushing down any expressions, we need to let the optimizer
	// choose the best index to use.
	if st.PKIndexName != "" && len(rs.plan.whereExprsToPushDown) == 0 {
		escapedPKIndexName, err := sqlescape.EnsureEscaped(st.PKIndexName)
		if err != nil {
			return "", err
		}
		indexHint = fmt.Sprintf(" force index (%s)", escapedPKIndexName)
	}
	buf.Myprintf(" from %v%s", sqlparser.NewIdentifierCS(rs.plan.Table.Name), indexHint)
	if len(rs.lastpk) != 0 { // We're in the Nth copy phase cycle and need to resume
		if len(rs.lastpk) != len(rs.pkColumns) {
			return "", vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "cannot build a row streamer plan for the %s table as a lastpk value was provided (%v) and the number of primary key values within it (%d) does not match the number of primary key columns in the table (%d)",
				st.Name, rs.lastpk, len(rs.lastpk), len(rs.pkColumns))
		}
		// A lastpk can come straight from a client's VStream request, with types
		// the client chose. Check the values against the table's own columns, and
		// write the copies typed as those columns, before any of them reaches the
		// query.
		lastpk, err := validateLastPK(rs.lastpk, rs.plan.Table.Fields, rs.pkColumns)
		if err != nil {
			return "", err
		}
		buf.WriteString(" where ")
		// This closure handles the case for composite PKs. For example,
		// if lastpk was (1,2), the where clause would be:
		// (col1 = 1 and col2 > 2) or (col1 > 1).
		// A tuple inequality like (col1,col2) > (1,2) ends up
		// being a full table scan for MySQL.
		addLastPKExpressions := func() {
			prefix := ""
			for lastcol, pkCol := range slices.Backward(rs.pkColumns) {
				buf.Myprintf("%s(", prefix)
				prefix = " or "
				for i, pk := range rs.pkColumns[:lastcol] {
					buf.Myprintf("%v = ", sqlparser.NewIdentifierCI(rs.plan.Table.Fields[pk].Name))
					writeLastPKValue(buf, lastpk[i])
					buf.Myprintf(" and ")
				}
				buf.Myprintf("%v > ", sqlparser.NewIdentifierCI(rs.plan.Table.Fields[pkCol].Name))
				writeLastPKValue(buf, lastpk[lastcol])
				buf.Myprintf(")")
			}
		}
		if len(rs.plan.whereExprsToPushDown) > 0 {
			// First we add any predicates that should be pushed down.
			addPushdownExpressions()
			// The lastpk clause is a disjunction, so it has to be parenthesized
			// as a single unit before being ANDed with the pushed down
			// predicates; otherwise AND binds more tightly than OR and the
			// trailing OR terms match rows that the pushed down predicates are
			// meant to exclude. Those rows would later be dropped in memory by
			// the plan's filters, but only after being needlessly scanned and
			// streamed by mysqld.
			buf.Myprintf(" and (")
			addLastPKExpressions()
			buf.Myprintf(")")
		} else {
			addLastPKExpressions()
		}
	} else if len(rs.plan.whereExprsToPushDown) > 0 { // We're in the first copy phase cycle
		buf.Myprintf(" where ")
		addPushdownExpressions()
	}
	buf.Myprintf(" order by ", sqlparser.NewIdentifierCS(rs.plan.Table.Name))
	prefix = ""
	for _, pk := range rs.pkColumns {
		buf.Myprintf("%s%v", prefix, sqlparser.NewIdentifierCI(rs.plan.Table.Fields[pk].Name))
		prefix = ", "
	}
	return buf.String(), nil
}

func (rs *rowStreamer) streamQuery(send func(*binlogdatapb.VStreamRowsResponse) error) error {
	throttleResponseRateLimiter := timer.NewRateLimiter(rowStreamertHeartbeatInterval)
	defer throttleResponseRateLimiter.Stop()

	var sendMu sync.Mutex
	safeSend := func(ctx context.Context, r *binlogdatapb.VStreamRowsResponse) error {
		sendMu.Lock()
		defer sendMu.Unlock()
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("row stream ended: %w", err)
		}
		return send(r)
	}
	// Let's wait until MySQL is in good shape to stream rows
	if err := rs.vse.waitForMySQL(rs.ctx, rs.cp, rs.plan.Table.Name); err != nil {
		return err
	}
	var (
		gtid       string
		rotatedLog bool
		err        error
	)
	log.Info("row streamer executing query", slog.String("query", rs.sendQuery))
	if rs.mode == RowStreamerModeSingleTable {
		gtid, rotatedLog, err = rs.conn.streamWithSnapshot(rs.ctx, rs.plan.Table.Name, rs.sendQuery)
		if err != nil {
			return err
		}
		if rotatedLog {
			rs.vse.vstreamerFlushedBinlogs.Add(1)
		}
	} else {
		// Comes here when we stream all tables. The snapshot is created just once at the start.
		if err := rs.conn.ExecuteStreamFetch(rs.query); err != nil {
			return err
		}
	}

	pkfields := make([]*querypb.Field, len(rs.pkColumns))
	for i, pk := range rs.pkColumns {
		pkfields[i] = &querypb.Field{
			Name:    rs.plan.Table.Fields[pk].Name,
			Type:    rs.plan.Table.Fields[pk].Type,
			Charset: rs.plan.Table.Fields[pk].Charset,
			Flags:   rs.plan.Table.Fields[pk].Flags,
		}
	}

	charsets := make([]collations.ID, len(rs.plan.Table.Fields))
	for i, fld := range rs.plan.Table.Fields {
		charsets[i] = collations.ID(fld.Charset)
	}
	// Each sent row carries one length per selected column; the row pool's
	// retention budget is derived from every packet's own footprint, see
	// sqltypes.RowPoolBudget.
	fields := rs.plan.fields()
	fieldCount := len(fields)

	err = safeSend(rs.ctx, &binlogdatapb.VStreamRowsResponse{
		Fields:   fields,
		Pkfields: pkfields,
		Gtid:     gtid,
	})
	if err != nil {
		return fmt.Errorf("row stream send error: %w", err)
	}

	heartbeatCtx, stopHeartbeats := context.WithCancel(rs.ctx)
	var heartbeatWG sync.WaitGroup
	defer func() {
		stopHeartbeats()
		heartbeatWG.Wait()
	}()
	heartbeatInterval := rowStreamertHeartbeatInterval
	heartbeatWG.Go(func() {
		heartbeatTicker := time.NewTicker(heartbeatInterval)
		defer heartbeatTicker.Stop()

		for {
			select {
			case <-heartbeatCtx.Done():
				return
			case <-heartbeatTicker.C:
				_ = safeSend(heartbeatCtx, &binlogdatapb.VStreamRowsResponse{Heartbeat: true})
			}
		}
	})

	var (
		response  binlogdatapb.VStreamRowsResponse
		rows      []*querypb.Row
		rowCount  int
		mysqlrow  []sqltypes.Value
		poolBytes int // retained cap (Values + Lengths) across the reused rows
	)

	lastpk := make([]sqltypes.Value, len(rs.pkColumns))
	byteCount := 0
	logger := logutil.NewThrottledLogger(rs.vse.GetTabletInfo(), throttledLoggerInterval)
	// The throttler is checked for every row; keep this stream's own cache so
	// that streams don't contend on the shared client's mutex.
	var throttleCache throttle.CheckCache
	for {
		if err := rs.ctx.Err(); err != nil {
			log.Info("Row stream ended because of ctx.Done")
			return fmt.Errorf("row stream ended: %w", err)
		}

		// check throttler.
		if checkResult, ok := rs.vse.throttlerClient.ThrottleCheckOKOrWaitAppNameCached(rs.ctx, rs.throttlerApp, &throttleCache); !ok {
			throttleResponseRateLimiter.Do(func() error {
				return safeSend(rs.ctx, &binlogdatapb.VStreamRowsResponse{Throttled: true, ThrottledReason: checkResult.Summary()})
			})
			logger.Info("Throttled streaming rows", slog.String("query", rs.sendQuery))
			continue
		}

		if mysqlrow != nil {
			mysqlrow = mysqlrow[:0]
		}
		mysqlrow, err = rs.conn.FetchNext(mysqlrow)
		if err != nil {
			return err
		}
		if mysqlrow == nil {
			break
		}
		// Compute lastpk here, because we'll need it
		// at the end after the loop exits.
		for i, pk := range rs.pkColumns {
			lastpk[i] = mysqlrow[pk]
		}

		// verify that the row should be sent
		ok, _, err := rs.plan.shouldFilter(mysqlrow, charsets)
		if err != nil {
			return err
		}
		if ok {
			filtered, err := rs.plan.mapValues(mysqlrow)
			if err != nil {
				return err
			}
			if rowCount >= len(rows) {
				rows = append(rows, &querypb.Row{})
			}
			prevCap := cap(rows[rowCount].Values) + cap(rows[rowCount].Lengths)*8
			byteCount += sqltypes.RowToProto3Inplace(filtered, rows[rowCount])
			poolBytes += cap(rows[rowCount].Values) + cap(rows[rowCount].Lengths)*8 - prevCap
			rowCount++
		}

		if rs.pktsize.ShouldSend(byteCount) {
			response.Rows = rows[:rowCount]
			response.Lastpk = sqltypes.RowToProto3(lastpk)

			rs.vse.rowStreamerNumRows.Add(int64(len(response.Rows)))
			rs.vse.rowStreamerNumPackets.Add(int64(1))
			startSend := time.Now()
			err = safeSend(rs.ctx, &response)
			if err != nil {
				return err
			}
			rs.pktsize.Record(byteCount, time.Since(startSend))
			if rs.config.VStreamMemoryBounds {
				budget := sqltypes.RowPoolBudget(byteCount, rowCount, fieldCount)
				var dropped bool
				if rows, poolBytes, dropped = trimRowPool(rows, poolBytes, budget); dropped {
					response.Rows = nil // release the dropped pool's backing array
				}
			}
			rowCount = 0
			byteCount = 0
		}
	}

	if rowCount > 0 {
		response.Rows = rows[:rowCount]
		response.Lastpk = sqltypes.RowToProto3(lastpk)

		rs.vse.rowStreamerNumRows.Add(int64(len(response.Rows)))
		err = safeSend(rs.ctx, &response)
		if err != nil {
			return err
		}
	}

	if rowStreamerBeforeReturn != nil {
		rowStreamerBeforeReturn()
	}

	return nil
}

// trimRowPool drops the whole reused row pool once the capacity it retains
// exceeds the budget of the packet it just carried (an O(1) reset, not a
// walk; see sqltypes.RowPoolBudget). Call only after the packet is sent.
func trimRowPool(rows []*querypb.Row, poolBytes, budget int) (_ []*querypb.Row, newPoolBytes int, dropped bool) {
	if poolBytes <= budget {
		return rows, poolBytes, false
	}
	return nil, 0, true
}

func GetVReplicationMaxExecutionTimeQueryHint(copyPhaseDuration time.Duration) string {
	return fmt.Sprintf("/*+ MAX_EXECUTION_TIME(%v) */ ", copyPhaseDuration.Milliseconds())
}
