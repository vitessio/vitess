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

package vstreamer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/sets"
	"vitess.io/vitess/go/vt/dbconfigs"
	"vitess.io/vitess/go/vt/key"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/schema"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/throttlerapp"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

var uvstreamerTestMode = false // Only used for testing

type tablePlan struct {
	tablePK *binlogdatapb.TableLastPK
	rule    *binlogdatapb.Rule
	// Whether the client may already have a full copy of the table, from before it resumed the copy.
	maybeCopied bool
}

type uvstreamer struct {
	ctx    context.Context
	cancel func()

	// input parameters
	vse      *Engine
	send     func([]*binlogdatapb.VEvent) error
	cp       dbconfigs.Connector
	se       *schema.Engine
	startPos string
	// Are we currently in an explicit transaction?
	// If we are not, and we're about to send ROW
	// events, then we need to send a BEGIN event first.
	inTransaction bool
	filter        *binlogdatapb.Filter
	inTablePKs    []*binlogdatapb.TableLastPK
	throttlerApp  throttlerapp.Name

	vschema *localVSchema

	// map holds tables remaining to be fully copied, it is depleted as each table gets completely copied
	plans        map[string]*tablePlan
	tablesToCopy []string

	// changes for each table being copied
	fields   []*querypb.Field
	pkfields []*querypb.Field

	// current position in the binlog for this streamer
	pos replication.Position

	// fast forward uses this to stop replicating upto the point of the last snapshot
	stopPos replication.Position

	// lastTimestampNs is the last timestamp seen so far.
	lastTimestampNs       int64
	ReplicationLagSeconds int64
	mu                    sync.Mutex

	config *uvstreamerConfig

	vs                           *vstreamer // last vstreamer created in uvstreamer
	options                      *binlogdatapb.VStreamOptions
	historianRefreshedForStartup bool
}

type uvstreamerConfig struct {
	MaxReplicationLag time.Duration
	CatchupRetryTime  time.Duration
}

func newUVStreamer(ctx context.Context, vse *Engine, cp dbconfigs.Connector, se *schema.Engine, startPos string,
	tablePKs []*binlogdatapb.TableLastPK, filter *binlogdatapb.Filter, vschema *localVSchema,
	throttlerApp throttlerapp.Name, send func([]*binlogdatapb.VEvent) error, options *binlogdatapb.VStreamOptions,
) *uvstreamer {
	ctx, cancel := context.WithCancel(ctx)
	config := &uvstreamerConfig{
		MaxReplicationLag: 1 * time.Nanosecond,
		CatchupRetryTime:  1 * time.Second,
	}
	send2 := func(evs []*binlogdatapb.VEvent) error {
		vse.vstreamerEventsStreamed.Add(int64(len(evs)))
		for _, ev := range evs {
			ev.Keyspace = vse.keyspace
			ev.Shard = vse.shard
		}
		err := send(evs)
		if err != nil {
			log.Info("uvstreamer replicate send() returned error", slog.Any("error", err))
		}
		return err
	}
	uvs := &uvstreamer{
		ctx:          ctx,
		cancel:       cancel,
		vse:          vse,
		send:         send2,
		cp:           cp,
		se:           se,
		startPos:     startPos,
		filter:       filter,
		vschema:      vschema,
		config:       config,
		inTablePKs:   tablePKs,
		throttlerApp: throttlerApp,
		options:      options,
	}

	return uvs
}

// buildTablePlan identifies the tables for the copy phase and creates the plans which consist of the lastPK seen
// for a table and its Rule (for filtering purposes by the vstreamer engine)
// it can be called
//
//	the first time, with just the filter and an empty pos
//	during a restart, with both the filter and list of TableLastPK from the vgtid
//
// The list doesn't say which of the other tables are already copied, so a restart copies all of them again.
func (uvs *uvstreamer) buildTablePlan() error {
	uvs.plans = make(map[string]*tablePlan)
	tableLastPKs := make(map[string]*binlogdatapb.TableLastPK)
	for _, tablePK := range uvs.inTablePKs {
		if tablePK != nil && tablePK.Lastpk != nil && len(tablePK.Lastpk.Fields) == 0 {
			if len(tablePK.Lastpk.Rows) == 0 {
				// A client that rebuilds the vgtid can turn an unset Lastpk into an empty one.
				tableLastPKs[tablePK.TableName] = &binlogdatapb.TableLastPK{TableName: tablePK.TableName}
				continue
			}
			return fmt.Errorf("lastpk for table %s has no fields defined", tablePK.TableName)
		}
		tableLastPKs[tablePK.TableName] = tablePK
	}
	tables := uvs.se.GetSchema()
	for range tables {
		for _, rule := range uvs.filter.Rules {
			if !strings.HasPrefix(rule.Match, "/") {
				_, ok := tables[rule.Match]
				if !ok {
					return fmt.Errorf("table %s is not present in the database", rule.Match)
				}
			}
		}
	}

	// Set of tables to copy during the copy phase. Only if we need to copy
	// specific tables, else keep it nil if we need to copy every table.
	var tablesToCopySet sets.Set[string]
	if len(uvs.options.GetTablesToCopy()) > 0 {
		tablesToCopySet = sets.New(uvs.options.GetTablesToCopy()...)
	}

	for tableName := range tables {
		rule, err := matchTable(tableName, uvs.filter, tables)
		if err != nil {
			return err
		}
		if rule == nil {
			continue
		}
		if tablesToCopySet != nil && !tablesToCopySet.Has(tableName) {
			continue
		}
		plan := &tablePlan{
			tablePK: nil,
			rule: &binlogdatapb.Rule{
				Filter: rule.Filter,
				Match:  rule.Match,
			},
		}
		tablePK, ok := tableLastPKs[tableName]
		if !ok {
			tablePK = &binlogdatapb.TableLastPK{
				TableName: tableName,
				Lastpk:    nil,
			}
		}
		plan.tablePK = tablePK
		uvs.plans[tableName] = plan
		uvs.tablesToCopy = append(uvs.tablesToCopy, tableName)
	}
	sort.Strings(uvs.tablesToCopy)

	// Tables are copied in name order, so if we still copy the same tables, only those before the last one in the
	// list can be complete. But if a table in the list is not in the plan, for example because it was dropped, its
	// entry may be left over from a copy that went on with the tables after it. Then any table can be complete.
	lastTable, canTell := "", true
	for tableName := range tableLastPKs {
		lastTable = max(lastTable, tableName)
		canTell = canTell && uvs.plans[tableName] != nil
	}
	for tableName, plan := range uvs.plans {
		plan.maybeCopied = tableName < lastTable || !canTell
	}
	return nil
}

// check which rule matches table, validate table is in schema
func matchTable(tableName string, filter *binlogdatapb.Filter, tables map[string]*schema.Table) (*binlogdatapb.Rule, error) {
	found := false
	for _, rule := range filter.Rules {
		switch {
		case tableName == rule.Match:
			found = true
		case strings.HasPrefix(rule.Match, "/"):
			expr := strings.Trim(rule.Match, "/")
			result, err := regexp.MatchString(expr, tableName)
			if err != nil {
				return nil, err
			}
			if !result {
				continue
			}
			found = true
		}
		if found {
			return &binlogdatapb.Rule{
				Match:  tableName,
				Filter: getQuery(tableName, rule.Filter),
			}, nil
		}
	}

	return nil, nil
}

// generate equivalent select statement if filter is empty or a keyrange.
func getQuery(tableName string, filter string) string {
	query := filter
	switch {
	case filter == "":
		buf := sqlparser.NewTrackedBuffer(nil)
		buf.Myprintf("select * from %v", sqlparser.NewIdentifierCS(tableName))
		query = buf.String()
	case key.IsValidKeyRange(filter):
		buf := sqlparser.NewTrackedBuffer(nil)
		buf.Myprintf("select * from %v where in_keyrange(%v)",
			sqlparser.NewIdentifierCS(tableName), sqlparser.NewStrLiteral(filter))
		query = buf.String()
	}
	return query
}

func (uvs *uvstreamer) Cancel() {
	log.Info("uvstreamer context is being cancelled")
	uvs.cancel()
}

// We have not yet implemented the logic to check if an event is for a row that is already copied,
// so we always return true so that we send all events for this table and so we don't miss events.
func (uvs *uvstreamer) isRowCopied(tableName string, ev *binlogdatapb.VEvent) bool {
	return true
}

// Only send catchup/fastforward events for tables whose copy phase is complete or in progress, or may
// have been so before the stream was resumed.
// This ensures we fulfill the at-least-once delivery semantics for events.
// TODO: filter out events for rows not yet copied. Note that we can only do this as a best-effort
// for comparable PKs.
func (uvs *uvstreamer) shouldSendEventForTable(tableName string, ev *binlogdatapb.VEvent) bool {
	table, ok := uvs.plans[tableName]
	// Event is for a table which is not in its copy phase.
	if !ok {
		return true
	}

	// The client may have rows of this table from before it resumed the copy. We copy the table again, but
	// that doesn't tell the client about the rows that were deleted in the meantime.
	if uvs.startPos != "" && table.maybeCopied {
		return true
	}

	// if table copy was not started and no tablePK was specified we can ignore catchup/fastforward events for it.
	// We must not send them: if the table was altered since, they can have the wrong column names, and the client
	// would keep a row that never existed.
	if table.tablePK == nil || table.tablePK.Lastpk == nil {
		return false
	}

	// Table is currently in its copy phase. We have not yet implemented the logic to
	// check if an event is for a row that is already copied, so we always return true
	// there so that we don't miss events.
	// We may send duplicate insert events or update/delete events for rows not yet seen
	// to the client for the table being copied. This is ok as the client is expected to be
	// idempotent: we only promise at-least-once semantics for VStream API (not exactly-once).
	// Aside: vreplication workflows handle at-least-once by adding where clauses that render
	// DML queries, related to events for rows not yet copied, as no-ops.
	return uvs.isRowCopied(tableName, ev)
}

// Do not send internal heartbeat events. Filter out the events that shouldSendEventForTable rejects.
func (uvs *uvstreamer) filterEvents(evs []*binlogdatapb.VEvent) []*binlogdatapb.VEvent {
	if len(uvs.plans) == 0 {
		return evs
	}
	var evs2 []*binlogdatapb.VEvent
	var tableName string
	var shouldSend bool

	for _, ev := range evs {
		switch ev.Type {
		case binlogdatapb.VEventType_ROW:
			tableName = ev.RowEvent.TableName
		case binlogdatapb.VEventType_FIELD:
			tableName = ev.FieldEvent.TableName
		default:
			tableName = ""
		}
		switch ev.Type {
		case binlogdatapb.VEventType_HEARTBEAT:
			shouldSend = false
		default:
			shouldSend = uvs.shouldSendEventForTable(tableName, ev)
		}

		if shouldSend {
			evs2 = append(evs2, ev)
		}
	}
	return evs2
}

// wraps the send parameter and filters events. called by fastforward/catchup
func (uvs *uvstreamer) send2(evs []*binlogdatapb.VEvent) error {
	if len(evs) == 0 {
		return nil
	}
	ev := evs[len(evs)-1]
	if ev.Timestamp != 0 {
		uvs.lastTimestampNs = ev.Timestamp * 1e9
	}
	behind := time.Now().UnixNano() - uvs.lastTimestampNs
	uvs.setReplicationLagSeconds(behind / 1e9)
	var evs2 []*binlogdatapb.VEvent
	if len(uvs.plans) > 0 {
		evs2 = uvs.filterEvents(evs)
	}
	err := uvs.send(evs2)
	if err != nil && err != io.EOF {
		log.Info("uvstreamer catchup/fastforward send() returning with send error", slog.Any("error", err))
		return err
	}
	for _, ev := range evs2 {
		if ev.Type == binlogdatapb.VEventType_GTID {
			uvs.pos, _ = replication.DecodePosition(ev.Gtid)
			if !uvs.stopPos.IsZero() && uvs.pos.AtLeast(uvs.stopPos) {
				log.Info("Reached stop position, returning io.EOF", slog.String("stop_position", replication.EncodePosition(uvs.stopPos)))
				err = io.EOF
			}
		}
	}
	if err != nil {
		log.Info("uvstreamer catchup/fastforward returning with EOF error", slog.Any("error", err))
		uvs.vse.errorCounts.Add("Send", 1)
	}
	return err
}

func (uvs *uvstreamer) sendEventsForCurrentPos() error {
	log.Info("sendEventsForCurrentPos")
	evs := []*binlogdatapb.VEvent{{
		Type: binlogdatapb.VEventType_GTID,
		Gtid: replication.EncodePosition(uvs.pos),
	}, {
		Type: binlogdatapb.VEventType_OTHER,
	}}
	if err := uvs.send(evs); err != nil {
		return wrapError(err, uvs.pos, uvs.vse)
	}
	return nil
}

func (uvs *uvstreamer) setStreamStartPosition() error {
	curPos, err := uvs.currentPosition()
	if err != nil {
		return vterrors.Wrap(err, "could not obtain current position")
	}
	if uvs.startPos == "current" {
		if err := uvs.se.Open(); err != nil {
			return wrapError(err, curPos, uvs.vse)
		}
		uvs.pos = curPos
		vs, err := uvs.newStartupVStreamer(uvs.ctx, replication.EncodePosition(curPos), replication.EncodePosition(uvs.stopPos), uvs.send, "replicate", uvs.options)
		if err != nil {
			return wrapError(err, curPos, uvs.vse)
		}
		if err := vs.refreshHistorianForStartup(uvs.ctx); err != nil {
			return wrapError(err, curPos, uvs.vse)
		}
		uvs.historianRefreshedForStartup = true
		uvs.setVs(vs)
		if err := uvs.sendEventsForCurrentPos(); err != nil {
			return wrapError(err, uvs.pos, uvs.vse)
		}
		return nil
	}
	pos, err := replication.DecodePosition(uvs.startPos)
	if err != nil {
		return vterrors.Wrap(err, "could not decode position")
	}
	if !curPos.AtLeast(pos) {
		uvs.vse.errorCounts.Add(vterrors.GTIDSetMismatch, 1)
		return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT,
			"%s: requested source position:%v, current target vrep position: %v",
			vterrors.GTIDSetMismatch, replication.EncodePosition(pos), replication.EncodePosition(curPos))
	}
	uvs.pos = pos
	return nil
}

func (uvs *uvstreamer) currentPosition() (replication.Position, error) {
	conn, err := uvs.cp.Connect(uvs.ctx)
	if err != nil {
		return replication.Position{}, err
	}
	defer conn.Close()
	return conn.PrimaryPosition()
}

// Possible states:
// 1. TablePKs nil, startPos set to gtid or "current" => start replicating from pos
// 2. TablePKs nil, startPos empty => full table copy of tables matching filter
// 3. TablePKs not nil, startPos empty => table copy (for pks > lastPK)
// 4. TablePKs not nil, startPos set => run catchup from startPos, then table copy  (for pks > lastPK),
// which includes the tables that are not in TablePKs
//
// If table copy phase should run based on one of the previous states, then only copy the tables in
// TablesToCopy list.
func (uvs *uvstreamer) init() error {
	if uvs.startPos == "" /* full copy */ || len(uvs.inTablePKs) > 0 /* resume copy */ {
		if err := uvs.buildTablePlan(); err != nil {
			return err
		}
	}
	if uvs.startPos != "" {
		if err := uvs.setStreamStartPosition(); err != nil {
			return err
		}
	}
	if uvs.pos.IsZero() && (len(uvs.plans) == 0) {
		return errors.New("stream needs a position or a table to copy")
	}
	return nil
}

// Stream streams binlog events.
func (uvs *uvstreamer) Stream() error {
	log.Info("Stream() called")
	if err := uvs.init(); err != nil {
		return err
	}
	if len(uvs.plans) > 0 {
		log.Info("TablePKs is not nil: starting copy")
		if err := uvs.copy(uvs.ctx); err != nil {
			log.Info("uvstreamer.Stream() copy returned error", slog.Any("error", err))
			uvs.vse.errorCounts.Add("Copy", 1)
			return err
		}
		if err := uvs.allCopyComplete(); err != nil {
			return err
		}
	}
	vs := uvs.vs
	if vs == nil {
		var err error
		vs, err = uvs.newStartupVStreamer(uvs.ctx, replication.EncodePosition(uvs.pos), replication.EncodePosition(uvs.stopPos), uvs.send, "replicate", uvs.options)
		if err != nil {
			return err
		}
		uvs.setVs(vs)
	}
	return vs.Stream()
}

func (uvs *uvstreamer) newStartupVStreamer(ctx context.Context, startPos, stopPos string, send func([]*binlogdatapb.VEvent) error, phase string, options *binlogdatapb.VStreamOptions) (*vstreamer, error) {
	vs, err := newVStreamer(ctx, uvs.cp, uvs.se, startPos, stopPos, uvs.filter, uvs.getVSchema(), uvs.throttlerApp, send, phase, uvs.vse, options)
	if err != nil {
		return nil, err
	}
	vs.historianRefreshedForStartup = uvs.historianRefreshedForStartup
	vs.isHistorianRefreshedForStartup = func() bool {
		return uvs.historianRefreshedForStartup
	}
	vs.markHistorianRefreshedForStartup = func() {
		uvs.historianRefreshedForStartup = true
	}
	return vs, nil
}

func (uvs *uvstreamer) lock(msg string) {
	uvs.mu.Lock()
}

func (uvs *uvstreamer) unlock(msg string) {
	uvs.mu.Unlock()
}

func (uvs *uvstreamer) setVs(vs *vstreamer) {
	uvs.lock("setVs")
	defer uvs.unlock("setVs")
	uvs.vs = vs
}

// SetVSchema updates the vstreamer against the new vschema.
func (uvs *uvstreamer) SetVSchema(vschema *localVSchema) {
	uvs.lock("SetVSchema")
	defer uvs.unlock("SetVSchema")
	uvs.vschema = vschema
	if uvs.vs != nil {
		uvs.vs.SetVSchema(vschema)
	}
}

func (uvs *uvstreamer) getVSchema() *localVSchema {
	uvs.lock("getVSchema")
	defer uvs.unlock("getVSchema")
	return uvs.vschema
}

func (uvs *uvstreamer) setCopyState(tableName string, qr *querypb.QueryResult) {
	uvs.plans[tableName].tablePK.Lastpk = qr
}

func (uvs *uvstreamer) allCopyComplete() error {
	ev := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_COPY_COMPLETED,
	}

	if err := uvs.send([]*binlogdatapb.VEvent{ev}); err != nil {
		return err
	}
	return nil
}

// dummy event sent only in test mode
func (uvs *uvstreamer) sendTestEvent(msg string) {
	if !uvstreamerTestMode {
		return
	}
	ev := &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_OTHER,
		Gtid: msg,
	}

	if err := uvs.send([]*binlogdatapb.VEvent{ev}); err != nil {
		return
	}
}

// copyComplete tells VTGate to remove the table from the TablePKs of the vgtid. If the copy of the next table
// has not started, it first adds that table, without a Lastpk. Otherwise the vgtid would have no TablePKs until
// the first rows of the next table are sent, and a stream that resumes from it would skip the rest of the copy.
func (uvs *uvstreamer) copyComplete(tableName string) error {
	evs := []*binlogdatapb.VEvent{{Type: binlogdatapb.VEventType_BEGIN}}
	if len(uvs.tablesToCopy) > 1 {
		nextTable := uvs.tablesToCopy[1]
		if uvs.plans[nextTable].tablePK.Lastpk == nil {
			evs = append(evs, &binlogdatapb.VEvent{
				Type: binlogdatapb.VEventType_LASTPK,
				LastPKEvent: &binlogdatapb.LastPKEvent{
					TableLastPK: &binlogdatapb.TableLastPK{TableName: nextTable},
				},
			})
		}
	}
	evs = append(evs, &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_LASTPK,
		LastPKEvent: &binlogdatapb.LastPKEvent{
			TableLastPK: &binlogdatapb.TableLastPK{
				TableName: tableName,
				Lastpk:    nil,
			},
			Completed: true,
		},
	}, &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_COMMIT})
	if err := uvs.send(evs); err != nil {
		return err
	}

	delete(uvs.plans, tableName)
	uvs.tablesToCopy = uvs.tablesToCopy[1:]
	return nil
}

func (uvs *uvstreamer) setPosition(gtid string, isInTx bool) error {
	if gtid == "" {
		return errors.New("empty gtid passed to setPosition")
	}
	pos, err := replication.DecodePosition(gtid)
	if err != nil {
		return err
	}
	if pos.Equal(uvs.pos) {
		return nil
	}
	gtidEvent := &binlogdatapb.VEvent{
		Type:     binlogdatapb.VEventType_GTID,
		Gtid:     gtid,
		Keyspace: uvs.vse.keyspace,
		Shard:    uvs.vse.shard,
	}

	var evs []*binlogdatapb.VEvent
	if !isInTx {
		evs = append(evs, &binlogdatapb.VEvent{
			Type:     binlogdatapb.VEventType_BEGIN,
			Keyspace: uvs.vse.keyspace,
			Shard:    uvs.vse.shard,
		})
	}
	evs = append(evs, gtidEvent)
	if !isInTx {
		evs = append(evs, &binlogdatapb.VEvent{
			Type:     binlogdatapb.VEventType_COMMIT,
			Keyspace: uvs.vse.keyspace,
			Shard:    uvs.vse.shard,
		})
	}
	if err := uvs.send(evs); err != nil {
		return err
	}
	uvs.pos = pos
	return nil
}

func (uvs *uvstreamer) getReplicationLagSeconds() int64 {
	uvs.mu.Lock()
	defer uvs.mu.Unlock()
	return uvs.ReplicationLagSeconds
}

func (uvs *uvstreamer) setReplicationLagSeconds(sbm int64) {
	uvs.mu.Lock()
	defer uvs.mu.Unlock()
	uvs.ReplicationLagSeconds = sbm
}
