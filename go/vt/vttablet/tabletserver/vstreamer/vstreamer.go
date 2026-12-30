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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/prototext"

	"vitess.io/vitess/go/constants/sidecar"
	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/binlog"
	"vitess.io/vitess/go/vt/dbconfigs"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/logutil"
	vtschema "vitess.io/vitess/go/vt/schema"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vterrors"
	vttablet "vitess.io/vitess/go/vt/vttablet/common"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/schema"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/throttlerapp"

	mysqlbinlog "vitess.io/vitess/go/mysql/binlog"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

const (
	trxHistoryLenQuery        = `select count as history_len from information_schema.INNODB_METRICS where name = 'trx_rseg_history_len'`
	replicaLagQuery           = `show replica status`
	legacyLagQuery            = `show slave status`
	hostQuery                 = `select @@hostname as hostname, @@port as port`
	fullyThrottledMetricLabel = "FullyThrottledTimeout"
)

// HeartbeatTime is set to slightly below 1s, compared to idleTimeout
// set by VPlayer at slightly above 1s. This minimizes conflicts
// between the two timeouts.
var HeartbeatTime = 900 * time.Millisecond

// How long we can be fully throttled before returning an error.
// If we hit this then we can surface a metric for operators and we can run the tablet picker again
// to try and pick another tablet which is perhaps less burdened. Running the tablet picker also gives
// us a natural backoff period.
var fullyThrottledTimeout = 10 * time.Minute

// throttleRetryInterval is how often a throttled stream checks the throttler
// again, the same pause as the throttler client's own wait.
const throttleRetryInterval = 250 * time.Millisecond

// FullyThrottledErrorPrefix starts the error a vstreamer returns when it has
// been fully throttled for longer than fullyThrottledTimeout. VReplication
// matches it in the error text, the only part of the error that reaches it
// from a remote source tablet.
const FullyThrottledErrorPrefix = "vstreamer has been fully throttled for more than"

// vstreamer is for serving a single vreplication stream on the source side.
type vstreamer struct {
	ctx    context.Context
	cancel func()

	cp           dbconfigs.Connector
	se           *schema.Engine
	startPos     string
	filter       *binlogdatapb.Filter
	tableMatcher *tableRuleMatcher // built from filter on first use: see filterMatcher
	send         func([]*binlogdatapb.VEvent) error
	throttlerApp throttlerapp.Name

	vevents        chan *localVSchema
	vschema        *localVSchema
	plans          map[uint64]*streamerPlan
	journalTableID uint64
	versionTableID uint64

	// format and pos are updated by parseEvent.
	format         mysql.BinlogFormat
	pos            replication.Position
	stopPos        string
	commitParent   int64
	sequenceNumber int64
	// eventGTID is the formatted GTID of the current transaction, or empty
	// outside one. It is set by setEventGTID and stamped on each VEvent.
	eventGTID string
	// gtid is the GTID of the last GTID event. For a DDL, it is the DDL's own GTID, which
	// parseEvent passes to ReloadAtDDL. It is nil before the first GTID event, and from
	// each binlog file boundary (a rotate, stop, format description or previous-GTIDs event)
	// until the next GTID event. setEventGTID sets and clears it together with eventGTID.
	gtid replication.GTID

	phase   string
	vse     *Engine
	options *binlogdatapb.VStreamOptions
	config  *vttablet.VReplicationConfig

	historianRefreshedForStartup     bool
	isHistorianRefreshedForStartup   func() bool
	markHistorianRefreshedForStartup func()

	eventTypesToStream map[binlogdatapb.VEventType]bool

	// throttleCheckForTest, if set, replaces the throttler check, so a test
	// can throttle and release a running stream.
	throttleCheckForTest func() (*throttle.CheckResult, bool)

	// payloadEventRead, set by parseEvents while it groups transactions, is
	// called with the size of each internal event of a compressed
	// transaction as parseEvent reads it: a small payload event can expand to
	// a very large transaction, which must count toward the bytes read since
	// a commit was held. If it returns io.EOF, the consumer stopped the
	// stream: parseEvent then returns errStreamStopped.
	payloadEventRead func(size int) error

	// flushHeld, set by parseEvents while it groups transactions, sends the
	// transactions it holds. parseEvent calls it before it reloads the
	// schema at a DDL, which waits for MySQL to commit the DDL and can take
	// a while. If it returns io.EOF, the consumer stopped the stream:
	// parseEvent then returns errStreamStopped.
	flushHeld func() error

	// schemaReloadForTest, if set, is called as parseEvent starts to reload
	// the schema at a DDL.
	schemaReloadForTest func()
}

// streamerPlan extends the original plan to also include
// the TableMap, which comes from the binlog. It's used
// to extract values from the ROW events.
type streamerPlan struct {
	*Plan
	TableMap *mysql.TableMap
}

// newVStreamer creates a new vstreamer.
// cp: the mysql conn params.
// sh: the schema engine. The vstreamer uses it to convert the TableMap into field info.
// startPos: a flavor compliant position to stream from. This can also contain the special
//
//	value "current", which means start from the current position.
//
// filter: the list of filtering rules. If a rule has a select expression for its filter,
//
//	the select list can only reference direct columns. No other expressions are allowed.
//	The select expression is allowed to contain the special 'in_keyrange()' function which
//	will return the keyspace id of the row. Examples:
//	"select * from t", same as an empty Filter,
//	"select * from t where in_keyrange('-80')", same as "-80",
//	"select * from t where in_keyrange(col1, 'hash', '-80')",
//	"select col1, col2 from t where...",
//	"select col1, keyspace_id() from t where...".
//	Only "in_keyrange" and limited comparison operators (see enum Opcode in planbuilder.go) are supported in the where clause.
//	Other constructs like joins, group by, etc. are not supported.
//
// vschema: the current vschema. This value can later be changed through the SetVSchema method.
// send: callback function to send events.
func newVStreamer(ctx context.Context, cp dbconfigs.Connector, se *schema.Engine, startPos string, stopPos string,
	filter *binlogdatapb.Filter, vschema *localVSchema, throttlerApp throttlerapp.Name,
	send func([]*binlogdatapb.VEvent) error, phase string, vse *Engine, options *binlogdatapb.VStreamOptions,
) (*vstreamer, error) {
	config, err := GetVReplicationConfig(options)
	if err != nil {
		return nil, vterrors.Wrapf(err, "invalid VStream options")
	}
	ctx, cancel := context.WithCancel(ctx)
	return &vstreamer{
		ctx:          ctx,
		cancel:       cancel,
		cp:           cp,
		se:           se,
		startPos:     startPos,
		stopPos:      stopPos,
		throttlerApp: throttlerApp,
		filter:       filter,
		send:         send,
		vevents:      make(chan *localVSchema, 1),
		vschema:      vschema,
		plans:        make(map[uint64]*streamerPlan),
		phase:        phase,
		vse:          vse,
		options:      options,
		config:       config,
	}, nil
}

// SetVSchema updates the vstreamer against the new vschema.
func (vs *vstreamer) SetVSchema(vschema *localVSchema) {
	// Since vs.Stream is a single-threaded loop. We just send an event to
	// that thread, which helps us avoid mutexes to update the plans.
	select {
	case vs.vevents <- vschema:
	case <-vs.ctx.Done():
	default: // if there is a pending vschema in the channel, drain it and update it with the latest one
		select {
		case <-vs.vevents:
			vs.vevents <- vschema
		default:
		}
	}
}

// setEventGTID records gtid and formats it into eventGTID, or clears both if
// gtid is nil.
func (vs *vstreamer) setEventGTID(gtid replication.GTID) {
	vs.gtid = gtid
	vs.eventGTID = ""
	if gtid != nil {
		vs.eventGTID = gtid.String()
	}
}

// Cancel stops the streaming.
func (vs *vstreamer) Cancel() {
	vs.cancel()
}

// Stream streams binlog events.
func (vs *vstreamer) Stream() error {
	ctx := context.Background()
	vs.vse.vstreamerCount.Add(1)
	defer func() {
		ctx.Done()
		vs.vse.vstreamerCount.Add(-1)
	}()
	vs.vse.vstreamersCreated.Add(1)
	log.Info("Starting Stream()", slog.String("start_position", vs.startPos))
	pos, err := replication.DecodePosition(vs.startPos)
	if err != nil {
		vs.vse.errorCounts.Add("StreamRows", 1)
		vs.vse.vstreamersEndedWithErrors.Add(1)
		return vterrors.Wrapf(err, "failed to determine starting position")
	}
	vs.pos = pos
	if vs.options != nil && len(vs.options.EventTypes) > 0 {
		vs.eventTypesToStream = make(map[binlogdatapb.VEventType]bool, len(vs.options.EventTypes))
		for _, eventType := range vs.options.EventTypes {
			vs.eventTypesToStream[eventType] = true
		}
	}
	return vs.replicate(ctx)
}

// Stream streams binlog events.
func (vs *vstreamer) replicate(ctx context.Context) error {
	// Ensure se is Open. If vttablet came up in a non_serving role,
	// the schema engine may not have been initialized.
	if err := vs.se.Open(); err != nil {
		return wrapError(err, vs.pos, vs.vse)
	}
	if err := vs.refreshHistorianForStartup(ctx); err != nil {
		return wrapError(err, vs.pos, vs.vse)
	}

	conn, err := binlog.NewBinlogConnection(vs.cp)
	if err != nil {
		return wrapError(err, vs.pos, vs.vse)
	}
	defer conn.Close()

	if vs.config.VStreamCatchupBatching {
		conn.EnableReadAhead(catchupReadAheadBytes)
	}

	events, errs, err := conn.StartBinlogDumpFromPosition(vs.ctx, "", vs.pos)
	if err != nil {
		return wrapError(err, vs.pos, vs.vse)
	}
	err = vs.parseEvents(vs.ctx, events, errs, conn.EventReceived)
	return wrapError(err, vs.pos, vs.vse)
}

func (vs *vstreamer) refreshHistorianForStartup(ctx context.Context) error {
	if vs.historianRefreshedForStartup {
		return nil
	}
	if vs.isHistorianRefreshedForStartup != nil && vs.isHistorianRefreshedForStartup() {
		vs.historianRefreshedForStartup = true
		return nil
	}
	if err := vs.se.RefreshHistorianForStreamStart(ctx); err != nil {
		return err
	}
	vs.historianRefreshedForStartup = true
	if vs.markHistorianRefreshedForStartup != nil {
		vs.markHistorianRefreshedForStartup()
	}
	return nil
}

// parseEvents parses and sends events.
// eventReceived is called with each event taken from events: with binlog
// read-ahead on, it frees the event's room, so a binlog reader waiting for
// room can go on.
func (vs *vstreamer) parseEvents(ctx context.Context, events <-chan mysql.BinlogEvent, errs <-chan error, eventReceived func(mysql.BinlogEvent)) (err error) {
	// bufferAndTransmit uses bufferedEvents and curSize to buffer events.
	var (
		bufferedEvents []*binlogdatapb.VEvent
		curSize        int

		// Grouping: while catching up, a COMMIT is not sent at once if the
		// next binlog event is already waiting; the next transactions are
		// appended to the same message, up to maxGroup transactions or the
		// packet size. groupedTxns counts the completed transactions held in
		// bufferedEvents[:groupEnd], whose size is groupEndSize.
		maxGroup     = vs.groupTransactions()
		groupedTxns  int
		groupEnd     int
		groupEndSize int
		// txnHasJournal stops grouping after a journal transaction: vtgate
		// ends its stream there. It belongs to the transaction, not the
		// group, so it is cleared only when the transaction ends: held
		// commits can be sent, or a packet split, in the middle of it.
		txnHasJournal bool
		// readSinceHold counts the binlog bytes read since a commit was last
		// held. A large transaction whose rows are all filtered out adds
		// nothing to the message, so this bounds how long held commits wait.
		readSinceHold int
	)
	resetGroup := func() {
		groupedTxns, groupEnd, groupEndSize, readSinceHold = 0, 0, 0, 0
	}
	// groupedEventSize is what a non-row event adds toward the packet size
	// while grouping, so that a run of filtered-out transactions (BEGIN, GTID,
	// COMMIT, no rows) is bounded too. A ROWS_QUERY event carries its
	// statement, streamed even when the filter drops the rows, so that counts
	// in full, as does a DDL; FIELD and JOURNAL events are rare enough to size
	// exactly.
	groupedEventSize := func(vevent *binlogdatapb.VEvent) int {
		switch vevent.Type {
		case binlogdatapb.VEventType_ROWS_QUERY, binlogdatapb.VEventType_DDL:
			return groupedEventOverhead + len(vevent.Statement)
		case binlogdatapb.VEventType_FIELD, binlogdatapb.VEventType_JOURNAL:
			return vevent.SizeVT()
		default:
			return groupedEventOverhead + len(vevent.Gtid)
		}
	}
	// flushGroup sends the completed transactions held back by grouping, and
	// keeps any partial transaction that follows them.
	flushGroup := func() error {
		if groupedTxns == 0 {
			return nil
		}
		vevents := bufferedEvents[:groupEnd:groupEnd]
		bufferedEvents = append([]*binlogdatapb.VEvent(nil), bufferedEvents[groupEnd:]...)
		curSize -= groupEndSize
		resetGroup()
		if len(vevents) == 0 {
			return nil
		}
		return vs.send(vevents)
	}
	// A stream that ends with an error first sends the complete transactions
	// it holds. Without grouping they would have been sent already, and the
	// error's position includes them: a retry would hold and drop them
	// again, and moving the workflow past the failed event would skip them.
	defer func() {
		if err == nil || groupedTxns == 0 {
			return
		}
		if flushErr := flushGroup(); flushErr != nil && flushErr != io.EOF {
			log.Warn("failed to send grouped transactions before ending the stream",
				slog.Any("error", flushErr), slog.Any("stream_error", err))
		}
	}()

	// Only the following patterns are possible:
	// BEGIN->ROWs or Statements->GTID->COMMIT. In the case of large transactions, this can be broken into chunks.
	// BEGIN->JOURNAL->GTID->COMMIT
	// GTID->DDL
	// GTID->OTHER
	// HEARTBEAT is issued if there's inactivity, which is likely
	// to happen between one group of events and another.
	//
	// Buffering only takes row or statement lengths into consideration.
	// Length of other events is considered negligible.
	// If a new row event causes the packet size to be exceeded,
	// all existing rows are sent without the new row.
	// If a single row exceeds the packet size, it will be in its own packet.
	bufferAndTransmit := func(vevent *binlogdatapb.VEvent) error {
		vevent.Keyspace = vs.vse.keyspace
		vevent.Shard = vs.vse.shard

		shouldBuffer := func(vevent *binlogdatapb.VEvent) bool {
			if vs.eventTypesToStream != nil && !vs.eventTypesToStream[vevent.Type] {
				return false
			}
			return true
		}

		switch vevent.Type {
		case binlogdatapb.VEventType_PREVIOUS_GTIDS:
			// At this time do nothing. Ideally we would issue a `bufferedEvents = append(bufferedEvents, vevent)`,
			// ie merged into the `case` clause below.
			// But at this time the tests will fail as this event is unexpected. This is a TODO for the earliest
			// opportunity to work on this.
		case binlogdatapb.VEventType_GTID, binlogdatapb.VEventType_BEGIN, binlogdatapb.VEventType_FIELD,
			binlogdatapb.VEventType_JOURNAL, binlogdatapb.VEventType_ROWS_QUERY:
			// We never have to send GTID, BEGIN, FIELD events on their own.
			// A JOURNAL event is always preceded by a BEGIN and followed by a COMMIT.
			// A ROWS_QUERY event always precedes the ROW events it describes.
			// So, we don't have to send it right away.
			if vevent.Type == binlogdatapb.VEventType_JOURNAL {
				txnHasJournal = true
			}
			if shouldBuffer(vevent) {
				if maxGroup > 1 {
					size := groupedEventSize(vevent)
					// Send the held transactions first if this event would
					// take the message over the packet size.
					if groupedTxns > 0 && curSize+size > vs.config.VStreamPacketSize {
						if err := flushGroup(); err != nil {
							return err
						}
					}
					curSize += size
				}
				bufferedEvents = append(bufferedEvents, vevent)
			}
		case binlogdatapb.VEventType_COMMIT, binlogdatapb.VEventType_DDL, binlogdatapb.VEventType_OTHER,
			binlogdatapb.VEventType_HEARTBEAT, binlogdatapb.VEventType_VERSION:
			// COMMIT, DDL, OTHER and HEARTBEAT must be immediately sent.
			// Although unlikely, it's possible to get a HEARTBEAT in the middle
			// of a transaction. If so, we still send the partial transaction along
			// with the heartbeat.
			//
			// Even when one of these terminal event types is filtered from output,
			// it still has to reach this flushing path. Otherwise any requested
			// events we have already buffered (for example GTIDs in a filtered
			// GTID+DDL stream) would remain buffered until a later heartbeat and
			// could grow without bound on a busy stream.
			if shouldBuffer(vevent) {
				// A large DDL goes without the held transactions if together
				// they would go over the packet size.
				if vevent.Type == binlogdatapb.VEventType_DDL && groupedTxns > 0 &&
					curSize+groupedEventSize(vevent) > vs.config.VStreamPacketSize {
					if err := flushGroup(); err != nil {
						return err
					}
				}
				bufferedEvents = append(bufferedEvents, vevent)
			}
			if vevent.Type == binlogdatapb.VEventType_COMMIT && maxGroup > 1 {
				if shouldBuffer(vevent) {
					curSize += groupedEventSize(vevent)
				}
				// Hold the commit back only if another binlog event is already
				// waiting, so a caught-up stream sends each commit at once.
				if !txnHasJournal && len(events) > 0 && groupedTxns+1 < maxGroup &&
					curSize < vs.config.VStreamPacketSize {
					groupedTxns++
					groupEnd = len(bufferedEvents)
					groupEndSize = curSize
					readSinceHold = 0
					vs.vse.vstreamerGroupedCommits.Add(1)
					return nil
				}
			}
			vevents := bufferedEvents
			bufferedEvents = nil
			curSize = 0
			resetGroup()
			switch vevent.Type {
			case binlogdatapb.VEventType_COMMIT, binlogdatapb.VEventType_DDL, binlogdatapb.VEventType_OTHER:
				txnHasJournal = false // The transaction has ended.
			}
			if len(vevents) == 0 {
				return nil
			}
			return vs.send(vevents)
		case binlogdatapb.VEventType_INSERT, binlogdatapb.VEventType_DELETE, binlogdatapb.VEventType_UPDATE, binlogdatapb.VEventType_REPLACE:
			if !shouldBuffer(vevent) {
				return nil
			}
			newSize := len(vevent.GetDml())
			if curSize+newSize > vs.config.VStreamPacketSize {
				vs.vse.vstreamerNumPackets.Add(1)
				vevents := bufferedEvents
				bufferedEvents = []*binlogdatapb.VEvent{vevent}
				curSize = newSize
				resetGroup()
				return vs.send(vevents)
			}
			curSize += newSize
			bufferedEvents = append(bufferedEvents, vevent)
		case binlogdatapb.VEventType_ROW:
			if !shouldBuffer(vevent) {
				return nil
			}
			// ROW events happen inside transactions. So, we can chunk them.
			// Buffer everything until packet size is reached, and then send.
			newSize := 0
			for _, rowChange := range vevent.RowEvent.RowChanges {
				if rowChange.Before != nil {
					newSize += len(rowChange.Before.Values)
					if maxGroup > 1 {
						newSize += groupedRowSize(rowChange.Before)
					}
				}
				if rowChange.After != nil {
					newSize += len(rowChange.After.Values)
					if maxGroup > 1 {
						newSize += groupedRowSize(rowChange.After)
					}
				}
			}
			if curSize+newSize > vs.config.VStreamPacketSize {
				vs.vse.vstreamerNumPackets.Add(1)
				vevents := bufferedEvents
				bufferedEvents = []*binlogdatapb.VEvent{vevent}
				curSize = newSize
				resetGroup()
				return vs.send(vevents)
			}
			curSize += newSize
			bufferedEvents = append(bufferedEvents, vevent)
		default:
			vs.vse.errorCounts.Add("BufferAndTransmit", 1)
			return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "usupported event type %s found for event: %+v",
				vevent.Type.String(), vevent)
		}
		return nil
	}

	// Main loop: calls bufferAndTransmit as events arrive.
	hbTimer := time.NewTimer(HeartbeatTime)
	defer hbTimer.Stop()

	injectHeartbeat := func(throttled bool, throttledReason string) error {
		select {
		case <-ctx.Done():
			return vterrors.Errorf(vtrpcpb.Code_CANCELED, "context has expired")
		default:
			now := time.Now().UnixNano()
			err := bufferAndTransmit(&binlogdatapb.VEvent{
				Type:            binlogdatapb.VEventType_HEARTBEAT,
				Timestamp:       now / 1e9,
				CurrentTime:     now,
				Throttled:       throttled,
				ThrottledReason: throttledReason,
			})
			return err
		}
	}

	logger := logutil.NewThrottledLogger(vs.vse.GetTabletInfo(), throttledLoggerInterval)
	// The throttler gates the events case of the select below. While
	// throttled, the loop stops taking binlog events, which in turn blocks
	// the binlog connection, but keeps serving vschema changes, errors,
	// cancellation and heartbeats. Checking here rather than in a goroutine
	// between the binlog connection and this loop saves a goroutine handoff
	// per event.
	var throttledSince time.Time
	throttleRetry := time.NewTimer(throttleRetryInterval)
	throttleRetry.Stop()
	defer throttleRetry.Stop()
	// retried is set when the last iteration only re-checked the throttler:
	// the heartbeat timer then keeps running, so that a throttled stream
	// still sends a heartbeat every HeartbeatTime.
	retried := false
	// allowed is set once the throttler has let the next event through, and
	// cleared when that event is taken. The throttler is checked once per
	// event, before taking it, and not again while the stream waits for it:
	// a stream that is idle when it becomes throttled isn't counted as
	// throttled and doesn't reach the fully-throttled timeout, as with the
	// forwarding goroutine this replaced. Its heartbeats still report the
	// throttler's state.
	allowed := false
	// sendHeld sends the held commits. An io.EOF (the consumer stopped the
	// stream) is returned as is.
	sendHeld := func() error {
		if err := flushGroup(); err != nil {
			if err == io.EOF {
				return err
			}
			vs.vse.errorCounts.Add("Send", 1)
			return vterrors.Wrapf(err, "failed to send grouped transactions")
		}
		return nil
	}
	// countRead counts binlog bytes read while commits are held, and sends
	// them once more than the packet size has been read since the last one
	// was held.
	countRead := func(size int) error {
		if groupedTxns == 0 {
			return nil
		}
		readSinceHold += size
		if readSinceHold <= vs.config.VStreamPacketSize {
			return nil
		}
		return sendHeld()
	}
	if maxGroup > 1 {
		vs.payloadEventRead = countRead
		vs.flushHeld = sendHeld
		defer func() { vs.payloadEventRead, vs.flushHeld = nil, nil }()
	}

	// readerErr holds a binlog read error that arrived while events read
	// before it were still queued (with read-ahead): it is returned once they
	// are processed, as the reader hands over every event before its error
	// when nothing is queued. The reader sends at most one error and then
	// closes errs, so readerErrs stops being selected once it is received.
	var readerErr error
	readerErrs := errs

	for {
		if !retried {
			// Since Go 1.23, Reset leaves no stale tick in the channel to drain.
			hbTimer.Reset(HeartbeatTime)
		}
		retried = false

		throttledEvents := events
		var throttleRetryC <-chan time.Time
		if !allowed {
			checkResult, ok := vs.throttleCheckOK(ctx)
			if ok {
				allowed = true
				if !throttledSince.IsZero() {
					throttledSince = time.Time{} // We are no longer fully throttled
					throttleRetry.Stop()
				}
			} else {
				vs.vse.throttledCounts.Add(1)
				now := time.Now()
				if throttledSince.IsZero() {
					throttledSince = now
				} else if now.Sub(throttledSince) > fullyThrottledTimeout {
					vs.vse.errorCounts.Add(fullyThrottledMetricLabel, 1)
					return vterrors.Errorf(vtrpcpb.Code_INTERNAL, "%s %v, giving up so that we can retry", FullyThrottledErrorPrefix, fullyThrottledTimeout)
				}
				attrs := append([]slog.Attr{slog.String("workflow", vs.filter.GetWorkflowName())}, checkResult.LogAttrs()...)
				logger.Info("vstreamer throttled", attrs...)
				throttledEvents = nil // Don't take events until the throttler allows it.
				// Don't hold grouped commits while throttled.
				if err := flushGroup(); err != nil {
					if err == io.EOF {
						return nil
					}
					vs.vse.errorCounts.Add("Send", 1)
					return vterrors.Wrapf(err, "failed to send grouped transactions")
				}
				throttleRetry.Reset(throttleRetryInterval)
				throttleRetryC = throttleRetry.C
			}
		}
		// Commits are held only while more binlog events are queued. If those
		// events ended no transaction (for example a binlog rotation), send
		// the held commits now rather than wait for the next transaction or
		// heartbeat.
		if groupedTxns > 0 && len(events) == 0 {
			if err := flushGroup(); err != nil {
				if err == io.EOF {
					return nil
				}
				vs.vse.errorCounts.Add("Send", 1)
				return vterrors.Wrapf(err, "failed to send grouped transactions")
			}
		}
		if readerErr != nil && len(events) == 0 {
			return readerErr
		}

		select {
		case ev, ok := <-throttledEvents:
			allowed = false
			if !ok {
				if readerErr != nil {
					return readerErr
				}
				select {
				case err := <-errs:
					return err
				case <-ctx.Done():
					return nil
				default:
				}
				return vterrors.Errorf(vtrpcpb.Code_ABORTED, "unexpected server EOF while parsing events")
			}
			eventReceived(ev)
			if err := countRead(len(ev.Bytes())); err != nil {
				if err == io.EOF {
					return nil
				}
				return err
			}
			vevents, err := vs.parseEvent(ev, bufferAndTransmit)
			if err != nil {
				if err == errStreamStopped {
					return nil
				}
				vs.vse.errorCounts.Add("ParseEvent", 1)
				return err
			}
			for _, vevent := range vevents {
				if err := bufferAndTransmit(vevent); err != nil {
					if err == io.EOF {
						return nil
					}
					vs.vse.errorCounts.Add("BufferAndTransmit", 1)
					return vterrors.Wrapf(err, "error sending event: %+v", vevent)
				}
			}
		case vs.vschema = <-vs.vevents:
			select {
			case err, ok := <-readerErrs:
				readerErrs = nil
				if ok {
					readerErr = err
				}
				if len(events) == 0 {
					return readerErr
				}
			case <-ctx.Done():
				return nil
			default:
			}
			if err := vs.rebuildPlans(); err != nil {
				return vterrors.Wrap(err, "failed to rebuild replication plans after vschema change notification")
			}
		case err, ok := <-readerErrs:
			readerErrs = nil
			if ok {
				readerErr = err
			}
			if len(events) == 0 {
				return readerErr
			}
		case <-ctx.Done():
			return nil
		case <-throttleRetryC:
			retried = true
		case <-hbTimer.C:
			checkResult, ok := vs.throttleCheckOK(ctx)
			if err := injectHeartbeat(!ok, checkResult.Summary()); err != nil {
				if err == io.EOF {
					return nil
				}
				vs.vse.errorCounts.Add("Send", 1)
				return vterrors.Wrapf(err, "failed to send heartbeat event")
			}
		}
	}
}

// filterMatcher returns the matcher for the stream's filter, which it builds
// on first use.
func (vs *vstreamer) filterMatcher() *tableRuleMatcher {
	if vs.tableMatcher == nil {
		vs.tableMatcher = newTableRuleMatcher(vs.filter)
	}
	return vs.tableMatcher
}

// Catch-up batching (--vstream-catchup-batching): a stream that is behind
// reads the binlog ahead of processing it, and groups transactions into one
// message while the next binlog event is already waiting.
const (
	// catchupMaxGroupedTxns is the most transactions in one message.
	catchupMaxGroupedTxns = 32
	// groupedEventOverhead is what a non-row event counts toward the packet
	// size while transactions are grouped.
	groupedEventOverhead = 64
	// groupedRowOverhead is what a row image counts toward the packet size,
	// besides its values and lengths, while transactions are grouped.
	groupedRowOverhead = 8
)

// groupedRowSize is what a row image counts toward the packet size, besides
// its values, while transactions are grouped: its lengths take one or two
// bytes per column on the wire, so a row of NULLs, with next to no values,
// still counts. It is cheaper than the row's serialized size, which would
// walk every row on the hot path.
func groupedRowSize(row *querypb.Row) int {
	return groupedRowOverhead + 2*len(row.Lengths)
}

// errStreamStopped is returned by parseEvent when the consumer stopped the
// stream (its send returned io.EOF) while parseEvent was reading a compressed
// transaction or at a DDL, as it sent held transactions or streamed a large
// transaction's internal events: parseEvents then ends the stream without an
// error.
var errStreamStopped = errors.New("stream stopped by its consumer")

// catchupReadAheadBytes bounds the binlog events the reader may queue ahead
// of the stream. A variable for tests.
var catchupReadAheadBytes = 256 * 1024

// groupTransactions returns the most transactions this stream may put in one
// message, or 0 when grouping is off. Fast-forward never groups: its caller
// must stop exactly at a position, and checks it once per message.
func (vs *vstreamer) groupTransactions() int {
	if vs.phase == "fastforward" || vs.config == nil || !vs.config.VStreamCatchupBatching {
		return 0
	}
	return catchupMaxGroupedTxns
}

// throttleCheckOK checks the throttler for this stream, without waiting.
func (vs *vstreamer) throttleCheckOK(ctx context.Context) (*throttle.CheckResult, bool) {
	if vs.throttleCheckForTest != nil {
		return vs.throttleCheckForTest()
	}
	return vs.vse.throttlerClient.ThrottleCheckOK(ctx, vs.throttlerApp)
}

// parseEvent parses an event from the binlog and converts it to a list of VEvents.
// The bufferAndTransmit function must be passed if the event is a TransactionPayloadEvent
// as for larger payloads (> ZstdInMemoryDecompressorMaxSize) the internal events need
// to be streamed directly here in order to avoid holding the entire payload's contents,
// which can be 10s or even 100s of GiBs, all in memory.
func (vs *vstreamer) parseEvent(ev mysql.BinlogEvent, bufferAndTransmit func(vevent *binlogdatapb.VEvent) error) ([]*binlogdatapb.VEvent, error) {
	if !ev.IsValid() {
		return nil, fmt.Errorf("can't parse binlog event: invalid data: %#v", ev)
	}

	// We need to keep checking for FORMAT_DESCRIPTION_EVENT even after we've
	// seen one, because another one might come along (e.g. on log rotate due to
	// binlog settings change) that changes the format.
	if ev.IsFormatDescription() {
		var err error
		vs.format, err = ev.Format()
		if err != nil {
			return nil, fmt.Errorf("can't parse FORMAT_DESCRIPTION_EVENT: %v, event data: %#v", err, ev)
		}
		vs.setEventGTID(nil)
		return nil, nil
	}

	// We can't parse anything until we get a FORMAT_DESCRIPTION_EVENT that
	// tells us the size of the event header.
	if vs.format.IsZero() {
		// The only thing that should come before the FORMAT_DESCRIPTION_EVENT
		// is a fake ROTATE_EVENT, which the primary sends to tell us the name
		// of the current log file.
		if ev.IsRotate() {
			return nil, nil
		}
		return nil, fmt.Errorf("got a real event before FORMAT_DESCRIPTION_EVENT: %#v", ev)
	}

	// Strip the checksum, if any. We don't actually verify the checksum, so discard it.
	ev, _, err := ev.StripChecksum(vs.format)
	if err != nil {
		return nil, fmt.Errorf("can't strip checksum from binlog event: %v, event data: %#v", err, ev)
	}

	shouldSend := func(evType binlogdatapb.VEventType) bool {
		if vs.eventTypesToStream != nil && !vs.eventTypesToStream[evType] {
			return false
		}
		return true
	}

	timeNowUnixNano := time.Now().UnixNano()
	var vevents []*binlogdatapb.VEvent
	switch {
	case ev.IsRotate(), ev.IsStop():
		vs.setEventGTID(nil)
	case ev.IsPreviousGTIDs():
		if !shouldSend(binlogdatapb.VEventType_PREVIOUS_GTIDS) {
			return nil, nil
		}
		vevents = append(vevents, &binlogdatapb.VEvent{
			Type: binlogdatapb.VEventType_PREVIOUS_GTIDS,
		})
		vs.setEventGTID(nil)
	case ev.IsGTID():
		gtid, hasBegin, commitParent, sequenceNumber, err := ev.GTID(vs.format)
		if err != nil {
			return nil, vterrors.Wrapf(err, "failed to get GTID from binlog event: %#v", ev)
		}
		if hasBegin && shouldSend(binlogdatapb.VEventType_BEGIN) {
			vevents = append(vevents, &binlogdatapb.VEvent{
				Type:           binlogdatapb.VEventType_BEGIN,
				CommitParent:   commitParent,
				SequenceNumber: sequenceNumber,
			})
		}
		vs.pos = replication.AppendGTID(vs.pos, gtid)
		vs.commitParent = commitParent
		vs.sequenceNumber = sequenceNumber
		vs.setEventGTID(gtid)
	case ev.IsXID():
		if shouldSend(binlogdatapb.VEventType_GTID) {
			vevents = append(vevents, &binlogdatapb.VEvent{
				Type: binlogdatapb.VEventType_GTID,
				Gtid: replication.EncodePosition(vs.pos),
			})
		}
		// Always emit the terminal COMMIT marker internally so parseEvents can
		// flush any buffered requested events even when COMMIT itself is filtered
		// from the stream output.
		vevents = append(vevents, &binlogdatapb.VEvent{
			Type: binlogdatapb.VEventType_COMMIT,
		})
	case ev.IsQuery():
		q, err := ev.Query(vs.format)
		if err != nil {
			return nil, vterrors.Wrapf(err, "failed to get query from binlog event: %#v", ev)
		}
		// Insert/Delete/Update are supported only to be used in the context of external mysql streams where source databases
		// could be using SBR. Vitess itself will never run into cases where it needs to consume non rbr statements.
		switch cat := sqlparser.Preview(q.SQL); cat {
		case sqlparser.StmtInsert:
			if !shouldSend(binlogdatapb.VEventType_INSERT) {
				return nil, nil
			}
			mustSend := mustSendStmt(q, vs.cp.DBName())
			if mustSend {
				vevents = append(vevents, &binlogdatapb.VEvent{
					Type: binlogdatapb.VEventType_INSERT,
					Dml:  q.SQL,
				})
			}
		case sqlparser.StmtUpdate:
			if !shouldSend(binlogdatapb.VEventType_UPDATE) {
				return nil, nil
			}
			mustSend := mustSendStmt(q, vs.cp.DBName())
			if mustSend {
				vevents = append(vevents, &binlogdatapb.VEvent{
					Type: binlogdatapb.VEventType_UPDATE,
					Dml:  q.SQL,
				})
			}
		case sqlparser.StmtDelete:
			if !shouldSend(binlogdatapb.VEventType_DELETE) {
				return nil, nil
			}
			mustSend := mustSendStmt(q, vs.cp.DBName())
			if mustSend {
				vevents = append(vevents, &binlogdatapb.VEvent{
					Type: binlogdatapb.VEventType_DELETE,
					Dml:  q.SQL,
				})
			}
		case sqlparser.StmtReplace:
			if !shouldSend(binlogdatapb.VEventType_REPLACE) {
				return nil, nil
			}
			mustSend := mustSendStmt(q, vs.cp.DBName())
			if mustSend {
				vevents = append(vevents, &binlogdatapb.VEvent{
					Type: binlogdatapb.VEventType_REPLACE,
					Dml:  q.SQL,
				})
			}
		case sqlparser.StmtBegin:
			if !shouldSend(binlogdatapb.VEventType_BEGIN) {
				return nil, nil
			}
			vevents = append(vevents, &binlogdatapb.VEvent{
				Type: binlogdatapb.VEventType_BEGIN,
			})
		case sqlparser.StmtCommit:
			// Same rationale as the XID path above: COMMIT may be filtered from the
			// caller's output, but parseEvents still needs the terminal marker in
			// order to flush buffered requested events promptly.
			vevents = append(vevents, &binlogdatapb.VEvent{
				Type: binlogdatapb.VEventType_COMMIT,
			})
		case sqlparser.StmtDDL:
			if shouldSend(binlogdatapb.VEventType_GTID) {
				vevents = append(vevents, &binlogdatapb.VEvent{
					Type: binlogdatapb.VEventType_GTID,
					Gtid: replication.EncodePosition(vs.pos),
				})
			}
			if mustSendDDL(q, vs.cp.DBName(), vs.filterMatcher(), vs.vse.env.Environment().Parser()) {
				vevents = append(vevents, &binlogdatapb.VEvent{
					Type:      binlogdatapb.VEventType_DDL,
					Statement: q.SQL,
				})
			} else {
				// If the DDL need not be sent, still emit a terminal OTHER marker so
				// parseEvents can flush any buffered requested events instead of
				// waiting for a later heartbeat to do it.
				vevents = append(vevents, &binlogdatapb.VEvent{
					Type: binlogdatapb.VEventType_OTHER,
				})
			}
			if schema.MustReloadSchemaOnDDL(q.SQL, vs.cp.DBName(), vs.vse.env.Environment().Parser()) {
				// Don't make held commits wait for the reload.
				if vs.flushHeld != nil {
					if err := vs.flushHeld(); err != nil {
						if err == io.EOF {
							return nil, errStreamStopped
						}
						return nil, err
					}
				}
				if vs.schemaReloadForTest != nil {
					vs.schemaReloadForTest()
				}
				if err := vs.se.ReloadAtDDL(vs.ctx, vs.pos, vs.gtid); err != nil {
					return nil, vterrors.Wrap(err, "failed to reload schema after DDL encountered in stream")
				}
				if err := vs.rebuildPlans(); err != nil {
					return nil, vterrors.Wrap(err, "failed to rebuild replication plans after DDL encountered in stream")
				}
			}
		case sqlparser.StmtSavepoint:
			// We currently completely skip `SAVEPOINT ...` statements.
			//
			// MySQL inserts `SAVEPOINT ...` statements into the binlog in row based, statement based
			// and in mixed replication modes, but only ever writes `ROLLBACK TO ...` statements to the
			// binlog in mixed or statement based replication modes. Without `ROLLBACK TO ...` statements,
			// savepoints are side-effect free.
			//
			// Vitess only supports row based replication, so skipping the creation of savepoints
			// reduces the amount of data send over to vplayer.
		case sqlparser.StmtOther, sqlparser.StmtAnalyze, sqlparser.StmtPriv, sqlparser.StmtSet, sqlparser.StmtComment, sqlparser.StmtFlush:
			// These are either:
			// 1) DBA statements like REPAIR that can be ignored.
			// 2) Privilege-altering statements like GRANT/REVOKE
			//    that we want to keep out of the stream for now.
			if shouldSend(binlogdatapb.VEventType_GTID) {
				vevents = append(vevents, &binlogdatapb.VEvent{
					Type: binlogdatapb.VEventType_GTID,
					Gtid: replication.EncodePosition(vs.pos),
				})
			}
			// OTHER is the terminal marker for these statements. It must still be
			// present internally so parseEvents flushes buffered requested events
			// even when OTHER is filtered from the caller's output.
			vevents = append(vevents, &binlogdatapb.VEvent{
				Type: binlogdatapb.VEventType_OTHER,
			})
		default:
			return nil, fmt.Errorf("unexpected statement type %s in row-based replication: %q", cat, q.SQL)
		}
	case ev.IsRowsQuery():
		if !shouldSend(binlogdatapb.VEventType_ROWS_QUERY) {
			return nil, nil
		}
		query, err := ev.RowsQuery(vs.format)
		if err != nil {
			return nil, vterrors.Wrapf(err, "failed to parse ROWS_QUERY_LOG_EVENT")
		}
		vevents = append(vevents, &binlogdatapb.VEvent{
			Type:      binlogdatapb.VEventType_ROWS_QUERY,
			Statement: query,
		})
	case ev.IsTableMap():
		if !shouldSend(binlogdatapb.VEventType_ROW) && !shouldSend(binlogdatapb.VEventType_FIELD) {
			return nil, nil
		}
		// This is very frequent. It precedes every row event.
		// If it's the first time for a table, we generate a FIELD
		// event, and also cache the plan. Subsequent TableMap events
		// for that table id don't generate VEvents.
		// A schema change will result in a change in table id, which
		// will generate a new plan and FIELD event.
		id := ev.TableID(vs.format)

		tm, err := ev.TableMap(vs.format)
		if err != nil {
			return nil, vterrors.Wrapf(err, "failed to parse table map from binlog event: %#v", ev)
		}
		if plan, ok := vs.plans[id]; ok {
			// When the underlying mysql server restarts the table map can change.
			// Usually the vstreamer will also error out when this happens, and vstreamer re-initializes its table map.
			// But if the vstreamer is not aware of the restart, we could get an id that matches one in the cache, but
			// is for a different table. We then invalidate and recompute the plan for this id.
			isInternal := tm.Database == sidecar.GetName()
			if plan == nil ||
				(plan.Table.Name == tm.Name && isInternal == plan.IsInternal) {
				return nil, nil
			}
			vs.plans[id] = nil
			log.Info("table map changed",
				slog.Uint64("id", id),
				slog.String("from", plan.Table.Name),
				slog.String("to", tm.Name))
		}

		// The database connector `vs.cp` points to the keyspace's database.
		// If this is also setup as the sidecar database name, as is the case in the distributed transaction unit tests,
		// for example, we stream all tables as usual.
		// If not, we only stream the schema_version and journal tables and those specified in the internal_tables list.
		if tm.Database == sidecar.GetName() && vs.cp.DBName() != sidecar.GetName() {
			return vs.buildSidecarTablePlan(id, tm)
		}

		if tm.Database != "" && tm.Database != vs.cp.DBName() {
			vs.plans[id] = nil
			return nil, nil
		}
		if vtschema.IsInternalOperationTableName(tm.Name) { // ignore tables created by onlineddl/GC
			vs.plans[id] = nil
			return nil, nil
		}
		// Unlike the two cases above, an unmatched table gets no cached nil
		// plan: a cached nil plan is reused for any later table with the same
		// id, without checking its name. Table ids are reused after a mysqld
		// restart, so a matching table could then get that id, and its rows
		// would be skipped.
		if !vs.filterMatcher().matches(tm.Name) {
			return nil, nil
		}

		vevent, err := vs.buildTablePlan(id, tm)
		if err != nil {
			vs.vse.errorCounts.Add("TablePlan", 1)
			return nil, vterrors.Wrapf(err, "failed to build table replication plan for table %s", tm.Name)
		}
		if vevent != nil {
			vevents = append(vevents, vevent)
		}
	case ev.IsWriteRows() || ev.IsDeleteRows() || ev.IsUpdateRows() || ev.IsPartialUpdateRows():
		if !shouldSend(binlogdatapb.VEventType_ROW) {
			return nil, nil
		}
		// The existence of before and after images can be used to
		// identify statement types. It's also possible that the
		// before and after images end up going to different shards.
		// If so, an update will be treated as delete on one shard
		// and insert on the other.
		id := ev.TableID(vs.format)
		plan := vs.plans[id]
		if plan == nil {
			return nil, nil
		}
		rows, err := ev.Rows(vs.format, plan.TableMap)
		if err != nil {
			return nil, err
		}

		switch id {
		case vs.journalTableID:
			vevents, err = vs.processJournalEvent(vevents, plan, rows)
		case vs.versionTableID:
			vs.se.RegisterVersionEvent()
			vevent := &binlogdatapb.VEvent{
				Type: binlogdatapb.VEventType_VERSION,
			}
			vevents = append(vevents, vevent)

		default:
			vevents, err = vs.processRowEvent(vevents, plan, rows)
		}
		if err != nil {
			return nil, err
		}
	case ev.IsTransactionPayload():
		// We always need to process these, no matter what event types we may be limiting the stream to. That is because
		// the transaction payload event contains various types of internal events and we may be streaming any subset of
		// those internal event types.
		if !vs.pos.MatchesFlavor(replication.Mysql56FlavorID) {
			return nil, fmt.Errorf("compressed transaction payload events are not supported with database flavor %s",
				vs.vse.env.Config().DB.Flavor)
		}
		tp, err := ev.TransactionPayload(vs.format)
		if err != nil {
			return nil, err
		}
		defer tp.Close()
		// Events inside the payload don't have their own checksum.
		ogca := vs.format.ChecksumAlgorithm
		defer func() { vs.format.ChecksumAlgorithm = ogca }()
		vs.format.ChecksumAlgorithm = mysql.BinlogChecksumAlgOff
		for {
			tpevent, err := tp.GetNextEvent()
			if err != nil {
				if err == io.EOF {
					break
				}
				return nil, err
			}
			if vs.payloadEventRead != nil {
				if err := vs.payloadEventRead(len(tpevent.Bytes())); err != nil {
					if err == io.EOF {
						return nil, errStreamStopped
					}
					return nil, err
				}
			}
			tpvevents, err := vs.parseEvent(tpevent, nil) // Parse the internal event
			if err != nil {
				return nil, vterrors.Wrap(err, "failed to parse transaction payload's internal event")
			}
			if tp.StreamingContents {
				// Transmit each internal event individually to avoid buffering
				// the large transaction's entire payload of events in memory, as
				// the uncompressed size can be 10s or even 100s of GiBs in size.
				if bufferAndTransmit == nil {
					return nil, vterrors.New(vtrpcpb.Code_INTERNAL, "[bug] cannot stream compressed transaction payload's internal events as no bufferAndTransmit function was provided")
				}
				for _, tpvevent := range tpvevents {
					tpvevent.Timestamp = int64(ev.Timestamp())
					tpvevent.CurrentTime = timeNowUnixNano
					if err := bufferAndTransmit(tpvevent); err != nil {
						if err == io.EOF {
							return nil, errStreamStopped
						}
						vs.vse.errorCounts.Add("TransactionPayloadBufferAndTransmit", 1)
						return nil, vterrors.Errorf(vtrpcpb.Code_INTERNAL, "error sending compressed transaction payload's internal event: %v", err)
					}
				}
			} else { // Process the payload's internal events all at once
				vevents = append(vevents, tpvevents...)
			}
		}
		vs.vse.vstreamerCompressedTransactionsDecoded.Add(1)
	}
	for _, vevent := range vevents {
		vevent.Timestamp = int64(ev.Timestamp())
		vevent.CurrentTime = timeNowUnixNano
		vevent.SequenceNumber = vs.sequenceNumber
		vevent.CommitParent = vs.commitParent
		vevent.EventGtid = vs.eventGTID
	}
	return vevents, nil
}

func (vs *vstreamer) buildSidecarTablePlan(id uint64, tm *mysql.TableMap) ([]*binlogdatapb.VEvent, error) {
	tableName := tm.Name
	switch tableName {
	case "resharding_journal":
		// A journal is a special case that generates a JOURNAL event.
	case "schema_version":
		// Generates a Version event when it detects that a schema is stored in the schema_version table.

		// SkipMetaCheck is set during PITR restore: some table metadata is not fetched in that case.
		if vs.se.SkipMetaCheck {
			return nil, nil
		}
	default:
		if vs.options == nil {
			return nil, nil
		}
		found := slices.Contains(vs.options.InternalTables, tableName)
		if !found {
			return nil, nil
		}
	}

	conn, err := vs.cp.Connect(vs.ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	qr, err := conn.ExecuteFetch(sqlparser.BuildParsedQuery("select * from %s.%s where 1 != 1",
		sidecar.GetIdentifier(), tableName).Query, 1, true)
	if err != nil {
		return nil, err
	}
	fields := qr.Fields
	if len(fields) < len(tm.Types) {
		return nil, fmt.Errorf("cannot determine table columns for %s: event has %v, schema has %v", tm.Name, tm.Types, fields)
	}
	table := &Table{
		Name:   tableName,
		Fields: fields[:len(tm.Types)],
	}

	// Build a normal table plan, which means, return all rows
	// and columns as is. Special handling may be done when we actually
	// receive the row event, example: we'll build a JOURNAL or VERSION event instead.
	plan, err := buildREPlan(vs.se.Environment(), table, nil, "")
	if err != nil {
		return nil, err
	}
	plan.IsInternal = true
	vs.plans[id] = &streamerPlan{
		Plan:     plan,
		TableMap: tm,
	}

	var vevents []*binlogdatapb.VEvent
	switch tm.Name {
	case "resharding_journal":
		vs.journalTableID = id
	case "schema_version":
		vs.versionTableID = id
	default:
		vevents = append(vevents, &binlogdatapb.VEvent{
			Type: binlogdatapb.VEventType_FIELD,
			FieldEvent: &binlogdatapb.FieldEvent{
				TableName:       tableName,
				Fields:          plan.fields(),
				Keyspace:        vs.vse.keyspace,
				Shard:           vs.vse.shard,
				IsInternalTable: plan.IsInternal,
			},
		})
	}
	return vevents, nil
}

func (vs *vstreamer) buildTablePlan(id uint64, tm *mysql.TableMap) (*binlogdatapb.VEvent, error) {
	cols, err := vs.buildTableColumns(tm)
	if err != nil {
		return nil, err
	}
	table := &Table{
		Name:   tm.Name,
		Fields: cols,
	}
	plan, err := buildPlan(vs.se.Environment(), table, vs.vschema, vs.filter)
	if err != nil {
		return nil, err
	}
	if plan == nil {
		vs.plans[id] = nil
		return nil, nil
	}
	if err := addEnumAndSetMappingstoPlan(vs.se.Environment(), plan, cols, tm.Metadata); err != nil {
		return nil, vterrors.Wrapf(err, "failed to build ENUM and SET column integer to string mappings")
	}
	vs.plans[id] = &streamerPlan{
		Plan:     plan,
		TableMap: tm,
	}
	return &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_FIELD,
		FieldEvent: &binlogdatapb.FieldEvent{
			TableName: plan.Table.Name,
			Fields:    plan.fields(),
			Keyspace:  vs.vse.keyspace,
			Shard:     vs.vse.shard,
			// This mapping will be done, if needed, in the vstreamer when we process
			// and build ROW events.
			EnumSetStringValues: len(plan.EnumSetValuesMap) > 0,
		},
	}, nil
}

func (vs *vstreamer) buildTableColumns(tm *mysql.TableMap) ([]*querypb.Field, error) {
	var fields []*querypb.Field
	var txtFieldIdx int
	for i, typ := range tm.Types {
		t, err := sqltypes.MySQLToType(typ, 0)
		if err != nil {
			return nil, fmt.Errorf("unsupported type: %d, position: %d", typ, i)
		}
		// Use the collation inherited or the one specified explicitly for the
		// column if one was provided in the event's optional metadata (MySQL only
		// provides this for text based columns).
		var coll collations.ID
		switch {
		case sqltypes.IsText(t) && len(tm.ColumnCollationIDs) > txtFieldIdx:
			coll = tm.ColumnCollationIDs[txtFieldIdx]
			txtFieldIdx++
		case t == sqltypes.TypeJSON:
			// JSON is a blob at this (storage) layer -- vs the connection/query serving
			// layer which CollationForType seems primarily concerned about and JSON at
			// the response layer should be using utf-8 as that's the standard -- so we
			// should NOT use utf8mb4 as the collation in MySQL for a JSON column is
			// NULL, meaning there is not one (same as for int) and we should use binary.
			coll = collations.CollationBinaryID
		default: // Use the server defined default for the column's type
			coll = collations.CollationForType(t, vs.se.Environment().CollationEnv().DefaultConnectionCharset())
		}
		fields = append(fields, &querypb.Field{
			Name:    fmt.Sprintf("@%d", i+1),
			Type:    t,
			Charset: uint32(coll),
			Flags:   mysql.FlagsForColumn(t, coll),
		})
	}
	st, err := vs.se.GetTableForPos(vs.ctx, sqlparser.NewIdentifierCS(tm.Name), replication.EncodePosition(vs.pos))
	if err != nil {
		if vs.filter.FieldEventMode == binlogdatapb.Filter_ERR_ON_MISMATCH {
			log.Info("No schema found for table", slog.String("table", tm.Name))
			return nil, fmt.Errorf("unknown table %v in schema", tm.Name)
		}
		return fields, nil
	}

	if len(st.Fields) < len(tm.Types) {
		if vs.filter.FieldEventMode == binlogdatapb.Filter_ERR_ON_MISMATCH {
			log.Info("Cannot determine columns for table", slog.String("table", tm.Name))
			return nil, fmt.Errorf("cannot determine table columns for %s: event has %v, schema has %v", tm.Name, tm.Types, st.Fields)
		}
		return fields, nil
	}

	// Check if the schema returned by schema.Engine is compatible with the row.
	// If not then we rely on the TableMap event alone. This will prevent us from
	// being able to handle filters with colum names (in planbuilder.findColumn()).
	for i := range tm.Types {
		if !sqltypes.AreTypesCompatible(fields[i].Type, st.Fields[i].Type) {
			return fields, nil
		}
	}

	// Columns should be truncated to match those in tm.
	// This uses the historian which queries the columns in the table and uses the
	// generated fields metadata. This means that the fields for text types are
	// initially using collations for the column types based on the *connection
	// collation* and not the actual *column collation*.
	// But because we now get the correct collation for the actual column from
	// mysqld in getExtColInfos we know this is the correct one for the vstream
	// target and we use that rather than any that were in the binlog events,
	// which were for the source and which can be using a different collation
	// than the target.
	fieldsCopy, err := getFields(vs.ctx, vs.cp, vs.se, tm.Name, tm.Database, st.Fields[:len(tm.Types)])
	if err != nil {
		return nil, err
	}
	return fieldsCopy, nil
}

func getExtColInfos(ctx context.Context, cp dbconfigs.Connector, se *schema.Engine, table, database string) (map[string]*extColInfo, error) {
	extColInfos := make(map[string]*extColInfo)
	conn, err := cp.Connect(ctx)
	if err != nil {
		return nil, vterrors.Wrapf(err, "failed to connect to database %s", database)
	}
	defer conn.Close()
	queryTemplate := "select column_name, column_type, collation_name from information_schema.columns where table_schema=%s and table_name=%s;"
	query := fmt.Sprintf(queryTemplate, encodeString(database), encodeString(table))
	qr, err := conn.ExecuteFetch(query, 10000, false)
	if err != nil {
		return nil, err
	}
	for _, row := range qr.Rows {
		extColInfo := &extColInfo{
			columnType: row[1].ToString(),
		}
		collationName := row[2].ToString()
		var coll collations.ID
		if row[2].IsNull() || collationName == "" {
			coll = collations.CollationBinaryID
		} else {
			coll = se.Environment().CollationEnv().LookupByName(collationName)
		}
		extColInfo.collationID = coll
		extColInfos[row[0].ToString()] = extColInfo
	}
	return extColInfos, nil
}

func getFields(ctx context.Context, cp dbconfigs.Connector, se *schema.Engine, table, database string, fields []*querypb.Field) ([]*querypb.Field, error) {
	// Make a deep copy of the schema.Engine fields as they are pointers and
	// will be modified by adding ColumnType below
	fieldsCopy := make([]*querypb.Field, len(fields))
	for i, field := range fields {
		fieldsCopy[i] = field.CloneVT()
	}
	extColInfos, err := getExtColInfos(ctx, cp, se, table, database)
	if err != nil {
		return nil, err
	}
	for _, field := range fieldsCopy {
		if colInfo, ok := extColInfos[field.Name]; ok {
			// A ColumnType that is already set comes from a tracked schema
			// version and reflects the column's historical ENUM/SET definition;
			// the live one may have diverged, so we must not overwrite it.
			if field.ColumnType == "" {
				field.ColumnType = colInfo.columnType
			}
			// The charset, however, is always taken from the live column: the
			// historical collation is not persisted (the snapshot's field
			// metadata carries the connection collation, not the column's), so
			// the live collation is the best available approximation. It does
			// not affect ENUM/SET value decoding, which only uses ColumnType.
			field.Charset = uint32(colInfo.collationID)
		}
	}
	return fieldsCopy, nil
}

// Additional column attributes to get from information_schema.columns.
type extColInfo struct {
	columnType  string
	collationID collations.ID
}

func encodeString(in string) string {
	return sqltypes.EncodeStringSQL(in)
}

func (vs *vstreamer) processJournalEvent(vevents []*binlogdatapb.VEvent, plan *streamerPlan, rows mysql.Rows) ([]*binlogdatapb.VEvent, error) {
	// Get DbName
	params, err := vs.cp.MysqlParams()
	if err != nil {
		return nil, err
	}
nextrow:
	for _, row := range rows.Rows {
		afterValues, _, _, err := vs.getValues(plan, row.Data, rows.DataColumns, row.NullColumns, row.JSONPartialValues)
		if err != nil {
			return nil, vterrors.Wrap(err, "failed to extract journal from binlog event and apply filters")
		}
		if len(afterValues) == 0 {
			continue
		}
		// Exclude events that don't match the db_name.
		for i, fld := range plan.fields() {
			if fld.Name == "db_name" && afterValues[i].ToString() != params.DbName {
				continue nextrow
			}
		}
		for i, fld := range plan.fields() {
			if fld.Name != "val" {
				continue
			}
			journal := &binlogdatapb.Journal{}
			avBytes, err := afterValues[i].ToBytes()
			if err != nil {
				return nil, err
			}
			if err := prototext.Unmarshal(avBytes, journal); err != nil {
				return nil, vterrors.Wrap(err, "failed to unmarshal journal event")
			}
			vevents = append(vevents, &binlogdatapb.VEvent{
				Type:    binlogdatapb.VEventType_JOURNAL,
				Journal: journal,
			})
		}
	}
	return vevents, nil
}

// processRowEvent converts binlog rows into row vevents using the following steps:
//   - converts the raw before and after binlog images into Values
//   - finds which before or after images passes the filter criterion
//   - if the target is sharded, pass only images that pass
//   - if the target is not sharded, pass both images if either after or before passes
func (vs *vstreamer) processRowEvent(vevents []*binlogdatapb.VEvent, plan *streamerPlan, rows mysql.Rows) ([]*binlogdatapb.VEvent, error) {
	rowChanges := make([]*binlogdatapb.RowChange, 0, len(rows.Rows))
	for _, row := range rows.Rows {
		// The BEFORE image does not have partial JSON values so we pass an empty bitmap.
		// It can however be a partial row image when binlog_row_image=NOBLOB is used, as
		// MySQL then omits BLOB/TEXT columns that are not part of the primary key.
		beforeRawValues, beforeCharsets, beforePartial, err := vs.getValues(plan, row.Identify, rows.IdentifyColumns, row.NullIdentifyColumns, mysql.Bitmap{})
		if err != nil {
			return nil, err
		}
		beforeOK, beforeHasVindex, err := plan.shouldFilter(beforeRawValues, beforeCharsets)
		if err != nil {
			return nil, err
		}

		// The AFTER image is where we may have partial JSON values, as reflected in the
		// row's JSONPartialValues bitmap.
		afterRawValues, afterCharsets, partial, err := vs.getValues(plan, row.Data, rows.DataColumns, row.NullColumns, row.JSONPartialValues)
		if err != nil {
			return nil, err
		}
		afterOK, afterHasVindex, err := plan.shouldFilter(afterRawValues, afterCharsets)
		if err != nil {
			return nil, err
		}

		hasVindex := beforeHasVindex || afterHasVindex
		if !afterOK && !beforeOK {
			// both before and after images are filtered out
			continue
		}
		if hasVindex && !beforeOK && afterOK && len(beforeRawValues) > 0 {
			// An UPDATE whose row moves into the target key range is sent with
			// only its after image, which the consumer has to apply as an
			// INSERT. If that image does not carry every emitted value, because
			// binlog_row_image=NOBLOB omitted an unchanged BLOB/TEXT column or
			// binlog_row_value_options=PARTIAL_JSON sent a JSON diff that needs
			// the previous value, the row cannot be reproduced: unlike a real
			// INSERT, where an omitted column simply took its default, there is
			// no existing target row to take the missing values from. Fail
			// closed here, where we still know this was an UPDATE, rather than
			// let the target insert defaults or NULLs.
			if col := plan.unreconstructibleAfterColumn(&rows.DataColumns, &row.JSONPartialValues); col != "" {
				return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
					"table %s: a row moving into the target key range has a partial after image from which column %s cannot be reconstructed (binlog_row_image=NOBLOB omitted it, or binlog_row_value_options=PARTIAL_JSON sent a partial value) and the row cannot be inserted on the target; you will need to use binlog_row_image=FULL without PARTIAL_JSON",
					plan.Table.Name, col)
			}
		}

		// at least one image passes the filter and is not a sharded filter
		if !hasVindex {
			// we want both images to be part of the row event if either passes and we are not in a sharded situation
			afterOK = true
			beforeOK = true
		}

		rowChange := &binlogdatapb.RowChange{}
		if beforeOK {
			if len(beforeRawValues) > 0 {
				beforeValues, err := plan.mapValues(beforeRawValues)
				if err != nil {
					return nil, err
				}
				rowChange.Before = sqltypes.RowToProto3(beforeValues)
				if (vs.config.ExperimentalFlags /**/ & /**/ vttablet.VReplicationExperimentalFlagAllowNoBlobBinlogRowImage != 0) && beforePartial {
					// The bitmap describes the columns as emitted, so project it
					// through the plan the same way the values were.
					rowChange.BeforeDataColumns = plan.mapBitmap(&rows.IdentifyColumns)
				}
			}
		}
		if afterOK {
			if len(afterRawValues) > 0 {
				afterValues, err := plan.mapValues(afterRawValues)
				if err != nil {
					return nil, err
				}
				rowChange.After = sqltypes.RowToProto3(afterValues)
				if ((vs.config.ExperimentalFlags /**/ & /**/ vttablet.VReplicationExperimentalFlagAllowNoBlobBinlogRowImage != 0) && partial) ||
					(row.JSONPartialValues.Count() > 0) {
					// DataColumns is intentionally left in the source table's column
					// order: existing vplayers (and possibly other consumers) depend
					// on that layout, and changing it would break replication between
					// mixed-version tablets.
					rowChange.DataColumns = &binlogdatapb.RowChange_Bitmap{
						Count: int64(rows.DataColumns.Count()),
						Cols:  rows.DataColumns.Bits(),
					}
					// AfterDataColumns describes the columns as emitted, so project
					// it through the plan the same way the values were. Consumers
					// that know about it prefer it over DataColumns.
					rowChange.AfterDataColumns = plan.mapBitmap(&rows.DataColumns)
				}
				if row.JSONPartialValues.Count() > 0 {
					rowChange.JsonPartialValues = &binlogdatapb.RowChange_Bitmap{
						Count: int64(row.JSONPartialValues.Count()),
						Cols:  row.JSONPartialValues.Bits(),
					}
				}
			}
		}
		rowChanges = append(rowChanges, rowChange)
	}
	if len(rowChanges) != 0 {
		vevents = append(vevents, &binlogdatapb.VEvent{
			Type: binlogdatapb.VEventType_ROW,
			RowEvent: &binlogdatapb.RowEvent{
				TableName:       plan.Table.Name,
				RowChanges:      rowChanges,
				Keyspace:        vs.vse.keyspace,
				Shard:           vs.vse.shard,
				Flags:           uint32(rows.Flags),
				IsInternalTable: plan.IsInternal,
			},
		})
	}
	return vevents, nil
}

func (vs *vstreamer) rebuildPlans() error {
	for id, plan := range vs.plans {
		if plan == nil {
			// If a table has no plan, a vschema change will not
			// cause that to change.
			continue
		}
		newPlan, err := buildPlan(vs.se.Environment(), plan.Table, vs.vschema, vs.filter)
		if err != nil {
			return err
		}
		if newPlan == nil {
			continue
		}
		vs.plans[id] = &streamerPlan{
			Plan:     newPlan,
			TableMap: plan.TableMap,
		}
	}
	return nil
}

func (vs *vstreamer) getValues(plan *streamerPlan, data []byte,
	dataColumns, nullColumns mysql.Bitmap, jsonPartialValues mysql.Bitmap,
) ([]sqltypes.Value, []collations.ID, bool, error) {
	if len(data) == 0 {
		return nil, nil, false, nil
	}
	values := make([]sqltypes.Value, dataColumns.Count())
	charsets := make([]collations.ID, len(values))
	valueIndex := 0
	jsonIndex := 0
	pos := 0
	partial := false
	for colNum := 0; colNum < dataColumns.Count(); colNum++ {
		if !dataColumns.Bit(colNum) {
			if vs.config.ExperimentalFlags /**/ & /**/ vttablet.VReplicationExperimentalFlagAllowNoBlobBinlogRowImage == 0 {
				return nil, nil, false, errors.New("partial row image encountered: ensure binlog_row_image is set to 'full'")
			} else {
				partial = true
			}
			continue
		}
		if nullColumns.Bit(valueIndex) {
			valueIndex++
			if plan.Table.Fields[colNum].Type == querypb.Type_JSON {
				jsonIndex++
			}
			continue
		}
		partialJSON := false
		if jsonPartialValues.Count() > 0 && plan.Table.Fields[colNum].Type == querypb.Type_JSON {
			partialJSON = jsonPartialValues.Bit(jsonIndex)
			jsonIndex++
		}
		value, l, err := mysqlbinlog.CellValue(data, pos, plan.TableMap.Types[colNum], plan.TableMap.Metadata[colNum], plan.Table.Fields[colNum], partialJSON)
		if err != nil {
			log.Error("failed to extract column value from binlog event",
				slog.String("table", plan.Table.Name),
				slog.String("column", plan.Table.Fields[colNum].Name),
				slog.Int("col_num", colNum),
				// Formatted as strings so types render by name; slog.Any would log
				// querypb.Type as a number and drop the type from each value.
				slog.String("fields", fmt.Sprint(plan.Table.Fields)),
				slog.String("values", fmt.Sprint(values)),
				slog.Any("error", err))
			return nil, nil, false, vterrors.Wrapf(err, "failed to extract row's value for column %s from binlog event",
				plan.Table.Fields[colNum].Name)
		}
		pos += l

		if !value.IsNull() { // ENUMs and SETs require no special handling if they are NULL
			// If the column is a CHAR based type with a binary collation (e.g. utf8mb4_bin) then the
			// actual column type is included in the second byte of the event metadata while the
			// event's type for the field is BINARY. This is true for ENUM and SET types.
			var mysqlType uint16
			if sqltypes.IsQuoted(plan.Table.Fields[colNum].Type) {
				mysqlType = plan.TableMap.Metadata[colNum] >> 8
			}
			// Convert the integer values in the binlog event for any SET and ENUM fields into their
			// string representations.
			if plan.Table.Fields[colNum].Type == querypb.Type_ENUM || mysqlType == mysqlbinlog.TypeEnum {
				value, err = buildEnumStringValue(vs.se.Environment(), plan, colNum, value)
				if err != nil {
					return nil, nil, false, vterrors.Wrapf(err, "failed to perform ENUM column integer to string value mapping")
				}
			}
			if plan.Table.Fields[colNum].Type == querypb.Type_SET || mysqlType == mysqlbinlog.TypeSet {
				value, err = buildSetStringValue(vs.se.Environment(), plan, colNum, value)
				if err != nil {
					return nil, nil, false, vterrors.Wrapf(err, "failed to perform SET column integer to string value mapping")
				}
			}
		}

		charsets[colNum] = collations.ID(plan.Table.Fields[colNum].Charset)
		values[colNum] = value
		valueIndex++
	}
	return values, charsets, partial, nil
}

// addEnumAndSetMappingstoPlan sets up any necessary ENUM and SET integer to string mappings.
func addEnumAndSetMappingstoPlan(env *vtenv.Environment, plan *Plan, cols []*querypb.Field, metadata []uint16) error {
	plan.EnumSetValuesMap = make(map[int]map[int]string)
	for i, col := range cols {
		// If the column is a CHAR based type with a binary collation (e.g. utf8mb4_bin) then
		// the actual column type is included in the second byte of the event metadata while
		// the event's type for the field is BINARY. This is true for ENUM and SET types.
		var mysqlType uint16
		if sqltypes.IsQuoted(col.Type) {
			mysqlType = metadata[i] >> 8
		}
		if col.Type == querypb.Type_ENUM || mysqlType == mysqlbinlog.TypeEnum ||
			col.Type == querypb.Type_SET || mysqlType == mysqlbinlog.TypeSet {
			// Strip the enum() / set() parts out.
			begin := strings.Index(col.ColumnType, "(")
			end := strings.LastIndex(col.ColumnType, ")")
			if begin == -1 || end == -1 {
				return fmt.Errorf("enum or set column %s does not have valid string values: %q; "+
					"the column's type definition is unavailable -- this usually means the column "+
					"was dropped, and decoding historical rows for a dropped ENUM/SET column "+
					"requires --track-schema-versions with a schema version retained from while "+
					"the column still existed", col.Name, col.ColumnType)
			}
			var err error
			plan.EnumSetValuesMap[i], err = vtschema.ParseEnumOrSetTokensMap(env, col.ColumnType[begin+1:end])
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// buildEnumStringValue takes the integer value of an ENUM column and returns the string value.
func buildEnumStringValue(env *vtenv.Environment, plan *streamerPlan, colNum int, value sqltypes.Value) (sqltypes.Value, error) {
	if value.IsNull() { // No work is needed
		return value, nil
	}
	// Add the mappings just-in-time in case we haven't properly received and processed a
	// table map event to initialize it.
	if plan.EnumSetValuesMap == nil {
		if err := addEnumAndSetMappingstoPlan(env, plan.Plan, plan.Table.Fields, plan.TableMap.Metadata); err != nil {
			return sqltypes.Value{}, vterrors.Wrap(err, "failed to build ENUM column integer to string mappings")
		}
	}
	// ENUM columns are stored as an unsigned 16-bit integer as they can contain a maximum
	// of 65,535 elements (https://dev.mysql.com/doc/refman/en/enum.html) with the 0 element
	// reserved for any integer value that has no string mapping.
	iv, err := value.ToUint16()
	if err != nil {
		return sqltypes.Value{}, vterrors.Wrapf(err, "no valid integer value found for column %s in table %s, bytes: %b",
			plan.Table.Fields[colNum].Name, plan.Table.Name, iv)
	}
	var strVal string
	// Match the MySQL behavior of returning an empty string for invalid ENUM values.
	// This is what the 0 position in an ENUM is reserved for.
	if iv != 0 {
		var ok bool
		strVal, ok = plan.EnumSetValuesMap[colNum][int(iv)]
		if !ok {
			// The integer value was NOT 0 yet we found no mapping. This should never happen.
			return sqltypes.Value{}, fmt.Errorf("no string value found for ENUM column %s in table %s -- with available values being: %v -- using the found integer value: %d",
				plan.Table.Fields[colNum].Name, plan.Table.Name, plan.EnumSetValuesMap[colNum], iv)
		}
	}
	return sqltypes.MakeTrusted(plan.Table.Fields[colNum].Type, []byte(strVal)), nil
}

// buildSetStringValue takes the integer value of a SET column and returns the string value.
func buildSetStringValue(env *vtenv.Environment, plan *streamerPlan, colNum int, value sqltypes.Value) (sqltypes.Value, error) {
	if value.IsNull() { // No work is needed
		return value, nil
	}
	// Add the mappings just-in-time in case we haven't properly received and processed a
	// table map event to initialize it.
	if plan.EnumSetValuesMap == nil {
		if err := addEnumAndSetMappingstoPlan(env, plan.Plan, plan.Table.Fields, plan.TableMap.Metadata); err != nil {
			return sqltypes.Value{}, vterrors.Wrap(err, "failed to build SET column integer to string mappings")
		}
	}
	// A SET column can have 64 unique values: https://dev.mysql.com/doc/refman/en/set.html
	// For this reason the binlog event contains the values encoded as an unsigned 64-bit
	// integer which is really a bitmap.
	val := bytes.Buffer{}
	iv, err := value.ToUint64()
	if err != nil {
		return value, vterrors.Wrapf(err, "no valid integer value found for column %s in table %s, bytes: %b",
			plan.Table.Fields[colNum].Name, plan.Table.Name, iv)
	}
	idx := 1
	// See what bits are set in the bitmap using bitmasks. A SET can have up to
	// 64 members, so we need to check all 64 bits, including bit 1<<63 for the
	// 64th member. The loop terminates when the shift overflows back to 0.
	for b := uint64(1); b != 0; b <<= 1 {
		if iv&b > 0 { // This bit is set and the SET's string value needs to be provided.
			strVal, ok := plan.EnumSetValuesMap[colNum][idx]
			// When you insert values not found in the SET (which requires disabling STRICT mode) then
			// they are effectively pruned and ignored (not actually saved). So this should never happen.
			if !ok {
				return sqltypes.Value{}, fmt.Errorf("no valid integer value found for SET column %s in table %s, bytes: %b",
					plan.Table.Fields[colNum].Name, plan.Table.Name, iv)
			}
			if val.Len() > 0 {
				val.WriteByte(',')
			}
			val.WriteString(strVal)
		}
		idx++
	}
	return sqltypes.MakeTrusted(plan.Table.Fields[colNum].Type, val.Bytes()), nil
}

func wrapError(err error, stopPos replication.Position, vse *Engine) error {
	if err != nil {
		vse.vstreamersEndedWithErrors.Add(1)
		vse.errorCounts.Add("StreamEnded", 1)
		log.Error("stream (at source tablet) error, position includes the GTID we failed to process",
			slog.String("position", replication.EncodePosition(stopPos)),
			slog.String("error_code", vterrors.Code(err).String()),
			slog.Any("error", err))
		// Wrap rather than reformat so that the error's code survives: the
		// vplayer only treats FAILED_PRECONDITION stream errors as terminal.
		return vterrors.Wrapf(err, "stream (at source tablet) error @ (including the GTID we failed to process) %v", stopPos)
	}
	log.Info("stream (at source tablet) ended", slog.String("position", replication.EncodePosition(stopPos)))
	return nil
}
