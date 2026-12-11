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
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/vt/dbconfigs"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/mysqlctl"
	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/srvtopo"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/vindexes"
	vttablet "vitess.io/vitess/go/vt/vttablet/common"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/schema"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/tabletenv"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/base"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/throttlerapp"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

// Engine is the engine for handling vreplication streaming requests.
type Engine struct {
	env  tabletenv.Env
	ts   srvtopo.Server
	se   *schema.Engine
	cell string

	// keyspace is initialized by InitDBConfig
	keyspace string
	shard    string

	// wg is incremented for every Stream, and decremented on end.
	// Close waits for all current streams to end by waiting on wg.
	wg sync.WaitGroup

	mu              sync.Mutex
	isOpen          int32 // 0 or 1 in place of atomic.Bool added in go 1.19
	streamIdx       int
	streamers       map[int]*uvstreamer
	rowStreamers    map[int]*rowStreamer
	tableStreamers  map[int]*tableStreamer
	resultStreamers map[int]*resultStreamer

	// watcherOnce is used for initializing vschema
	// and setting up the vschema watch. It's guaranteed that
	// no stream will start until vschema is initialized by
	// the first call through watcherOnce.
	watcherOnce sync.Once
	lvschema    *localVSchema

	// stats variables
	vschemaErrors  *stats.Counter
	vschemaUpdates *stats.Counter

	// vstreamer metrics
	vstreamerPhaseTimings                  *servenv.TimingsWrapper
	vstreamerCount                         *stats.Gauge
	vstreamerEventsStreamed                *stats.Counter
	vstreamerCompressedTransactionsDecoded *stats.Counter
	vstreamerPacketSize                    *stats.GaugeFunc
	vstreamerNumPackets                    *stats.Counter
	resultStreamerNumRows                  *stats.Counter
	resultStreamerNumPackets               *stats.Counter
	rowStreamerNumRows                     *stats.Counter
	rowStreamerNumPackets                  *stats.Counter
	rowStreamerWaits                       *servenv.TimingsWrapper
	errorCounts                            *stats.CountersWithSingleLabel
	throttledCounts                        *stats.Counter
	vstreamersCreated                      *stats.Counter
	vstreamersEndedWithErrors              *stats.Counter
	vstreamerFlushedBinlogs                *stats.Counter
	tableStreamerNumTables                 *stats.Counter

	throttlerClient *throttle.Client
}

const throttledLoggerInterval = 5 * time.Minute

// NewEngine creates a new Engine.
// Initialization sequence is: NewEngine->InitDBConfig->Open.
// Open and Close can be called multiple times and are idempotent.
func NewEngine(env tabletenv.Env, ts srvtopo.Server, se *schema.Engine, lagThrottler *throttle.Throttler, cell string) *Engine {
	vse := &Engine{
		env:             env,
		ts:              ts,
		se:              se,
		cell:            cell,
		throttlerClient: throttle.NewBackgroundClient(lagThrottler, throttlerapp.VStreamerName, base.UndefinedScope),

		streamers:       make(map[int]*uvstreamer),
		rowStreamers:    make(map[int]*rowStreamer),
		tableStreamers:  make(map[int]*tableStreamer),
		resultStreamers: make(map[int]*resultStreamer),

		lvschema: &localVSchema{vschema: &vindexes.VSchema{}},

		vschemaErrors:  env.Exporter().NewCounter("VSchemaErrors", "Count of VSchema errors"),
		vschemaUpdates: env.Exporter().NewCounter("VSchemaUpdates", "Count of VSchema updates. Does not include errors"),

		vstreamerPhaseTimings:                  env.Exporter().NewTimings("VStreamerPhaseTiming", "Time taken for different phases during vstream copy", "phase-timing"),
		vstreamerCount:                         env.Exporter().NewGauge("VStreamerCount", "Current number of vstreamers"),
		vstreamerEventsStreamed:                env.Exporter().NewCounter("VStreamerEventsStreamed", "Count of events streamed in VStream API"),
		vstreamerCompressedTransactionsDecoded: env.Exporter().NewCounter("VStreamerCompressedTransactionsDecoded", "Count of compressed transactions (MySQL's binlog_transaction_compression=ON) decoded in the VStream API"),
		vstreamerPacketSize:                    env.Exporter().NewGaugeFunc("VStreamPacketSize", "Max packet size for sending vstreamer events", getPacketSize),
		vstreamerNumPackets:                    env.Exporter().NewCounter("VStreamerNumPackets", "Number of packets in vstreamer"),
		resultStreamerNumPackets:               env.Exporter().NewCounter("ResultStreamerNumPackets", "Number of packets in result streamer"),
		resultStreamerNumRows:                  env.Exporter().NewCounter("ResultStreamerNumRows", "Number of rows sent in result streamer"),
		rowStreamerNumPackets:                  env.Exporter().NewCounter("RowStreamerNumPackets", "Number of packets in row streamer"),
		rowStreamerNumRows:                     env.Exporter().NewCounter("RowStreamerNumRows", "Number of rows sent in row streamer"),
		rowStreamerWaits:                       env.Exporter().NewTimings("RowStreamerWaits", "Total counts and time we've waited when streaming rows in the vstream copy phase", "copy-phase-waits"),
		vstreamersCreated:                      env.Exporter().NewCounter("VStreamersCreated", "Count of vstreamers created"),
		tableStreamerNumTables:                 env.Exporter().NewCounter("TableStreamerNumTables", "Number of tables streamed by the table streamer"),
		vstreamersEndedWithErrors:              env.Exporter().NewCounter("VStreamersEndedWithErrors", "Count of vstreamers that ended with errors"),
		errorCounts:                            env.Exporter().NewCountersWithSingleLabel("VStreamerErrors", "Tracks errors in vstreamer", "type", "Catchup", "Copy", "Send", "TablePlan"),
		throttledCounts:                        env.Exporter().NewCounter("VStreamerThrottledCounts", "Number of times vstreamer was throttled by the tablet throttler"),
		vstreamerFlushedBinlogs:                env.Exporter().NewCounter("VStreamerFlushedBinlogs", "Number of times we've successfully executed a FLUSH BINARY LOGS statement when starting a vstream"),
	}
	env.Exporter().NewGaugeFunc("RowStreamerMaxInnoDBTrxHistLen", "", func() int64 { return env.Config().RowStreamer.MaxInnoDBTrxHistLen })
	env.Exporter().NewGaugeFunc("RowStreamerMaxMySQLReplLagSecs", "", func() int64 { return env.Config().RowStreamer.MaxMySQLReplLagSecs })
	env.Exporter().HandleFunc("/debug/tablet_vschema", vse.ServeHTTP)
	return vse
}

func (vse *Engine) GetTabletInfo() string {
	return fmt.Sprintf("%s/%s/%s", vse.cell, vse.keyspace, vse.shard)
}

// InitDBConfig initializes the target parameters for the Engine.
func (vse *Engine) InitDBConfig(keyspace, shard string) {
	vse.keyspace = keyspace
	vse.shard = shard
}

// Open starts the Engine service.
func (vse *Engine) Open() {
	log.Info("VStreamer: opening")
	// If it's not already open, then open it now.
	atomic.CompareAndSwapInt32(&vse.isOpen, 0, 1)
}

// IsOpen checks if the engine is opened
func (vse *Engine) IsOpen() bool {
	return atomic.LoadInt32(&vse.isOpen) == 1
}

// Close closes the Engine service.
func (vse *Engine) Close() {
	func() {
		if atomic.LoadInt32(&vse.isOpen) == 0 {
			return
		}
		vse.mu.Lock()
		defer vse.mu.Unlock()
		// cancels are non-blocking.
		for _, s := range vse.streamers {
			s.Cancel()
		}
		for _, s := range vse.rowStreamers {
			s.Cancel()
		}
		for _, s := range vse.resultStreamers {
			s.Cancel()
		}
		atomic.StoreInt32(&vse.isOpen, 0)
	}()

	// Wait only after releasing the lock because the end of every
	// stream will use the lock to remove the entry from streamers.
	vse.wg.Wait()
	log.Info("VStreamer: closed")
}

func (vse *Engine) vschema() *vindexes.VSchema {
	vse.mu.Lock()
	defer vse.mu.Unlock()
	return vse.lvschema.vschema
}

// Only support full and noblob binlog_row_image modes.
func (vse *Engine) validateBinlogRowImage(ctx context.Context, db dbconfigs.Connector) error {
	conn, err := db.Connect(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()

	rs, err := conn.ExecuteFetch("select @@binlog_row_image", 1, false)
	if err != nil {
		return err
	}
	if len(rs.Rows) != 1 {
		return vterrors.New(vtrpcpb.Code_INTERNAL, fmt.Sprintf("'select @@binlog_row_image' returns an invalid result: %+v", rs.Rows))
	}

	binlogRowImage := strings.ToLower(rs.Rows[0][0].ToString())
	switch binlogRowImage {
	case "minimal":
		return vterrors.New(vtrpcpb.Code_INTERNAL, "minimal binlog_row_image is not supported by Vitess VReplication")
	default:
	}
	return nil
}

// throttlerAppName returns the app name that a stream checks the throttler with. For a VTGate VStream, which
// sets options.FromVtgate, that is app followed by throttlerapp.VTGateVStreamName, e.g.
// "vstreamer:vtgate-vstream", so that a throttler rule for vtgate-vstream applies to it and not to the
// VReplication workflows that also stream from this tablet as app. The throttler matches each part of the
// name, so rules for app itself still apply to both.
func throttlerAppName(app throttlerapp.Name, options *binlogdatapb.VStreamOptions) throttlerapp.Name {
	if options.GetFromVtgate() {
		return app.Concatenate(throttlerapp.VTGateVStreamName)
	}
	return app
}

// Stream starts a new stream.
// This streams events from the binary logs
func (vse *Engine) Stream(ctx context.Context, startPos string, tablePKs []*binlogdatapb.TableLastPK,
	filter *binlogdatapb.Filter, throttlerApp throttlerapp.Name,
	send func([]*binlogdatapb.VEvent) error, options *binlogdatapb.VStreamOptions,
) error {
	if err := vse.validateBinlogRowImage(ctx, vse.se.GetDBConnector()); err != nil {
		return err
	}

	// Ensure vschema is initialized and the watcher is started.
	// Starting of the watcher has to be delayed till the first call to Stream
	// because this overhead should be incurred only if someone uses this feature.
	vse.watcherOnce.Do(vse.setWatch)

	// Create stream and add it to the map.
	streamer, idx, err := func() (*uvstreamer, int, error) {
		if atomic.LoadInt32(&vse.isOpen) == 0 {
			return nil, 0, errors.New("VStreamer is not open")
		}
		vse.mu.Lock()
		defer vse.mu.Unlock()
		streamer := newUVStreamer(ctx, vse, vse.env.Config().DB.FilteredWithDB(), vse.se, startPos, tablePKs,
			filter, vse.lvschema, throttlerAppName(throttlerApp, options), send, options)
		idx := vse.streamIdx
		vse.streamers[idx] = streamer
		vse.streamIdx++
		// Now that we've added the stream, increment wg.
		// This must be done before releasing the lock.
		vse.wg.Add(1)
		return streamer, idx, nil
	}()
	if err != nil {
		return err
	}

	// Remove stream from map and decrement wg when it ends.
	defer func() {
		vse.mu.Lock()
		defer vse.mu.Unlock()
		delete(vse.streamers, idx)
		vse.wg.Done()
	}()

	// No lock is held while streaming, but wg is incremented.
	return streamer.Stream()
}

// GTIDPositions maps each GTID VEvent of a batch sent by StreamInProcess to the
// position it represents.
type GTIDPositions map[*binlogdatapb.VEvent]replication.Position

// InProcessSendFunc receives a batch of events from StreamInProcess, together
// with the positions of the batch's GTID events.
type InProcessSendFunc func(events []*binlogdatapb.VEvent, positions GTIDPositions) error

// StreamInProcess is Stream for consumers inside the tablet process. It differs
// from Stream in two ways:
//   - GTID VEvents carry an empty Gtid. Their positions are passed to send in
//     positions instead, which avoids an EncodePosition per transaction.
//   - The stream starts at startPos, which must not be empty. There is no copy
//     phase and no "current" start.
func (vse *Engine) StreamInProcess(ctx context.Context, startPos replication.Position,
	filter *binlogdatapb.Filter, throttlerApp throttlerapp.Name,
	send InProcessSendFunc, options *binlogdatapb.VStreamOptions,
) error {
	if startPos.IsZero() {
		return vterrors.New(vtrpcpb.Code_INVALID_ARGUMENT, "in-process stream needs a start position")
	}
	if err := vse.validateBinlogRowImage(ctx, vse.se.GetDBConnector()); err != nil {
		return err
	}

	vse.watcherOnce.Do(vse.setWatch)

	streamer, idx, err := func() (*uvstreamer, int, error) {
		if atomic.LoadInt32(&vse.isOpen) == 0 {
			return nil, 0, errors.New("VStreamer is not open")
		}
		vse.mu.Lock()
		defer vse.mu.Unlock()
		// The one-argument send is never called once sendInProcess is set.
		streamer := newUVStreamer(ctx, vse, vse.env.Config().DB.FilteredWithDB(), vse.se,
			replication.EncodePosition(startPos), nil, filter, vse.lvschema, throttlerApp,
			func([]*binlogdatapb.VEvent) error {
				return errors.New("unexpected send on an in-process stream")
			}, options)
		streamer.sendInProcess = send
		idx := vse.streamIdx
		vse.streamers[idx] = streamer
		vse.streamIdx++
		vse.wg.Add(1)
		return streamer, idx, nil
	}()
	if err != nil {
		return err
	}

	defer func() {
		vse.mu.Lock()
		defer vse.mu.Unlock()
		delete(vse.streamers, idx)
		vse.wg.Done()
	}()

	return streamer.Stream()
}

// StreamRows streams rows.
// This streams the table data rows (so we can copy the table data snapshot)
func (vse *Engine) StreamRows(ctx context.Context, query string, lastpk []sqltypes.Value,
	send func(*binlogdatapb.VStreamRowsResponse) error, options *binlogdatapb.VStreamOptions,
) error {
	// Ensure vschema is initialized and the watcher is started.
	// Starting of the watcher has to be delayed till the first call to Stream
	// because this overhead should be incurred only if someone uses this feature.
	vse.watcherOnce.Do(vse.setWatch)
	log.Info("Streaming rows for query",
		slog.String("query", query),
		// Formatted as a string so sqltypes values render with their types.
		slog.String("last_pk", fmt.Sprint(lastpk)),
	)

	// Create stream and add it to the map.
	rowStreamer, idx, err := func() (*rowStreamer, int, error) {
		if atomic.LoadInt32(&vse.isOpen) == 0 {
			return nil, 0, errors.New("VStreamer is not open")
		}
		vse.mu.Lock()
		defer vse.mu.Unlock()

		rowStreamer, err := newRowStreamer(ctx, vse.env.Config().DB.FilteredWithDB(), vse.se, query, lastpk, vse.lvschema,
			send, vse, RowStreamerModeSingleTable, nil, options)
		if err != nil {
			return nil, 0, err
		}
		idx := vse.streamIdx
		vse.rowStreamers[idx] = rowStreamer
		vse.streamIdx++
		// Now that we've added the stream, increment wg.
		// This must be done before releasing the lock.
		vse.wg.Add(1)
		return rowStreamer, idx, nil
	}()
	if err != nil {
		return err
	}

	// Remove stream from map and decrement wg when it ends.
	defer func() {
		vse.mu.Lock()
		defer vse.mu.Unlock()
		delete(vse.rowStreamers, idx)
		vse.wg.Done()
	}()

	// No lock is held while streaming, but wg is incremented.
	return rowStreamer.Stream()
}

// StreamTables streams all tables.
func (vse *Engine) StreamTables(ctx context.Context,
	send func(*binlogdatapb.VStreamTablesResponse) error, options *binlogdatapb.VStreamOptions,
) error {
	// Ensure vschema is initialized and the watcher is started.
	// Starting of the watcher is delayed till the first call to StreamTables
	// so that this overhead is incurred only if someone uses this feature.
	vse.watcherOnce.Do(vse.setWatch)
	log.Info("Streaming all tables")

	// Create stream and add it to the map.
	tableStreamer, idx, err := func() (*tableStreamer, int, error) {
		if atomic.LoadInt32(&vse.isOpen) == 0 {
			return nil, 0, errors.New("VStreamer is not open")
		}
		vse.mu.Lock()
		defer vse.mu.Unlock()

		tableStreamer, err := newTableStreamer(ctx, vse.env.Config().DB.FilteredWithDB(), vse.se, vse.lvschema, send, vse, options)
		if err != nil {
			return nil, 0, err
		}
		idx := vse.streamIdx
		vse.tableStreamers[idx] = tableStreamer
		vse.streamIdx++
		// Now that we've added the stream, increment wg.
		// This must be done before releasing the lock.
		vse.wg.Add(1)
		return tableStreamer, idx, nil
	}()
	if err != nil {
		return err
	}

	// Remove stream from map and decrement wg when it ends.
	defer func() {
		vse.mu.Lock()
		defer vse.mu.Unlock()
		delete(vse.tableStreamers, idx)
		vse.wg.Done()
	}()

	// No lock is held while streaming, but wg is incremented.
	return tableStreamer.Stream()
}

// StreamResults streams results of the query with the gtid.
func (vse *Engine) StreamResults(ctx context.Context, query string,
	send func(*binlogdatapb.VStreamResultsResponse) error,
) error {
	// Create stream and add it to the map.
	resultStreamer, idx, err := func() (*resultStreamer, int, error) {
		if atomic.LoadInt32(&vse.isOpen) == 0 {
			return nil, 0, errors.New("VStreamer is not open")
		}
		vse.mu.Lock()
		defer vse.mu.Unlock()
		resultStreamer := newResultStreamer(ctx, vse.env.Config().DB.FilteredWithDB(), query, send, vse)
		idx := vse.streamIdx
		vse.resultStreamers[idx] = resultStreamer
		vse.streamIdx++
		// Now that we've added the stream, increment wg.
		// This must be done before releasing the lock.
		vse.wg.Add(1)
		return resultStreamer, idx, nil
	}()
	if err != nil {
		return err
	}

	// Remove stream from map and decrement wg when it ends.
	defer func() {
		vse.mu.Lock()
		defer vse.mu.Unlock()
		delete(vse.resultStreamers, idx)
		vse.wg.Done()
	}()

	// No lock is held while streaming, but wg is incremented.
	return resultStreamer.Stream()
}

// ServeHTTP shows the current VSchema.
func (vse *Engine) ServeHTTP(response http.ResponseWriter, request *http.Request) {
	if err := acl.CheckAccessHTTP(request, acl.DEBUGGING); err != nil {
		acl.SendError(response, err)
		return
	}
	response.Header().Set("Content-Type", "application/json; charset=utf-8")
	vs := vse.vschema()
	if vs == nil {
		response.Write([]byte("{}"))
	}
	b, err := json.MarshalIndent(vs, "", "  ")
	if err != nil {
		response.Write([]byte(err.Error()))
		return
	}
	buf := bytes.NewBuffer(nil)
	json.HTMLEscape(buf, b)
	response.Write(buf.Bytes())
}

func (vse *Engine) setWatch() {
	// If there's no toposerver, create an empty vschema.
	if vse.ts == nil {
		vse.lvschema = &localVSchema{
			keyspace: vse.keyspace,
			vschema:  &vindexes.VSchema{},
		}
		return
	}

	// WatchSrvVSchema does not return until the inner func has been called at least once.
	vse.ts.WatchSrvVSchema(context.TODO(), vse.cell, func(v *vschemapb.SrvVSchema, err error) bool {
		switch {
		case err == nil:
			// Build vschema down below.
		case topo.IsErrType(err, topo.NoNode):
			v = nil
		default:
			log.Error("Error fetching vschema", slog.Any("error", err))
			vse.vschemaErrors.Add(1)
			return true
		}
		var vschema *vindexes.VSchema
		if v != nil {
			vschema = vindexes.BuildVSchema(v, vse.env.Environment().Parser())
			if err != nil {
				log.Error("Error building vschema", slog.Any("error", err))
				vse.vschemaErrors.Add(1)
				return true
			}
		} else {
			vschema = &vindexes.VSchema{}
		}

		// Broadcast the change to all streamers.
		vse.mu.Lock()
		defer vse.mu.Unlock()
		vse.lvschema = &localVSchema{
			keyspace: vse.keyspace,
			vschema:  vschema,
		}
		log.Debug("Updated vschema", slog.Any("vschema", log.LazyString(func() string {
			b, _ := json.Marshal(vschema)
			return string(b)
		})))
		for _, s := range vse.streamers {
			s.SetVSchema(vse.lvschema)
		}
		vse.vschemaUpdates.Add(1)
		return true
	})
}

func getPacketSize() int64 {
	return int64(vttablet.VStreamerDefaultPacketSize)
}

// waitForMySQL ensures that the source is able to stay within defined bounds for
// its MVCC history list (trx rollback segment linked list for old versions of rows
// that should be purged ASAP) and its replica lag (which will be -1 for non-replicas)
// to help ensure that the vstream does not have an outsized harmful impact on the
// source's ability to function normally.
func (vse *Engine) waitForMySQL(ctx context.Context, db dbconfigs.Connector, tableName string) error {
	sourceEndpoint, _ := vse.getMySQLEndpoint(ctx, db)
	backoff := 1 * time.Second
	backoffLimit := backoff * 30
	ready := false
	recording := false

	loopFunc := func() error {
		// Exit if the context has been cancelled
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// Check the config values each time as they can be updated in the running process via the /debug/env endpoint.
		// This allows the user to break out of a wait w/o incurring any downtime or restarting the workflow if they
		// need to.
		mhll := vse.env.Config().RowStreamer.MaxInnoDBTrxHistLen
		mrls := vse.env.Config().RowStreamer.MaxMySQLReplLagSecs
		hll := vse.getInnoDBTrxHistoryLen(ctx, db)
		rpl := vse.getMySQLReplicationLag(ctx, db)
		if hll <= mhll && rpl <= mrls {
			ready = true
		} else {
			log.Info("VStream source is not ready to stream more rows. Will pause and retry.",
				slog.String("source", sourceEndpoint),
				slog.Int64("max_innodb_history_length", mhll),
				slog.Int64("innodb_history_length", hll),
				slog.Int64("max_replication_lag_seconds", mrls),
				slog.Int64("replication_lag_seconds", rpl),
			)
		}
		return nil
	}

	for {
		if err := loopFunc(); err != nil {
			return err
		}
		if ready {
			break
		} else {
			if !recording {
				defer func() {
					ct := time.Now()
					// Global row streamer waits on the source tablet
					vse.rowStreamerWaits.Record("waitForMySQL", ct)
					// Waits by the table we're copying from the source tablet
					vse.vstreamerPhaseTimings.Record(tableName+":waitForMySQL", ct)
				}()
				recording = true
			}
			select {
			case <-ctx.Done():
				return vterrors.Errorf(vtrpcpb.Code_CANCELED, "context has expired")
			case <-time.After(backoff):
				// Exponential backoff with 1.5 as a factor
				if backoff != backoffLimit {
					nb := time.Duration(float64(backoff) * 1.5)
					backoff = min(nb, backoffLimit)
				}
			}
		}
	}

	return nil
}

// getInnoDBTrxHistoryLen attempts to query InnoDB's current transaction rollback segment's history
// list length. If the value cannot be determined for any reason then -1 is returned, which means
// "unknown".
func (vse *Engine) getInnoDBTrxHistoryLen(ctx context.Context, db dbconfigs.Connector) int64 {
	histLen := int64(-1)
	conn, err := db.Connect(ctx)
	if err != nil {
		return histLen
	}
	defer conn.Close()

	res, err := conn.ExecuteFetch(trxHistoryLenQuery, 1, false)
	if err != nil || len(res.Rows) != 1 || res.Rows[0] == nil {
		return histLen
	}
	histLen, _ = res.Rows[0][0].ToInt64()
	return histLen
}

// getMySQLReplicationLag attempts to get the seconds_behind_source value.
// If the value cannot be determined for any reason then -1 is returned, which
// means "unknown" or "irrelevant" (meaning it's not actively replicating).
func (vse *Engine) getMySQLReplicationLag(ctx context.Context, db dbconfigs.Connector) int64 {
	lagSecs := int64(-1)
	conn, err := db.Connect(ctx)
	if err != nil {
		return lagSecs
	}
	defer conn.Close()

	status, err := conn.ShowReplicationStatus()
	if err != nil {
		return lagSecs
	}
	return int64(status.ReplicationLagSeconds)
}

// getMySQLEndpoint returns the host:port value for the vstreamer (MySQL) instance
func (vse *Engine) getMySQLEndpoint(ctx context.Context, db dbconfigs.Connector) (string, error) {
	conn, err := db.Connect(ctx)
	if err != nil {
		return "", err
	}
	defer conn.Close()

	res, err := conn.ExecuteFetch(hostQuery, 1, false)
	if err != nil || len(res.Rows) != 1 || res.Rows[0] == nil {
		return "", vterrors.Wrap(err, "could not get vstreamer MySQL endpoint")
	}
	host := res.Rows[0][0].ToString()
	port, _ := res.Rows[0][1].ToInt64()
	return fmt.Sprintf("%s:%d", host, port), nil
}

// mapPKEquivalentCols gets a PK equivalent from mysqld for the table
// and maps the column names to field indexes in the MinimalTable struct.
func (vse *Engine) mapPKEquivalentCols(ctx context.Context, db dbconfigs.Connector, table *binlogdatapb.MinimalTable) ([]int, error) {
	conn, err := db.Connect(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	pkeColNames, indexName, err := mysqlctl.GetPrimaryKeyEquivalentColumns(ctx, conn.ExecuteFetch, vse.env.Config().DB.DBName, table.Name)
	if err != nil {
		return nil, err
	}
	if len(pkeColNames) > 0 && indexName != "" {
		table.PKIndexName = indexName
	}
	pkeCols := make([]int, len(pkeColNames))
	matches := 0
	for n, field := range table.Fields {
		for i, pkeColName := range pkeColNames {
			if strings.EqualFold(field.Name, pkeColName) {
				pkeCols[i] = n
				matches++
				break
			}
		}
		if matches == len(pkeColNames) {
			break
		}
	}
	return pkeCols, nil
}
