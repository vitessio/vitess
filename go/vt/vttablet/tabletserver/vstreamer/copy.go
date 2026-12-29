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
	"fmt"
	"io"
	"log/slog"
	"math"
	"time"

	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/slice"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/vterrors"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
)

// starts the copy phase for the first table in the (sorted) list.
// can be continuing the copy of a partially completed table or start a new one
func (uvs *uvstreamer) copy(ctx context.Context) error {
	for len(uvs.tablesToCopy) > 0 {
		tableName := uvs.tablesToCopy[0]
		log.Debug("Copystate not empty starting catchupAndCopy", slog.String("table", tableName))
		if err := uvs.catchupAndCopy(ctx, tableName); err != nil {
			uvs.vse.errorCounts.Add("Copy", 1)
			return err
		}
	}
	log.Info("No tables left to copy")
	return nil
}

// first does a catchup for tables already fully or partially copied (upto last pk), or for all tables if the copy
// was resumed
func (uvs *uvstreamer) catchupAndCopy(ctx context.Context, tableName string) error {
	log.Info("catchupAndCopy", slog.String("table", tableName))
	if !uvs.pos.IsZero() {
		if err := uvs.catchup(ctx); err != nil {
			log.Info("catchupAndCopy: catchup returned error",
				slog.String("error_code", vterrors.Code(err).String()),
				slog.Any("error", err),
			)
			uvs.vse.errorCounts.Add("Catchup", 1)
			return err
		}
	}
	log.Info("catchupAndCopy: before copyTable", slog.String("table", tableName))
	uvs.fields = nil
	return uvs.copyTable(ctx, tableName)
}

// catchup on events for tables already fully or partially copied (upto last pk), or for all tables if the copy was
// resumed, until replication lag is small
func (uvs *uvstreamer) catchup(ctx context.Context) error {
	log.Info("starting catchup ...")
	uvs.setReplicationLagSeconds(math.MaxInt64)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer func() {
		uvs.vse.vstreamerPhaseTimings.Record("catchup", time.Now())
	}()

	errch := make(chan error, 1)
	go func() {
		uvs.stopPos = replication.Position{} // reset stopPos which was potentially set during fastforward
		startPos := replication.EncodePosition(uvs.pos)
		vs, err := uvs.newStartupVStreamer(ctx, startPos, "", uvs.send2, "catchup", uvs.options)
		if err != nil {
			errch <- err
			return
		}
		uvs.setVs(vs)
		errch <- vs.Stream()
		uvs.setVs(nil)
		log.Info("catchup vs.stream returned", slog.String("current_position", replication.EncodePosition(vs.pos)))
	}()

	// Wait for catchup.
	tkr := time.NewTicker(uvs.config.CatchupRetryTime)
	defer tkr.Stop()
	seconds := int64(uvs.config.MaxReplicationLag / time.Second)
	for {
		sbm := uvs.getReplicationLagSeconds()
		if sbm <= seconds {
			log.Info("Canceling context because replication lag is within maximum",
				slog.Int64("replication_lag_seconds", sbm),
				slog.Int64("max_replication_lag_seconds", seconds),
			)
			cancel()
			// Make sure vplayer returns before returning.
			<-errch
			return nil
		}
		select {
		case err := <-errch:
			if err != nil {
				return err
			}
			return io.EOF
		case <-ctx.Done():
			// Make sure vplayer returns before returning.
			<-errch
			return io.EOF
		case <-tkr.C:
		}
	}
}

// field event is sent for every new rowevent or set of rowevents
func (uvs *uvstreamer) sendFieldEvent(ctx context.Context, gtid string, fieldEvent *binlogdatapb.FieldEvent) error {
	evs := []*binlogdatapb.VEvent{{
		Type: binlogdatapb.VEventType_BEGIN,
	}, {
		Type:       binlogdatapb.VEventType_FIELD,
		FieldEvent: fieldEvent,
	}}
	log.Debug("Sending field event",
		slog.Any("field_event", log.LazyString(func() string { return fmt.Sprint(fieldEvent) })),
		slog.String("gtid", gtid),
	)
	uvs.send(evs)

	if err := uvs.setPosition(gtid, true); err != nil {
		log.Info("setPosition returned error",
			slog.String("error_code", vterrors.Code(err).String()),
			slog.Any("error", err),
		)
		return err
	}
	return nil
}

// send one RowEvent per row, followed by a LastPK (merged in VTGate with vgtid)
func (uvs *uvstreamer) sendEventsForRows(ctx context.Context, tableName string, rows *binlogdatapb.VStreamRowsResponse, qr *querypb.QueryResult) error {
	evs := make([]*binlogdatapb.VEvent, 0, len(rows.Rows)+2)
	for _, row := range rows.Rows {
		ev := &binlogdatapb.VEvent{
			Type:     binlogdatapb.VEventType_ROW,
			Keyspace: uvs.vse.keyspace,
			Shard:    uvs.vse.shard,
			RowEvent: &binlogdatapb.RowEvent{
				TableName: tableName,
				Keyspace:  uvs.vse.keyspace,
				Shard:     uvs.vse.shard,
				RowChanges: []*binlogdatapb.RowChange{{
					Before: nil,
					After:  row,
				}},
			},
		}
		evs = append(evs, ev)
	}
	lastPKEvent := &binlogdatapb.LastPKEvent{
		TableLastPK: &binlogdatapb.TableLastPK{
			TableName: tableName,
			Lastpk:    qr,
		},
		Completed: false,
	}

	ev := &binlogdatapb.VEvent{
		Type:        binlogdatapb.VEventType_LASTPK,
		Keyspace:    uvs.vse.keyspace,
		Shard:       uvs.vse.shard,
		LastPKEvent: lastPKEvent,
	}
	evs = append(evs, ev)
	evs = append(evs, &binlogdatapb.VEvent{
		Type:     binlogdatapb.VEventType_COMMIT,
		Keyspace: uvs.vse.keyspace,
		Shard:    uvs.vse.shard,
	})

	if err := uvs.send(evs); err != nil {
		log.Info("send returned error", slog.Any("error", err))
		return err
	}
	return nil
}

// converts lastpk from proto to value
func getLastPKFromQR(qr *querypb.QueryResult) []sqltypes.Value {
	if qr == nil {
		return nil
	}
	var lastPK []sqltypes.Value
	r := sqltypes.Proto3ToResult(qr)
	if len(r.Rows) != 1 {
		// Formatted as proto text; slog.Any would JSON-encode the struct and
		// base64-encode the row values.
		log.Error("unexpected lastpk input", slog.String("last_pk", fmt.Sprint(qr)))
		return nil
	}
	lastPK = r.Rows[0]
	return lastPK
}

// converts lastpk from value to proto
func getQRFromLastPK(fields []*querypb.Field, lastPK []sqltypes.Value) *querypb.QueryResult {
	row := sqltypes.RowToProto3(lastPK)
	qr := &querypb.QueryResult{
		Fields: fields,
		Rows:   []*querypb.Row{row},
	}
	return qr
}

// gets batch of rows to copy. size of batch is determined by max packetsize
func (uvs *uvstreamer) copyTable(ctx context.Context, tableName string) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer func() {
		uvs.vse.vstreamerPhaseTimings.Record("copy", time.Now())
	}()

	var newLastPK *sqltypes.Result
	lastPK := getLastPKFromQR(uvs.plans[tableName].tablePK.Lastpk)
	filter := uvs.plans[tableName].rule.Filter

	log.Info("Starting copyTable",
		slog.String("table", tableName),
		slog.String("filter", filter),
		// Formatted as a string so sqltypes values render with their types.
		slog.String("last_pk", fmt.Sprint(lastPK)),
	)
	uvs.sendTestEvent("Copy Start " + tableName)

	err := uvs.vse.StreamRows(ctx, filter, lastPK, func(rows *binlogdatapb.VStreamRowsResponse) error {
		select {
		case <-ctx.Done():
			log.Info("Returning io.EOF in StreamRows")
			return io.EOF
		default:
		}
		if uvs.fields == nil {
			if len(rows.Fields) == 0 {
				return fmt.Errorf("expecting field event first, got: %v", rows)
			}
			pos, _ := replication.DecodePosition(rows.Gtid)
			if !uvs.pos.IsZero() && !uvs.pos.AtLeast(pos) {
				if err := uvs.fastForward(rows.Gtid); err != nil {
					uvs.setVs(nil)
					log.Info("fastForward returned error",
						slog.String("error_code", vterrors.Code(err).String()),
						slog.Any("error", err),
					)
					return err
				}
				uvs.setVs(nil)
				if replication.EncodePosition(uvs.pos) != rows.Gtid {
					return fmt.Errorf("position after fastforward was %s but stopPos was %s", uvs.pos, rows.Gtid)
				}
				if err := uvs.setPosition(rows.Gtid, false); err != nil {
					return err
				}
			} else {
				log.Debug("Not starting fastforward",
					slog.String("gtid", rows.Gtid),
					slog.String("current_position", replication.EncodePosition(uvs.pos)),
				)
			}

			// Store a copy of the fields and pkfields because the original will be cleared
			// when GRPC returns our request to the pool
			uvs.fields = slice.Map(rows.Fields, func(f *querypb.Field) *querypb.Field {
				return f.CloneVT()
			})
			uvs.pkfields = slice.Map(rows.Pkfields, func(f *querypb.Field) *querypb.Field {
				return f.CloneVT()
			})

			fieldEvent := &binlogdatapb.FieldEvent{
				TableName: tableName,
				Fields:    uvs.fields,
				Keyspace:  uvs.vse.keyspace,
				Shard:     uvs.vse.shard,
				// In the copy phase the values for ENUM and SET fields are always strings.
				// We are including this extra uint8 in the message even though there may
				// not be an ENUM or SET column in the table because we only have one field
				// event for each batch of ROWs being copied so it's negligible overhead
				// and less costly and intrusive than iterating over the fields to see if
				// we do indeed have any ENUM or SET columns in the table.
				EnumSetStringValues: true,
			}
			if err := uvs.sendFieldEvent(ctx, rows.Gtid, fieldEvent); err != nil {
				log.Info("sendFieldEvent returned error",
					slog.String("error_code", vterrors.Code(err).String()),
					slog.Any("error", err),
				)
				return err
			}
			// sendFieldEvent() sends a BEGIN event first.
			uvs.inTransaction = true
		}

		if len(rows.Rows) == 0 {
			log.Debug("0 rows returned for table", slog.String("table", tableName))
			return nil
		}

		// We are about to send ROW events, so we need to ensure
		// that we do so within a transaction. The COMMIT event
		// will be sent in sendEventsForRows() below.
		if !uvs.inTransaction {
			evs := []*binlogdatapb.VEvent{{
				Type: binlogdatapb.VEventType_BEGIN,
			}}
			uvs.send(evs)
			uvs.inTransaction = true
		}

		newLastPK = sqltypes.CustomProto3ToResult(uvs.pkfields, &querypb.QueryResult{
			Fields: uvs.pkfields,
			Rows:   []*querypb.Row{rows.Lastpk.CloneVT()},
		})
		qrLastPK := sqltypes.ResultToProto3(newLastPK)
		log.Debug("Calling sendEventsForRows", slog.String("gtid", rows.Gtid))
		if err := uvs.sendEventsForRows(ctx, tableName, rows, qrLastPK); err != nil {
			log.Info("sendEventsForRows returned error", slog.Any("error", err))
			return err
		}
		// sendEventsForRows() sends a COMMIT event last.
		uvs.inTransaction = false

		uvs.setCopyState(tableName, qrLastPK)
		log.Debug("NewLastPK", slog.Any("last_pk", log.LazyString(func() string { return fmt.Sprint(qrLastPK) })))
		return nil
	}, uvs.options)
	if err != nil {
		uvs.vse.errorCounts.Add("StreamRows", 1)
		return err
	}

	select {
	case <-ctx.Done():
		log.Info("Context done: copy stopped",
			slog.String("table", tableName),
			slog.String("last_pk", fmt.Sprint(newLastPK)),
		)
		return ctx.Err()
	default:
	}

	log.Info("Copy finished",
		slog.String("table", tableName),
		slog.String("last_pk", fmt.Sprint(newLastPK)),
	)
	if err := uvs.copyComplete(tableName); err != nil {
		return err
	}
	return nil
}

// processes events between when a table was caught up and when a snapshot is taken for streaming a batch of rows
func (uvs *uvstreamer) fastForward(stopPos string) error {
	defer func() {
		uvs.vse.vstreamerPhaseTimings.Record("fastforward", time.Now())
	}()
	log.Info("starting fastForward",
		slog.String("start_position", replication.EncodePosition(uvs.pos)),
		slog.String("stop_position", stopPos),
	)
	uvs.stopPos, _ = replication.DecodePosition(stopPos)
	vs, err := uvs.newStartupVStreamer(uvs.ctx, replication.EncodePosition(uvs.pos), "", uvs.send2, "fastforward", uvs.options)
	if err != nil {
		return err
	}
	uvs.setVs(vs)
	return vs.Stream()
}
