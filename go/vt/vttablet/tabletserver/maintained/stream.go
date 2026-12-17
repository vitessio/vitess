/*
Copyright 2026 The Vitess Authors.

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

package maintained

import (
	"context"
	"slices"
	"sort"
	"strconv"

	"vitess.io/vitess/go/mysql/replication"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"
	vttablet "vitess.io/vitess/go/vt/vttablet/common"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/throttlerapp"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/vstreamer"
)

// stream runs one in-process binlog stream from start for members, until it
// fails or ctx is cancelled. The stream is exempt from the throttler: it reads
// binlogs the tablet has already written and writes nothing back, so only
// seeds, which read rows, wait for the throttler.
func (e *Engine) stream(ctx context.Context, start replication.Position, members []member) error {
	d := newDispatcher(e.dbName, e.parser, members)
	d.last = start
	d.after = e.resolveRefreshes
	for _, m := range members {
		m.in.streamRestarted(m.epoch)
	}
	return e.streamer.StreamInProcess(ctx, start, d.filter(), throttlerapp.MaintainedStateStreamName, d.send, streamOptions())
}

// streamOptions asks the stream to report partial row images (NOBLOB, or a
// session's MINIMAL) rather than fail on them, so each maintainer can decide
// what they mean for its values, and to send PARTIAL_JSON updates as the
// binary diffs MySQL logged, so a maintainer can apply them exactly.
func streamOptions() *binlogdatapb.VStreamOptions {
	flags := vttablet.GetDefaultVReplicationConfig().ExperimentalFlags | vttablet.VReplicationExperimentalFlagAllowNoBlobBinlogRowImage |
		vttablet.VReplicationExperimentalFlagRawPartialJSON
	return &binlogdatapb.VStreamOptions{
		ConfigOverrides: map[string]string{
			"vreplication-experimental-flags": strconv.FormatInt(flags, 10),
		},
	}
}

// dispatcher routes one stream's events to its members. Every member sees
// every transaction boundary, so all their positions advance together; row
// and FIELD events go only to the members of their table.
type dispatcher struct {
	dbName  string
	parser  *sqlparser.Parser
	members []member
	byTable map[string][]member

	// pos is the position of the current transaction, from its GTID event,
	// which precedes its COMMIT, DDL or OTHER event.
	pos     replication.Position
	havePos bool
	// last is the position of the last transaction seen, or the stream's
	// start position before the first.
	last replication.Position
	// after, if set, is called after each transaction is dispatched.
	after func()
}

func newDispatcher(dbName string, parser *sqlparser.Parser, members []member) *dispatcher {
	d := &dispatcher{dbName: dbName, parser: parser, members: members, byTable: make(map[string][]member)}
	for _, m := range members {
		t := m.in.spec.Key().Table
		d.byTable[t] = append(d.byTable[t], m)
	}
	return d
}

// filter streams every column of every member table.
func (d *dispatcher) filter() *binlogdatapb.Filter {
	tables := make([]string, 0, len(d.byTable))
	for t := range d.byTable {
		tables = append(tables, t)
	}
	sort.Strings(tables)
	f := &binlogdatapb.Filter{}
	for _, t := range tables {
		f.Rules = append(f.Rules, &binlogdatapb.Rule{
			Match:  t,
			Filter: "select * from " + sqlparser.String(sqlparser.NewIdentifierCS(t)),
		})
	}
	return f
}

func (d *dispatcher) send(events []*binlogdatapb.VEvent, positions vstreamer.GTIDPositions) error {
	for _, ev := range events {
		if err := d.dispatch(ev, positions); err != nil {
			return err
		}
	}
	return nil
}

func (d *dispatcher) dispatch(ev *binlogdatapb.VEvent, positions vstreamer.GTIDPositions) error {
	switch ev.Type {
	case binlogdatapb.VEventType_BEGIN:
		for _, m := range d.members {
			m.in.begin(m.epoch)
		}
	case binlogdatapb.VEventType_FIELD:
		for _, m := range d.byTable[ev.FieldEvent.GetTableName()] {
			m.in.fields(m.epoch, ev.FieldEvent.Fields)
		}
	case binlogdatapb.VEventType_ROW:
		for _, m := range d.byTable[ev.RowEvent.GetTableName()] {
			for _, rc := range ev.RowEvent.RowChanges {
				m.in.row(m.epoch, rc)
			}
		}
	case binlogdatapb.VEventType_GTID:
		pos, ok := positions[ev]
		if !ok {
			if ev.Gtid == "" {
				return vterrors.New(vtrpcpb.Code_INTERNAL, "GTID event without a position")
			}
			var err error
			if pos, err = replication.DecodePosition(ev.Gtid); err != nil {
				return err
			}
		}
		d.pos, d.havePos = pos, true
		d.last = pos
	case binlogdatapb.VEventType_COMMIT:
		if !d.havePos {
			// MySQL logs a transaction that changed no rows, such as an
			// empty one committed to skip a GTID, as GTID, BEGIN and COMMIT
			// query events, and vstreamer sends no GTID event for a COMMIT
			// query. The COMMIT carries its GTID, which extends the last
			// position.
			pos, err := d.emptyTransactionPosition(ev)
			if err != nil {
				return err
			}
			d.pos = pos
		}
		for _, m := range d.members {
			m.in.commit(m.epoch, d.pos)
		}
		d.last, d.havePos = d.pos, false
		d.afterTransaction()
	case binlogdatapb.VEventType_DDL:
		if !d.havePos {
			return vterrors.New(vtrpcpb.Code_INTERNAL, "DDL event without a GTID event")
		}
		stmt, err := d.parser.Parse(ev.Statement)
		if err != nil {
			stmt = nil
		}
		for _, m := range d.members {
			action, reason := classifyDDL(stmt, m.in.target)
			m.in.ddl(m.epoch, d.pos, action, reason)
		}
		d.last, d.havePos = d.pos, false
		d.afterTransaction()
	case binlogdatapb.VEventType_OTHER:
		// A DDL on a table no member watches, or a statement such as GRANT or
		// REPAIR that changes no rows.
		if d.havePos {
			for _, m := range d.members {
				m.in.other(m.epoch, d.pos)
			}
			d.havePos = false
			d.afterTransaction()
		}
	case binlogdatapb.VEventType_JOURNAL:
		for _, m := range d.members {
			if journalAffects(ev.Journal, m.in.spec.Key().Table) {
				m.in.invalidateAt(m.epoch, ReasonJournal)
			}
		}
	}
	return nil
}

func (d *dispatcher) afterTransaction() {
	if d.after != nil {
		d.after()
	}
}

// journalAffects reports whether a VReplication journal moves table's traffic.
func journalAffects(j *binlogdatapb.Journal, table string) bool {
	if j == nil {
		return true
	}
	if j.MigrationType == binlogdatapb.MigrationType_TABLES {
		return slices.Contains(j.Tables, table)
	}
	return true
}

// emptyTransactionPosition returns the position of a COMMIT that came
// without a GTID event: the last position plus the COMMIT's own GTID.
func (d *dispatcher) emptyTransactionPosition(ev *binlogdatapb.VEvent) (replication.Position, error) {
	if ev.EventGtid == "" || d.last.IsZero() {
		return replication.Position{}, vterrors.New(vtrpcpb.Code_INTERNAL, "COMMIT event without a GTID event")
	}
	gtid, err := replication.ParseGTID(d.last.GTIDSet.Flavor(), ev.EventGtid)
	if err != nil {
		return replication.Position{}, vterrors.Wrapf(err, "COMMIT event GTID %q", ev.EventGtid)
	}
	return replication.AppendGTID(d.last, gtid), nil
}
