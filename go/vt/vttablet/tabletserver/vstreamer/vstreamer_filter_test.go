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

package vstreamer

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/constants/sidecar"
	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/binlog"
	"vitess.io/vitess/go/race"
	"vitess.io/vitess/go/vt/dbconfigs"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
)

// tableMapEvent returns a TABLE_MAP event with table id 42 for table
// vttest.<name>.
func tableMapEvent(format mysql.BinlogFormat, name string) mysql.BinlogEvent {
	return dbTableMapEvent(format, "vttest", name)
}

// dbTableMapEvent returns a TABLE_MAP event with table id 42 for table
// <database>.<name>.
func dbTableMapEvent(format mysql.BinlogFormat, database, name string) mysql.BinlogEvent {
	return mysql.NewTableMapEvent(format, mysql.NewFakeBinlogStream(), 42, &mysql.TableMap{
		Flags:     0x8090,
		Database:  database,
		Name:      name,
		Types:     []byte{binlog.TypeLongLong, binlog.TypeVarchar},
		CanBeNull: mysql.NewServerBitmap(2),
		Metadata:  []uint16{0, 384},
	})
}

// skippedTableMapEvent returns a TABLE_MAP event for table vttest.orders.
func skippedTableMapEvent() (mysql.BinlogEvent, mysql.BinlogFormat) {
	format := mysql.NewMySQL56BinlogFormat()
	return tableMapEvent(format, "orders"), format
}

// newFilterTestVStreamer returns a vstreamer for database vttest, with just
// enough state for parseEvent to handle a TABLE_MAP event.
func newFilterTestVStreamer(format mysql.BinlogFormat, rules []*binlogdatapb.Rule) *vstreamer {
	return &vstreamer{
		cp:            dbconfigs.New(&mysql.ConnParams{DbName: "vttest"}),
		filter:        &binlogdatapb.Filter{Rules: rules},
		plans:         make(map[uint64]*streamerPlan),
		skippedTables: make(map[uint64]skippedTable),
		format:        format,
	}
}

// TestParseEventTableMapIDReuse checks that a table id that moves to another
// table, as can happen when mysqld restarts without the vstreamer noticing,
// is planned again: a TABLE_MAP event of a table that the stream skips must
// not hide a streamed table that later gets the same id, and a streamed
// table's plan must not be reused for a table of the same name in another
// database. All events use table id 42; the last one is for the streamed
// table vttest.customer, and it must produce its FIELD event.
func TestParseEventTableMapIDReuse(t *testing.T) {
	format := mysql.NewMySQL56BinlogFormat()
	type table struct{ database, name string }
	customer := table{"vttest", "customer"}
	testCases := []struct {
		name   string
		before []table
	}{
		{"table not in filter", []table{{"vttest", "orders"}}},
		{"table in another database", []table{{"otherdb", "orders"}}},
		{"internal table", []table{{"vttest", "_vt_hld_6ace8bcef73211ea87e9f875a4d24e90_20200915120410_"}}},
		{"streamed table, then table not in filter", []table{customer, {"vttest", "orders"}}},
		{"streamed table, then table in another database", []table{customer, {"otherdb", "orders"}}},
		{"streamed table, then same table name in another database", []table{customer, {"otherdb", "customer"}}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			vs := newFilterTestVStreamer(format, []*binlogdatapb.Rule{{Match: "/^customer$/"}})
			vs.ctx = t.Context()
			vs.se = engine.se
			vs.vse = engine
			// The test schema has no table customer: build its plan from the event.
			vs.filter.FieldEventMode = binlogdatapb.Filter_BEST_EFFORT

			for i, tbl := range tc.before {
				vevents, err := vs.parseEvent(dbTableMapEvent(format, tbl.database, tbl.name), nil)
				require.NoError(t, err)
				if tbl == customer {
					require.Lenf(t, vevents, 1, "event %d", i)
				} else {
					require.Emptyf(t, vevents, "event %d", i)
				}
			}

			vevents, err := vs.parseEvent(dbTableMapEvent(format, customer.database, customer.name), nil)
			require.NoError(t, err)
			require.Len(t, vevents, 1)
			require.Equal(t, binlogdatapb.VEventType_FIELD, vevents[0].Type)
			assert.Equal(t, "customer", vevents[0].FieldEvent.TableName)
		})
	}
}

// TestParseEventTableMapSidecarKeyspace checks that when the stream's
// database is the sidecar database, a repeated TABLE_MAP event of a streamed
// table reuses its plan instead of building it, and sending its FIELD event,
// again.
func TestParseEventTableMapSidecarKeyspace(t *testing.T) {
	format := mysql.NewMySQL56BinlogFormat()
	vs := newFilterTestVStreamer(format, []*binlogdatapb.Rule{{Match: "/^customer$/"}})
	vs.cp = dbconfigs.New(&mysql.ConnParams{DbName: sidecar.GetName()})
	vs.ctx = t.Context()
	vs.se = engine.se
	vs.vse = engine
	vs.filter.FieldEventMode = binlogdatapb.Filter_BEST_EFFORT

	ev := dbTableMapEvent(format, sidecar.GetName(), "customer")
	vevents, err := vs.parseEvent(ev, nil)
	require.NoError(t, err)
	require.Len(t, vevents, 1)
	plan := vs.plans[42]
	require.NotNil(t, plan)

	vevents, err = vs.parseEvent(ev, nil)
	require.NoError(t, err)
	assert.Empty(t, vevents)
	assert.Same(t, plan, vs.plans[42])
}

// TestParseEventTableMapNotInFilterAllocs checks that a TABLE_MAP event of a
// table that regexp rules skip costs no more allocations than one that a
// table-name rule skips: the stream must not compile the rules' regexps again
// for every such event.
func TestParseEventTableMapNotInFilterAllocs(t *testing.T) {
	if race.Enabled {
		t.Skip("allocation counts differ under the race detector")
	}
	ev, format := skippedTableMapEvent()
	allocs := func(rules []*binlogdatapb.Rule) float64 {
		vs := newFilterTestVStreamer(format, rules)
		vevents, err := vs.parseEvent(ev, nil)
		require.NoError(t, err)
		require.Empty(t, vevents)
		return testing.AllocsPerRun(100, func() {
			if _, err := vs.parseEvent(ev, nil); err != nil {
				t.Fatal(err)
			}
		})
	}
	nameAllocs := allocs([]*binlogdatapb.Rule{{Match: "customer"}})
	for _, rules := range [][]*binlogdatapb.Rule{
		{{Match: "/^customer$/"}},
		{{Match: "/^customer$/"}, {Match: "/^product_[0-9]+$/"}, {Match: "/^corder/"}},
	} {
		assert.LessOrEqualf(t, allocs(rules), nameAllocs, "rules %v", rules)
	}
}

// BenchmarkParseEventTableMapNotInFilter measures parsing a TABLE_MAP event
// for a table that the stream's filter does not include. A filtered stream
// sees one such event for every row event of a table it skips.
func BenchmarkParseEventTableMapNotInFilter(b *testing.B) {
	cases := []struct {
		name  string
		rules []*binlogdatapb.Rule
	}{
		{"one regexp rule", []*binlogdatapb.Rule{{Match: "/^customer$/"}}},
		{"three regexp rules", []*binlogdatapb.Rule{{Match: "/^customer$/"}, {Match: "/^product_[0-9]+$/"}, {Match: "/^corder/"}}},
		{"one table name rule", []*binlogdatapb.Rule{{Match: "customer"}}},
	}
	ev, format := skippedTableMapEvent()
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			vs := newFilterTestVStreamer(format, tc.rules)
			vevents, err := vs.parseEvent(ev, nil)
			require.NoError(b, err)
			require.Empty(b, vevents)
			b.ReportAllocs()
			for b.Loop() {
				if _, err := vs.parseEvent(ev, nil); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
