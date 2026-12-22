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
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/common/version"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"vitess.io/vitess/go/bytes2"
	"vitess.io/vitess/go/mysql"
	mysqlbinlog "vitess.io/vitess/go/mysql/binlog"
	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/mysql/fakesqldb"
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/vt/dbconfigs"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/schema"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/tabletenv"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/throttlerapp"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/vstreamer/testenv"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

type testcase struct {
	input  any
	output [][]string
}

func checkIfOptionIsSupported(t *testing.T, variable string) bool {
	qr, err := env.Mysqld.FetchSuperQuery(t.Context(), fmt.Sprintf("show variables like '%s'", variable))
	require.NoError(t, err)
	require.NotNil(t, qr)
	return len(qr.Rows) == 1
}

// TestPlayerNoBlob sets up a new environment with mysql running with
// binlog_row_image as noblob. It confirms that the VEvents created are
// correct: that they don't contain the missing columns and that the
// DataColumns bitmap is sent.
func TestNoBlob(t *testing.T) {
	replaceEngine(t, "noblob")

	ts := &TestSpec{
		t: t,
		ddls: []string{
			// t1 has a blob column and a primary key. The blob column will not be in update row events.
			"create table t1(id int, blb blob, val varchar(4), primary key(id))",
			// t2 has a text column and no primary key. The text column will be in update row events.
			"create table t2(id int, txt text, val varchar(4), unique key(id, val))",
			// t3 has a text column and a primary key. The text column will not be in update row events.
			"create table t3(id int, txt text, val varchar(4), primary key(id))",
			// t4 has a blob column and a primary key, along with a generated virtual column. The blob
			// column will not be in update row events.
			"create table t4(id int, cOl varbinary(8) generated always as (concat(val, 'tsty')) virtual, blb blob, val varbinary(4), primary key(id))",
		},
		options: &TestSpecOptions{
			noblob: true,
		},
	}
	defer ts.Close()
	ts.Init()

	insertGeneratedFE := &TestFieldEvent{
		table: "t4",
		db:    testenv.DBName,
		cols: []*TestColumn{
			{name: "id", dataType: "INT32", colType: "int(11)", len: 11, collationID: 63},
			{name: "cOl", dataType: "VARBINARY", colType: "varbinary(8)", len: 8, collationID: 63},
			{name: "blb", dataType: "BLOB", colType: "blob", len: 65535, collationID: 63},
			{name: "val", dataType: "VARBINARY", colType: "varbinary(4)", len: 4, collationID: 63},
		},
	}

	ts.tests = [][]*TestQuery{{
		{"begin", nil},
		{"insert into t1 values (1, 'blob1', 'aaa')", nil},
		{"update t1 set val = 'bbb'", nil},
		{"commit", nil},
	}, {
		{"begin", nil},
		{"insert into t2 values (1, 'text1', 'aaa')", nil},
		{"update t2 set val = 'bbb'", nil},
		{"commit", nil},
	}, {
		{"begin", nil},
		{"insert into t3 values (1, 'text1', 'aaa')", nil},
		{"update t3 set val = 'bbb'", nil},
		{"commit", nil},
	}, {
		{"begin", nil},
		{"insert into t4 (id, blb, val) values (1, 'text1', 'aaa')", []TestRowEvent{
			{event: insertGeneratedFE.String()},
			{spec: &TestRowEventSpec{table: "t4", changes: []TestRowChange{{after: []string{"1", "aaatsty", "text1", "aaa"}}}}},
		}},
		{"update t4 set val = 'bbb'", []TestRowEvent{
			// The blob column is not in the update row event's before or after image.
			{spec: &TestRowEventSpec{table: "t4", changes: []TestRowChange{{
				beforeRaw: &querypb.Row{
					Lengths: []int64{1, 7, -1, 3}, // -1 for the 3rd column / blob field, as it's not present
					Values:  []byte("1aaatstyaaa"),
				},
				afterRaw: &querypb.Row{
					Lengths: []int64{1, 7, -1, 3}, // -1 for the 3rd column / blob field, as it's not present
					Values:  []byte("1bbbtstybbb"),
				},
				dataColumnsRaw: &binlogdatapb.RowChange_Bitmap{
					Count: 4,
					Cols:  []byte{0x0b}, // Columns bitmap of 00001011 as the third column/bit position representing the blob column has no data
				},
				beforeDataColumnsRaw: &binlogdatapb.RowChange_Bitmap{
					Count: 4,
					Cols:  []byte{0x0b}, // The blob column is also absent from the before image, which is signaled the same way
				},
				afterDataColumnsRaw: &binlogdatapb.RowChange_Bitmap{
					Count: 4,
					Cols:  []byte{0x0b}, // The projected after image bitmap is the same as DataColumns for a "select *" filter
				},
			}}}},
		}},
		{"commit", nil},
	}, {
		{"begin", nil},
		{"delete from t1 where id = 1", []TestRowEvent{
			// A delete only has a before image; the blob column is absent from it and the
			// BeforeDataColumns bitmap says so.
			{spec: &TestRowEventSpec{table: "t1", changes: []TestRowChange{{
				beforeRaw: &querypb.Row{
					Lengths: []int64{1, -1, 3}, // -1 for the 2nd column / blob field, as it's not present
					Values:  []byte("1bbb"),
				},
				beforeDataColumnsRaw: &binlogdatapb.RowChange_Bitmap{
					Count: 3,
					Cols:  []byte{0x05}, // Columns bitmap of 00000101 as the second column/bit position representing the blob column has no data
				},
			}}}},
		}},
		{"commit", nil},
	}}
	ts.Run()

	// The BeforeDataColumns and AfterDataColumns bitmaps describe the columns as
	// emitted by the stream, so when the filter reorders or drops columns they are
	// projected along with the values. The existing DataColumns bitmap is
	// intentionally left in the source table's column order for compatibility
	// with existing consumers.
	// t5 reorders the columns and keeps the blob; t6 drops the blob altogether.
	tsp := &TestSpec{
		t: t,
		ddls: []string{
			"create table t5(id int, blb blob, val varbinary(4), primary key(id))",
			"create table t6(id int, blb blob, val varbinary(4), primary key(id))",
		},
		options: &TestSpecOptions{
			noblob: true,
			filter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{
					{Match: "t5", Filter: "select blb, id, val from t5"},
					{Match: "t6", Filter: "select val, id from t6"},
				},
			},
			customFieldEvents: true,
		},
	}
	defer tsp.Close()
	tsp.Init()

	reorderedFE := &TestFieldEvent{
		table: "t5",
		db:    testenv.DBName,
		cols: []*TestColumn{
			{name: "blb", dataType: "BLOB", colType: "blob", len: 65535, collationID: 63},
			{name: "id", dataType: "INT32", colType: "int(11)", len: 11, collationID: 63},
			{name: "val", dataType: "VARBINARY", colType: "varbinary(4)", len: 4, collationID: 63},
		},
	}
	subsetFE := &TestFieldEvent{
		table: "t6",
		db:    testenv.DBName,
		cols: []*TestColumn{
			{name: "val", dataType: "VARBINARY", colType: "varbinary(4)", len: 4, collationID: 63},
			{name: "id", dataType: "INT32", colType: "int(11)", len: 11, collationID: 63},
		},
	}
	// The legacy after image bitmap is in the source table's (id, blb, val) order
	// for both tables: only the blob is absent, i.e. 00000101.
	afterBitmap := &binlogdatapb.RowChange_Bitmap{Count: 3, Cols: []byte{0x05}}
	// The before and projected after image bitmaps follow the emitted columns. In
	// the emitted (blb, id, val) order only the blob is absent: 00000110.
	reorderedBitmap := &binlogdatapb.RowChange_Bitmap{Count: 3, Cols: []byte{0x06}}
	// The omitted blob is not part of the emitted (val, id) columns, so both bits are set.
	subsetBitmap := &binlogdatapb.RowChange_Bitmap{Count: 2, Cols: []byte{0x03}}

	tsp.tests = [][]*TestQuery{{
		{"begin", nil},
		{"insert into t5 values (1, 'blob1', 'aaa')", []TestRowEvent{
			{event: reorderedFE.String()},
			{spec: &TestRowEventSpec{table: "t5", changes: []TestRowChange{{after: []string{"blob1", "1", "aaa"}}}}},
		}},
		{"update t5 set val = 'bbb'", []TestRowEvent{
			{spec: &TestRowEventSpec{table: "t5", changes: []TestRowChange{{
				beforeRaw:            &querypb.Row{Lengths: []int64{-1, 1, 3}, Values: []byte("1aaa")},
				afterRaw:             &querypb.Row{Lengths: []int64{-1, 1, 3}, Values: []byte("1bbb")},
				dataColumnsRaw:       afterBitmap,
				beforeDataColumnsRaw: reorderedBitmap,
				afterDataColumnsRaw:  reorderedBitmap,
			}}}},
		}},
		{"delete from t5 where id = 1", []TestRowEvent{
			{spec: &TestRowEventSpec{table: "t5", changes: []TestRowChange{{
				beforeRaw:            &querypb.Row{Lengths: []int64{-1, 1, 3}, Values: []byte("1bbb")},
				beforeDataColumnsRaw: reorderedBitmap,
			}}}},
		}},
		{"commit", nil},
	}, {
		{"begin", nil},
		{"insert into t6 values (1, 'blob1', 'aaa')", []TestRowEvent{
			{event: subsetFE.String()},
			{spec: &TestRowEventSpec{table: "t6", changes: []TestRowChange{{after: []string{"aaa", "1"}}}}},
		}},
		{"update t6 set val = 'bbb'", []TestRowEvent{
			{spec: &TestRowEventSpec{table: "t6", changes: []TestRowChange{{
				before:               []string{"aaa", "1"},
				after:                []string{"bbb", "1"},
				dataColumnsRaw:       afterBitmap,
				beforeDataColumnsRaw: subsetBitmap,
				afterDataColumnsRaw:  subsetBitmap,
			}}}},
		}},
		{"delete from t6 where id = 1", []TestRowEvent{
			{spec: &TestRowEventSpec{table: "t6", changes: []TestRowChange{{
				before:               []string{"bbb", "1"},
				beforeDataColumnsRaw: subsetBitmap,
			}}}},
		}},
		{"commit", nil},
	}}
	tsp.Run()

	// An UPDATE whose row moves into the target key range is delivered with
	// only its after image, which the consumer applies as an INSERT. Under
	// NOBLOB that image omits the unchanged blob and, unlike a real INSERT
	// where an omitted column took its default, the target has no row to keep
	// the value from. The stream fails closed. When the blob changed too the
	// image is full and the row is delivered.
	// 1, 2, 3 and 5 hash into -80; 4 and 6 into 80-.
	execStatements(t, []string{
		"create table t7(id1 int, id2 int, blb blob, val varbinary(4), primary key(id1))",
	})
	defer execStatements(t, []string{"drop table t7"})
	keyrangeFilter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "t7",
			Filter: "select id1, blb, val from t7 where in_keyrange(id1, 'hash', '-80')",
		}},
	}

	pos := primaryPosition(t)
	execStatements(t, []string{
		"insert into t7 values (4, 1, 'blob1', 'aaa')", // 80-, filtered out
		"update t7 set id1 = 3 where id1 = 4",          // moves into -80, blob unchanged and omitted
	})
	ch := make(chan []*binlogdatapb.VEvent)
	go func() {
		for range ch {
		}
	}()
	// Without the check the stream would simply deliver the event and keep
	// running; bound it so a regression fails instead of hanging.
	streamCtx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	err := vstream(streamCtx, t, pos, nil, keyrangeFilter, ch, false)
	close(ch)
	require.ErrorContains(t, err, "a row moving into the target key range has a partial after image from which column blb cannot be reconstructed")
	require.Equal(t, vtrpcpb.Code_FAILED_PRECONDITION, vterrors.Code(err))

	// The same move is fine when the filter does not select the omitted blob:
	// every emitted value is present.
	projectedFE := &TestFieldEvent{
		table: "t9",
		db:    testenv.DBName,
		cols: []*TestColumn{
			{name: "id1", dataType: "INT32", colType: "int(11)", len: 11, collationID: 63},
			{name: "val", dataType: "VARBINARY", colType: "varbinary(4)", len: 4, collationID: 63},
		},
	}
	tsu := &TestSpec{
		t: t,
		ddls: []string{
			"create table t9(id1 int, id2 int, blb blob, val varbinary(4), primary key(id1))",
		},
		options: &TestSpecOptions{
			noblob: true,
			filter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{
					Match:  "t9",
					Filter: "select id1, val from t9 where in_keyrange(id1, 'hash', '-80')",
				}},
			},
			customFieldEvents: true,
		},
	}
	defer tsu.Close()
	tsu.Init()
	tsu.tests = [][]*TestQuery{{
		{"begin", nil},
		{"insert into t9 values (6, 1, 'blob1', 'aaa')", noEvents}, // 80-
		{"update t9 set id1 = 5 where id1 = 6", []TestRowEvent{ // moves into -80, blob omitted but not selected
			{event: projectedFE.String()},
			{spec: &TestRowEventSpec{table: "t9", changes: []TestRowChange{{
				after: []string{"5", "aaa"},
				// The image is still partial: the legacy bitmap is in source order
				// (id1, id2, blb, val) with the blob absent, the projected one
				// covers the emitted (id1, val), both present.
				dataColumnsRaw:      &binlogdatapb.RowChange_Bitmap{Count: 4, Cols: []byte{0x0b}},
				afterDataColumnsRaw: &binlogdatapb.RowChange_Bitmap{Count: 2, Cols: []byte{0x03}},
			}}}},
		}},
		{"commit", nil},
	}}
	tsu.Run()

	movedFE := &TestFieldEvent{
		table: "t8",
		db:    testenv.DBName,
		cols: []*TestColumn{
			{name: "id1", dataType: "INT32", colType: "int(11)", len: 11, collationID: 63},
			{name: "blb", dataType: "BLOB", colType: "blob", len: 65535, collationID: 63},
			{name: "val", dataType: "VARBINARY", colType: "varbinary(4)", len: 4, collationID: 63},
		},
	}
	tsm := &TestSpec{
		t: t,
		ddls: []string{
			"create table t8(id1 int, id2 int, blb blob, val varbinary(4), primary key(id1))",
		},
		options: &TestSpecOptions{
			noblob: true,
			filter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{
					Match:  "t8",
					Filter: "select id1, blb, val from t8 where in_keyrange(id1, 'hash', '-80')",
				}},
			},
			customFieldEvents: true,
		},
	}
	defer tsm.Close()
	tsm.Init()
	tsm.tests = [][]*TestQuery{{
		{"begin", nil},
		{"insert into t8 values (6, 1, 'blob1', 'aaa')", noEvents}, // 80-
		{"update t8 set id1 = 5, blb = 'blob2' where id1 = 6", []TestRowEvent{ // moves into -80 with a full image
			{event: movedFE.String()},
			{spec: &TestRowEventSpec{table: "t8", changes: []TestRowChange{{after: []string{"5", "blob2", "aaa"}}}}},
		}},
		{"commit", nil},
	}}
	tsm.Run()
}

// TestSetAndEnum confirms that the events for set and enum columns are correct.
func TestSetAndEnum(t *testing.T) {
	ts := &TestSpec{
		t: t,
		ddls: []string{
			"create table t1(id int, val binary(4), color set('red','green','blue','black','white','pink','purple','yellow','brown'), size enum('S','M','L'), primary key(id))",
			"create table t2(id int, val binary(4), color set('red','green','blue','black','white','pink','purple','yellow','brown','eggshell','mint','tan','fuschia','teal','babyblue','grey','bulletgrey') collate utf8mb4_bin, size enum('S','M','L') collate utf8mb4_bin, primary key(id)) charset=utf8mb4",
		},
	}
	defer ts.Close()
	ts.Init()
	ts.tests = [][]*TestQuery{
		{
			{"begin", nil},
			{"insert into t1 values (1, 'aaa', 'red,blue', 'S')", nil},
			{"insert into t1 values (2, 'bbb', 'green,pink,purple,yellow,brown', 'M')", nil},
			{"insert into t1 values (3, 'ccc', 'red,green,blue', 'L')", nil},
			{"commit", nil},
		},
		{
			{"begin", nil},
			{"insert into t2 values (1, 'xxx', 'red,blue,black,grey', 'S')", nil},
			{"insert into t2 values (2, 'yyy', 'green,black,pink,purple,yellow,brown,mint,tan,bulletgrey', 'M')", nil},
			{"insert into t2 values (3, 'zzz', 'red,green,blue', 'L')", nil},
			{"commit", nil},
		},
		{
			{"begin", nil},
			// This query fails with the following error when SQL mode includes STRICT:
			// failed: Data truncated for column 'size' at row 1 (errno 1265) (sqlstate 01000) during query: insert into t2 values (4, 'lll', '', '')
			{"set @@session.sql_mode = ''", nil},
			{"insert into t2 values (4, 'lll', '', '')", nil},
			{"insert into t2 values (5, 'mmm', 'invalid', 'invalid,invalid,mint,invalid')", []TestRowEvent{
				{spec: &TestRowEventSpec{table: "t2", changes: []TestRowChange{{after: []string{"5", "mmm", "\x00", ""}}}}},
			}},
			{"insert into t2 values (6, 'nnn', NULL, NULL)", nil},
			{"commit", nil},
		},
	}
	ts.Run()
}

// TestCellValuePadding tests that the events are correctly padded for binary columns.
func TestCellValuePadding(t *testing.T) {
	ts := &TestSpec{
		t: t,
		ddls: []string{
			"create table t1(id int, val binary(4), primary key(val))",
			"create table t2(id int, val char(4), primary key(val))",
			"create table t3(id int, val char(4) collate utf8mb4_bin, primary key(val))",
		},
	}
	defer ts.Close()
	ts.Init()
	ts.tests = [][]*TestQuery{{
		{"begin", nil},
		{"insert into t1 values (1, 'aaa\000')", nil},
		{"insert into t1 values (2, 'bbb\000')", nil},
		{"update t1 set id = 11 where val = 'aaa\000'", []TestRowEvent{
			{spec: &TestRowEventSpec{table: "t1", changes: []TestRowChange{{before: []string{"1", "aaa\x00"}, after: []string{"11", "aaa\x00"}}}}},
		}},
		{"insert into t2 values (1, 'aaa')", nil},
		{"insert into t2 values (2, 'bbb')", nil},
		{"update t2 set id = 11 where val = 'aaa'", []TestRowEvent{
			{spec: &TestRowEventSpec{table: "t2", changes: []TestRowChange{{before: []string{"1", "aaa"}, after: []string{"11", "aaa"}}}}},
		}},
		{"insert into t3 values (1, 'aaa')", nil},
		{"insert into t3 values (2, 'bb')", nil},
		{"update t3 set id = 11 where val = 'aaa'", []TestRowEvent{
			{spec: &TestRowEventSpec{table: "t3", changes: []TestRowChange{{before: []string{"1", "aaa"}, after: []string{"11", "aaa"}}}}},
		}},
		{"commit", nil},
	}}
	ts.Run()
}

// TestColumnCollationHandling confirms that we handle column collations
// properly in vstreams now that we parse any optional collation ID values
// in binlog_row_metadata AND we query mysqld for the collation when possible.
func TestColumnCollationHandling(t *testing.T) {
	extraCollation := "utf8mb4_ja_0900_as_cs"           // Test 2 byte collation ID handling
	if strings.HasPrefix(testenv.MySQLVersion, "5.7") { // 5.7 does not support 2 byte collation IDs
		extraCollation = "utf8mb4_croatian_ci"
	}
	ts := &TestSpec{
		t: t,
		ddls: []string{
			fmt.Sprintf("create table t1(id int, txt text, val char(4) collate utf8mb4_bin, id2 int, val2 varchar(64) collate utf8mb4_general_ci, valvb varbinary(128), val3 varchar(255) collate %s, primary key(val))", extraCollation),
		},
	}
	defer ts.Close()
	ts.Init()
	ts.tests = [][]*TestQuery{{
		{"begin", nil},
		{"insert into t1 values (1, 'aaa', 'aaa', 1, 'aaa', 'aaa', 'aaa')", nil},
		{"insert into t1 values (2, 'bb', 'bb', 1, 'bb', 'bb', 'bb')", nil},
		{"update t1 set id = 11 where val = 'aaa'", []TestRowEvent{
			{spec: &TestRowEventSpec{table: "t1", changes: []TestRowChange{{before: []string{"1", "aaa", "aaa", "1", "aaa", "aaa", "aaa"}, after: []string{"11", "aaa", "aaa", "1", "aaa", "aaa", "aaa"}}}}},
		}},
		{"commit", nil},
	}}
	ts.Run()
}

// This test is not ported to the new test framework because it only runs on old deprecated versions of MySQL.
// We leave the test for older flavors until we EOL them.
func TestSetStatement(t *testing.T) {
	if !checkIfOptionIsSupported(t, "log_builtin_as_identified_by_password") {
		// the combination of setting this option and support for "set password" only works on a few flavors
		log.Info("Cannot test SetStatement on this flavor")
		return
	}

	execStatements(t, []string{
		"create table t1(id int, val varbinary(128), primary key(id))",
	})
	defer execStatements(t, []string{
		"drop table t1",
	})
	queries := []string{
		"begin",
		"insert into t1 values (1, 'aaa')",
		"commit",
		"set global log_builtin_as_identified_by_password=1",
		"SET PASSWORD FOR 'vt_appdebug'@'localhost'='*AA17DA66C7C714557F5485E84BCAFF2C209F2F53'", // select password('vtappdebug_password');
	}
	testcases := []testcase{{
		input: queries,
		output: [][]string{{
			`begin`,
			`type:FIELD field_event:{table_name:"t1" fields:{name:"id" type:INT32 table:"t1" org_table:"t1" database:"vttest" org_name:"id" column_length:11 charset:63 column_type:"int(11)"} fields:{name:"val" type:VARBINARY table:"t1" org_table:"t1" database:"vttest" org_name:"val" column_length:128 charset:63 column_type:"varbinary(128)"}}`,
			`type:ROW row_event:{table_name:"t1" row_changes:{after:{lengths:1 lengths:3 values:"1aaa"}}}`,
			`gtid`,
			`commit`,
		}, {
			`gtid`,
			`other`,
		}},
	}}
	runCases(t, nil, testcases, "current", nil)
}

// TestSetForeignKeyCheck confirms that the binlog RowEvent flags are set correctly when foreign_key_checks are on and off.
func TestSetForeignKeyCheck(t *testing.T) {
	testRowEventFlags = true
	defer func() { testRowEventFlags = false }()

	ts := &TestSpec{
		t: t,
		ddls: []string{
			"create table t1(id int, val binary(4), primary key(id))",
		},
	}
	defer ts.Close()
	ts.Init()
	ts.tests = [][]*TestQuery{{
		{"begin", nil},
		{"insert into t1 values (1, 'aaa')", []TestRowEvent{{flags: 1}}},
		{"set @@session.foreign_key_checks=1", noEvents},
		{"insert into t1 values (2, 'bbb')", []TestRowEvent{{flags: 1}}},
		{"set @@session.foreign_key_checks=0", noEvents},
		{"insert into t1 values (3, 'ccc')", []TestRowEvent{{flags: 3}}},
		{"commit", nil},
	}}
	ts.Run()
}

func TestStmtComment(t *testing.T) {
	ts := &TestSpec{
		t: t,
		ddls: []string{
			"create table t1(id int, val varbinary(128), primary key(id))",
		},
		options: nil,
	}
	defer ts.Close()

	ts.Init()

	ts.tests = [][]*TestQuery{{
		{"begin", nil},
		{"insert into t1 values (1, 'aaa')", nil},
		{"commit", nil},
		{
			"/*!40000 ALTER TABLE `t1` DISABLE KEYS */", []TestRowEvent{
				{restart: true, event: "gtid"},
				{event: "other"},
			},
		},
	}}
	ts.Run()
}

func TestVersion(t *testing.T) {
	oldEngine := engine
	defer func() {
		engine = oldEngine
	}()

	ctx := t.Context()
	err := env.SchemaEngine.EnableHistorian(true)
	require.NoError(t, err)
	defer env.SchemaEngine.EnableHistorian(false)

	engine = NewEngine(engine.env, env.SrvTopo, env.SchemaEngine, nil, env.Cells[0])
	engine.InitDBConfig(env.KeyspaceName, env.ShardName)
	engine.Open()
	defer engine.Close()

	execStatements(t, []string{
		"create database if not exists _vt",
		"create table if not exists _vt.schema_version(id int, pos longblob, time_updated bigint(20), ddl varchar(10000), schemax blob, primary key(id))",
	})
	defer execStatements(t, []string{
		"drop table _vt.schema_version",
	})
	dbSchema := &binlogdatapb.MinimalSchema{
		Tables: []*binlogdatapb.MinimalTable{{
			Name: "t1",
		}},
	}
	blob, _ := dbSchema.MarshalVT()
	gtid := "MariaDB/0-41983-20"
	// We serialize a blob here, encodeString is for strings only
	// and should not be used for binary data.
	blobVal := sqltypes.MakeTrusted(sqltypes.VarBinary, blob)
	buf := bytes2.Buffer{}
	blobVal.EncodeSQLBytes2(&buf)

	testcases := []testcase{{
		input: []string{
			fmt.Sprintf("insert into _vt.schema_version values(1, '%s', 123, 'create table t1', %v)", gtid, buf.String()),
		},
		// External table events don't get sent.
		output: [][]string{{
			`begin`,
			`type:VERSION`,
		}, {
			`gtid`,
			`commit`,
		}},
	}}
	runCases(t, nil, testcases, "", nil)
	mt, err := env.SchemaEngine.GetTableForPos(ctx, sqlparser.NewIdentifierCS("t1"), gtid)
	require.NoError(t, err)
	assert.True(t, proto.Equal(mt, dbSchema.Tables[0]))

	// With SkipEmptyTransactions, the rest of a transaction that was sent in
	// part with its VERSION event is sent too, though it has no rows, and is
	// not dropped for the next transaction.
	execStatement(t, "create table version_rows(id int, primary key(id))")
	defer execStatement(t, "drop table version_rows")
	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	batches := make(chan []binlogdatapb.VEventType, 10)
	pos := primaryPosition(t)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	wg.Go(func() {
		options := &binlogdatapb.VStreamOptions{SkipEmptyTransactions: true}
		filter := &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: "/.*/"}}}
		_ = engine.Stream(streamCtx, pos, nil, filter, throttlerapp.VStreamerName, func(evs []*binlogdatapb.VEvent) error {
			var batch []binlogdatapb.VEventType
			for _, ev := range evs {
				if ev.Type != binlogdatapb.VEventType_HEARTBEAT {
					batch = append(batch, ev.Type)
				}
			}
			if len(batch) > 0 {
				select {
				case batches <- batch:
				case <-streamCtx.Done():
				}
			}
			return nil
		}, options)
	})
	execStatements(t, []string{
		"insert into version_rows values (1)",
		fmt.Sprintf("insert into _vt.schema_version values(2, '%s', 123, 'create table t1', %v)", gtid, buf.String()),
		"insert into version_rows values (2)",
	})
	var got [][]binlogdatapb.VEventType
	for len(got) < 4 {
		select {
		case batch := <-batches:
			got = append(got, batch)
		case <-time.After(30 * time.Second):
			require.Failf(t, "timeout", "got %v", got)
		}
	}
	rows := []binlogdatapb.VEventType{
		binlogdatapb.VEventType_BEGIN, binlogdatapb.VEventType_FIELD, binlogdatapb.VEventType_ROW,
		binlogdatapb.VEventType_GTID, binlogdatapb.VEventType_COMMIT,
	}
	assert.Equal(t, [][]binlogdatapb.VEventType{
		rows,
		{binlogdatapb.VEventType_BEGIN, binlogdatapb.VEventType_VERSION},
		{binlogdatapb.VEventType_GTID, binlogdatapb.VEventType_COMMIT},
		slices.Delete(slices.Clone(rows), 1, 2),
	}, got)
}

func TestHistorianStartupRefreshOnNewStream(t *testing.T) {
	ctx := t.Context()
	require.NoError(t, env.SchemaEngine.EnableHistorian(false))
	require.NoError(t, createSchemaVersionTable(t))
	isolateSchemaVersionTable(t)
	require.NoError(t, env.SchemaEngine.EnableHistorian(true))
	t.Cleanup(func() {
		require.NoError(t, env.SchemaEngine.EnableHistorian(false))
	})

	schema1 := makeHistorianMinimalTable("t1", []string{"id1"})
	schema2 := makeHistorianMinimalTable("t1", []string{"id1", "id2"})

	gtid1 := primaryPosition(t)
	require.NoError(t, insertSchemaVersionRow(t, 910001, gtid1, "create table t1(id1 int, primary key(id1))", 123, schema1))
	require.NoError(t, env.SchemaEngine.RegisterVersionEvent())

	gtid2 := primaryPosition(t)
	require.NoError(t, insertSchemaVersionRow(t, 910002, gtid2, "alter table t1 add column id2 int", 124, schema2))
	gtidAfterNewest := primaryPosition(t)

	mt, err := env.SchemaEngine.GetTableForPos(ctx, sqlparser.NewIdentifierCS("t1"), gtidAfterNewest)
	require.NoError(t, err)
	require.Truef(t, proto.Equal(mt, schema1), "pre-stream schema = %v, want %v", mt, schema1)

	streamCtx, cancel := context.WithCancel(t.Context())
	wg, ch := startStream(streamCtx, t, nil, "current", nil)
	t.Cleanup(func() {
		cancel()
		wg.Wait()
		_, ok := <-ch
		require.False(t, ok)
	})

	expectLog(streamCtx, t, "current pos", ch, [][]string{{"gtid", "type:OTHER"}})

	mt, err = env.SchemaEngine.GetTableForPos(ctx, sqlparser.NewIdentifierCS("t1"), gtidAfterNewest)
	require.NoError(t, err)
	require.Truef(t, proto.Equal(mt, schema2), "post-start schema = %v, want %v", mt, schema2)
}

func TestHistorianStartupRefreshFailureStopsStream(t *testing.T) {
	streamEngine, schemaEngine, db := newHistorianStartupRefreshTestEngine(t)
	require.NoError(t, schemaEngine.EnableHistorian(false))
	require.NoError(t, schemaEngine.EnableHistorian(true))
	t.Cleanup(func() {
		require.NoError(t, schemaEngine.EnableHistorian(false))
	})

	schema1 := makeHistorianMinimalTable("t1", []string{"id1"})
	query := "select id, pos, ddl, time_updated, schemax from _vt.schema_version where id > 0 order by id asc"
	db.AddQuery(query, historianSchemaVersionResult(1, "MySQL56/7b04699f-f5e9-11e9-bf88-9cb6d089e1c3:1-10", "create table t1(id1 int)", 123, schema1))
	require.NoError(t, schemaEngine.RegisterVersionEvent())

	db.RejectQueryPattern("select id, pos, ddl, time_updated, schemax from _vt\\.schema_version where id > [0-9]+ order by id asc", "refresh failed")

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	sent := false
	err := streamEngine.Stream(ctx, "current", nil, nil, throttlerapp.VStreamerName, func(_ []*binlogdatapb.VEvent) error {
		sent = true
		return errors.New("unexpected send")
	}, nil)
	require.ErrorContains(t, err, "refresh failed")
	require.False(t, sent)
}

func TestHistorianStartupRefreshCurrentPathRefreshesOnce(t *testing.T) {
	streamEngine, schemaEngine, db := newHistorianStartupRefreshTestEngine(t)
	require.NoError(t, schemaEngine.EnableHistorian(false))
	require.NoError(t, schemaEngine.EnableHistorian(true))
	t.Cleanup(func() {
		require.NoError(t, schemaEngine.EnableHistorian(false))
	})

	schema1 := makeHistorianMinimalTable("t1", []string{"id1"})
	query := "select id, pos, ddl, time_updated, schemax from _vt.schema_version where id > 0 order by id asc"
	db.AddQuery(query, historianSchemaVersionResult(1, "MySQL56/7b04699f-f5e9-11e9-bf88-9cb6d089e1c3:1-10", "create table t1(id1 int)", 123, schema1))
	require.NoError(t, schemaEngine.RegisterVersionEvent())

	refreshQuery := "select id, pos, ddl, time_updated, schemax from _vt.schema_version where id > 1 order by id asc"
	db.AddQuery(refreshQuery, &sqltypes.Result{Fields: historianSchemaVersionResult(1, "", "", 0, schema1).Fields})

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	err := streamEngine.Stream(ctx, "current", nil, nil, throttlerapp.VStreamerName, func(_ []*binlogdatapb.VEvent) error {
		cancel()
		return nil
	}, nil)
	require.NoError(t, err)
	require.Equal(t, 1, db.GetQueryCalledNum(refreshQuery))
}

func TestHistorianStartupRefreshCurrentFailureIncludesCurrentPosition(t *testing.T) {
	streamEngine, schemaEngine, db := newHistorianStartupRefreshTestEngine(t)
	require.NoError(t, schemaEngine.EnableHistorian(false))
	require.NoError(t, schemaEngine.EnableHistorian(true))
	t.Cleanup(func() {
		require.NoError(t, schemaEngine.EnableHistorian(false))
	})

	schema1 := makeHistorianMinimalTable("t1", []string{"id1"})
	query := "select id, pos, ddl, time_updated, schemax from _vt.schema_version where id > 0 order by id asc"
	db.AddQuery(query, historianSchemaVersionResult(1, "MySQL56/7b04699f-f5e9-11e9-bf88-9cb6d089e1c3:1-10", "create table t1(id1 int)", 123, schema1))
	require.NoError(t, schemaEngine.RegisterVersionEvent())

	db.RejectQueryPattern("select id, pos, ddl, time_updated, schemax from _vt\\.schema_version where id > [0-9]+ order by id asc", "refresh failed")

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	err := streamEngine.Stream(ctx, "current", nil, nil, throttlerapp.VStreamerName, func(_ []*binlogdatapb.VEvent) error {
		return errors.New("unexpected send")
	}, nil)
	require.ErrorContains(t, err, "refresh failed")
	require.ErrorContains(t, err, "16b1039f-22b6-11ed-b765-0a43f95f28a3:1-100")
}

func TestHistorianStartupRefreshOuterStreamRefreshesOnce(t *testing.T) {
	streamEngine, schemaEngine, db := newHistorianStartupRefreshTestEngine(t)
	require.NoError(t, schemaEngine.EnableHistorian(false))
	require.NoError(t, schemaEngine.EnableHistorian(true))
	t.Cleanup(func() {
		require.NoError(t, schemaEngine.EnableHistorian(false))
	})

	schema1 := makeHistorianMinimalTable("t1", []string{"id1"})
	query := "select id, pos, ddl, time_updated, schemax from _vt.schema_version where id > 0 order by id asc"
	db.AddQuery(query, historianSchemaVersionResult(1, "MySQL56/7b04699f-f5e9-11e9-bf88-9cb6d089e1c3:1-10", "create table t1(id1 int)", 123, schema1))
	require.NoError(t, schemaEngine.RegisterVersionEvent())

	refreshQuery := "select id, pos, ddl, time_updated, schemax from _vt.schema_version where id > 1 order by id asc"
	db.AddQuery(refreshQuery, &sqltypes.Result{Fields: historianSchemaVersionResult(1, "", "", 0, schema1).Fields})

	startPos := "MySQL56/7b04699f-f5e9-11e9-bf88-9cb6d089e1c3:1-20"
	uvs := newUVStreamer(t.Context(), streamEngine, streamEngine.env.Config().DB.FilteredWithDB(), schemaEngine, startPos, []*binlogdatapb.TableLastPK{getTablePK("t1", 1)}, &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: "t1", Filter: "select * from t1"}}}, nil, throttlerapp.VStreamerName, func(_ []*binlogdatapb.VEvent) error {
		return nil
	}, nil)
	require.NotNil(t, uvs)

	pos, err := replication.DecodePosition(startPos)
	require.NoError(t, err)
	uvs.pos = pos

	catchup, err := uvs.newStartupVStreamer(uvs.ctx, replication.EncodePosition(uvs.pos), "", uvs.send2, "catchup", nil)
	require.NoError(t, err)
	require.NoError(t, catchup.refreshHistorianForStartup(uvs.ctx))
	fastforward, err := uvs.newStartupVStreamer(uvs.ctx, replication.EncodePosition(uvs.pos), "", uvs.send2, "fastforward", nil)
	require.NoError(t, err)
	require.NoError(t, fastforward.refreshHistorianForStartup(uvs.ctx))
	replicate, err := uvs.newStartupVStreamer(uvs.ctx, replication.EncodePosition(uvs.pos), "", uvs.send, "replicate", uvs.options)
	require.NoError(t, err)
	require.NoError(t, replicate.refreshHistorianForStartup(uvs.ctx))

	require.Equal(t, 1, db.GetQueryCalledNum(refreshQuery))
}

// TestSchemaReloadWaitsForDDLCommit checks that the schema tracker saves the schema that a DDL
// produces even when its vstream reads the DDL from the binlog before the DDL commits (#21883).
// MySQL sends a transaction's binlog events to the binlog dump threads once the binlog is
// synced, and semi-sync's AFTER_SYNC wait, with no replica connected, then holds the commit
// until the test switches semi-sync off, once the tracker has reached the DDL. The DDL is an
// Online DDL style cutover: a RENAME that swaps a shadow table, created later, over the
// original.
func TestSchemaReloadWaitsForDDLCommit(t *testing.T) {
	ctx := t.Context()
	if !strings.HasPrefix(primaryPosition(t), replication.Mysql56FlavorID+"/") {
		t.Skip("DDL commit waits require MySQL GTIDs")
	}
	qr, err := env.Mysqld.FetchSuperQuery(ctx,
		"select variable_name from performance_schema.global_variables where variable_name in "+
			"('rpl_semi_sync_source_timeout', 'rpl_semi_sync_master_timeout')")
	require.NoError(t, err)
	// mysqlctl's my.cnf templates for MySQL all load the semi-sync plugins. Fail rather than skip
	// when the source plugin is missing, so that the test can't silently stop running in CI.
	require.NotEmpty(t, qr.Rows, "the semi-sync source plugin is not loaded; "+
		"check the mysqld error log for a plugin load failure")
	semiSync := strings.TrimSuffix(strings.ToLower(qr.Rows[0][0].ToString()), "_timeout")

	require.NoError(t, createSchemaVersionTable(t))
	isolateSchemaVersionTable(t)
	t.Cleanup(func() {
		execStatements(t, []string{
			"drop table if exists hist_vis",
			"drop table if exists hist_vis_new",
			"drop table if exists hist_vis_old",
		})
	})
	// count runs query, which counts rows, and returns the count.
	count := func(c require.TestingT, query string) int64 {
		qr, err := env.Mysqld.FetchSuperQuery(ctx, query)
		require.NoError(c, err)
		rows, err := qr.Rows[0][0].ToInt64()
		require.NoError(c, err)
		return rows
	}
	// waitForCount waits until query, which counts rows, counts more than floor.
	waitForCount := func(query string, floor int64) {
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			assert.Greater(c, count(c, query), floor)
		}, 30*time.Second, 50*time.Millisecond)
	}
	// The schema engine compares create_time in seconds, so the shadow table is created in a
	// later second than the original, and the engine loads both in a later second still.
	waitPastCreateTime := func(table string) {
		waitForCount("select count(*) from information_schema.tables "+
			"where table_schema = database() and table_name = "+encodeString(table)+
			" and create_time < now()", 0)
	}
	execStatements(t, []string{"create table hist_vis(id int, a int, b int, primary key(id))"})
	waitPastCreateTime("hist_vis")
	execStatements(t, []string{"create table hist_vis_new(id int, b int, primary key(id))"})
	waitPastCreateTime("hist_vis_new")
	require.NoError(t, env.SchemaEngine.Reload(ctx))
	require.NoError(t, insertSchemaVersionRow(t, 1, primaryPosition(t),
		"create table hist_vis(id int, a int, b int, primary key(id))", 123,
		makeHistorianMinimalTable("hist_vis", []string{"id", "a", "b"})))

	binlogDumps := "select count(*) from information_schema.processlist " +
		"where command = 'Binlog Dump GTID'"
	binlogDumpsBefore := count(t, binlogDumps)
	tracker := schema.NewTracker(env.TabletEnv, engine, env.SchemaEngine)
	tracker.Enable(true)
	t.Cleanup(func() { tracker.Enable(false) })
	// The tracker resumes from the row above, so once its stream is reading the binlog, it reads
	// the RENAME as soon as the binlog has it.
	waitForCount(binlogDumps, binlogDumpsBefore)

	qr, err = env.Mysqld.FetchSuperQuery(ctx, fmt.Sprintf(
		"select @@global.%[1]s_enabled, @@global.%[1]s_timeout, @@global.%[1]s_wait_point",
		semiSync))
	require.NoError(t, err)
	enabled, timeout := qr.Rows[0][0].ToString(), qr.Rows[0][1].ToString()
	waitPoint := qr.Rows[0][2].ToString()
	t.Cleanup(func() {
		execStatements(t, []string{
			fmt.Sprintf("set global %s_enabled = %s", semiSync, enabled),
			fmt.Sprintf("set global %s_timeout = %s", semiSync, timeout),
			fmt.Sprintf("set global %s_wait_point = %s", semiSync, waitPoint),
		})
	})
	// The timeout outlasts the wait below for the tracker to reach the RENAME, so the RENAME
	// commits only once the test switches semi-sync off, and it bounds the wait for the RENAME
	// to return.
	execStatements(t, []string{
		fmt.Sprintf("set global %s_wait_point = AFTER_SYNC", semiSync),
		fmt.Sprintf("set global %s_timeout = 60000", semiSync),
		fmt.Sprintf("set global %s_enabled = 1", semiSync),
	})

	// Buffered, so that the RENAME's goroutine exits even if the test fails before reading it.
	renamed := make(chan error, 1)
	go func() {
		renamed <- env.Mysqld.ExecuteSuperQuery(ctx,
			"rename table hist_vis to hist_vis_old, hist_vis_new to hist_vis")
	}()
	// The tracker has reached the RENAME once it waits for the RENAME to commit or, without that
	// wait, saves a schema version for it, whose commit semi-sync holds too.
	waitForCount("select count(*) from information_schema.processlist where "+
		"info like 'select wait_for_executed_gtid_set(%' or "+
		"info like 'insert into _vt.schema_version%'", 0)
	require.Empty(t, renamed, "the RENAME committed before the tracker reached it")
	execStatements(t, []string{fmt.Sprintf("set global %s_enabled = 0", semiSync)})
	require.NoError(t, <-renamed)

	waitForCount("select count(*) from _vt.schema_version where id > 1", 0)
	qr, err = env.Mysqld.FetchSuperQuery(ctx,
		"select ddl, schemax from _vt.schema_version where id > 1 order by id limit 1")
	require.NoError(t, err)
	require.Equal(t, "rename table hist_vis to hist_vis_old, hist_vis_new to hist_vis",
		qr.Rows[0][0].ToString())
	blob, err := qr.Rows[0][1].ToBytes()
	require.NoError(t, err)
	sch := &binlogdatapb.MinimalSchema{}
	require.NoError(t, sch.UnmarshalVT(blob))
	var saved []string
	for _, table := range sch.Tables {
		if table.Name != "hist_vis" {
			continue
		}
		for _, field := range table.Fields {
			saved = append(saved, field.Name)
		}
	}
	require.Equal(t, []string{"id", "b"}, saved,
		"the version saved for the RENAME should have the swapped-in table's columns")
}

// createSchemaVersionTable creates _vt.schema_version as the sidecar database defines it, unless
// it exists: TestVersion drops the table, and the schema tracker needs its AUTO_INCREMENT id.
func createSchemaVersionTable(t *testing.T) error {
	t.Helper()
	return env.Mysqld.ExecuteSuperQueryList(t.Context(), []string{
		"create database if not exists _vt",
		"create table if not exists _vt.schema_version(id int not null auto_increment, " +
			"pos longblob not null, time_updated bigint(20) not null, ddl blob default null, " +
			"schemax longblob not null, primary key(id))",
	})
}

func isolateSchemaVersionTable(t *testing.T) {
	t.Helper()
	ctx := context.WithoutCancel(t.Context())
	backupTable := fmt.Sprintf("_vt.schema_version_test_backup_%d", time.Now().UnixNano())
	require.NoError(t, env.Mysqld.ExecuteSuperQueryList(ctx, []string{
		fmt.Sprintf("create table %s like _vt.schema_version", backupTable),
		fmt.Sprintf("insert into %s select * from _vt.schema_version", backupTable),
		"delete from _vt.schema_version",
	}))
	t.Cleanup(func() {
		require.NoError(t, env.Mysqld.ExecuteSuperQuery(ctx, "delete from _vt.schema_version"))
		require.NoError(t, env.Mysqld.ExecuteSuperQuery(ctx, "insert into _vt.schema_version select * from "+backupTable))
		require.NoError(t, env.Mysqld.ExecuteSuperQuery(ctx, "drop table "+backupTable))
	})
}

func insertSchemaVersionRow(t *testing.T, id int, pos, ddl string, timeUpdated int64, table *binlogdatapb.MinimalTable) error {
	t.Helper()
	blob, err := (&binlogdatapb.MinimalSchema{Tables: []*binlogdatapb.MinimalTable{table}}).MarshalVT()
	require.NoError(t, err)
	blobVal := sqltypes.MakeTrusted(sqltypes.VarBinary, blob)
	buf := bytes2.Buffer{}
	blobVal.EncodeSQLBytes2(&buf)
	return env.Mysqld.ExecuteSuperQuery(t.Context(), fmt.Sprintf(
		"insert into _vt.schema_version values(%d, %s, %d, %s, %v)",
		id,
		encodeString(pos),
		timeUpdated,
		encodeString(ddl),
		buf.String(),
	))
}

func makeHistorianMinimalTable(name string, fieldNames []string) *binlogdatapb.MinimalTable {
	fields := make([]*querypb.Field, 0, len(fieldNames))
	for _, fieldName := range fieldNames {
		charset := collations.CollationForType(querypb.Type_INT32, testenv.DefaultCollationID)
		fields = append(fields, &querypb.Field{
			Name:    fieldName,
			Type:    querypb.Type_INT32,
			Charset: uint32(charset),
			Flags:   mysql.FlagsForColumn(querypb.Type_INT32, charset),
			Table:   name,
		})
	}
	return &binlogdatapb.MinimalTable{
		Name:      name,
		Fields:    fields,
		PKColumns: []int64{0},
	}
}

func historianSchemaVersionResult(id int64, pos, ddl string, timeUpdated int64, table *binlogdatapb.MinimalTable) *sqltypes.Result {
	blob, err := (&binlogdatapb.MinimalSchema{Tables: []*binlogdatapb.MinimalTable{table}}).MarshalVT()
	if err != nil {
		panic(err)
	}
	return &sqltypes.Result{
		Fields: []*querypb.Field{{
			Name: "id",
			Type: sqltypes.Int32,
		}, {
			Name: "pos",
			Type: sqltypes.VarBinary,
		}, {
			Name: "ddl",
			Type: sqltypes.VarBinary,
		}, {
			Name: "time_updated",
			Type: sqltypes.Int64,
		}, {
			Name: "schemax",
			Type: sqltypes.Blob,
		}},
		Rows: [][]sqltypes.Value{{
			sqltypes.NewInt64(id),
			sqltypes.NewVarBinary(pos),
			sqltypes.NewVarBinary(ddl),
			sqltypes.NewInt64(timeUpdated),
			sqltypes.NewVarBinary(string(blob)),
		}},
	}
}

func newHistorianStartupRefreshTestEngine(t *testing.T) (*Engine, *schema.Engine, *fakesqldb.DB) {
	t.Helper()
	db := fakesqldb.New(t)
	db.AddQueryPattern(`(?s).*SELECT.*its\.space = it\.space.*SUM\(its\.file_size\).*`, &sqltypes.Result{})
	db.AddQuery(mysql.BaseShowTables, &sqltypes.Result{})
	db.AddQuery(mysql.BaseShowPrimary, &sqltypes.Result{})
	db.AddQuery("select unix_timestamp()", sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("t", "int64"),
		"1427325876",
	))
	db.AddQuery(mysql.ShowRowsRead, sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("Variable_name|Value", "varchar|int64"),
		"Innodb_rows_read|1",
	))
	db.AddQuery("SET @source_binlog_checksum = @@global.binlog_checksum, @master_binlog_checksum=@@global.binlog_checksum", &sqltypes.Result{})
	db.AddQuery("select @@binlog_row_image", sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("@@binlog_row_image", "varchar"),
		"FULL",
	))
	db.AddQuery("SELECT @@global.gtid_executed", sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("@@global.gtid_executed", "varchar"),
		"16b1039f-22b6-11ed-b765-0a43f95f28a3:1-100",
	))
	query := "select id, pos, ddl, time_updated, schemax from _vt.schema_version where id > 0 order by id asc"
	db.AddQuery(query, &sqltypes.Result{Fields: historianSchemaVersionResult(1, "", "", 0, makeHistorianMinimalTable("t1", []string{"id1"})).Fields})

	cp := *db.ConnParams()
	tabletConfig := tabletenv.NewDefaultConfig()
	tabletConfig.DB = dbconfigs.NewTestDBConfigs(cp, cp, "fakesqldb")
	tabletEnv := tabletenv.NewEnv(vtenv.NewTestEnv(), tabletConfig, "VStreamerHistorianStartupRefreshTest")
	schemaEngine := schema.NewEngine(tabletEnv)
	schemaEngine.InitDBConfig(tabletConfig.DB.DbaWithDB())
	require.NoError(t, schemaEngine.Open())
	t.Cleanup(func() {
		schemaEngine.Close()
		db.Close()
	})

	streamEngine := NewEngine(tabletEnv, nil, schemaEngine, nil, "cell1")
	streamEngine.InitDBConfig("fakesqldb", "0")
	streamEngine.Open()
	t.Cleanup(streamEngine.Close)

	return streamEngine, schemaEngine, db
}

func TestMissingTables(t *testing.T) {
	ts := &TestSpec{
		t: t,
		ddls: []string{
			"create table t1(id11 int, id12 int, primary key(id11))",
		},
	}
	ts.Init()
	defer ts.Close()
	execStatements(t, []string{
		"create table shortlived(id31 int, id32 int, primary key(id31))",
	})
	defer execStatements(t, []string{
		"drop table _shortlived",
	})
	startPos := primaryPosition(t)
	execStatements(t, []string{
		"insert into shortlived values (1,1), (2,2)",
		"alter table shortlived rename to _shortlived",
	})
	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "t1",
			Filter: "select * from t1",
		}},
	}
	fe := ts.fieldEvents["t1"]
	insert := "insert into t1 values (101, 1010)"
	rowEvent := getRowEvent(ts, fe, insert)
	testcases := []testcase{
		{
			input:  []string{},
			output: [][]string{},
		},

		{
			input: []string{insert},
			output: [][]string{
				{"begin", "gtid", "commit"},
				{"gtid", "type:OTHER"},
				{"begin", fe.String(), rowEvent, "gtid", "commit"},
			},
		},
	}
	runCases(t, filter, testcases, startPos, nil)
}

// TestSidecarDBTables tests streaming of sidecar db tables.
func TestSidecarDBTables(t *testing.T) {
	ts := &TestSpec{
		t: t,
		ddls: []string{
			"create table t1(id11 int, id12 int, primary key(id11))",
			"create table _vt.internal1(id int, primary key(id))",
			"create table _vt.internal2(id int, primary key(id))",
		},
	}
	ts.Init()
	defer func() {
		execStatements(t, []string{
			"drop table _vt.internal1",
			"drop table _vt.internal2",
		})
	}()
	defer ts.Close()
	position := primaryPosition(t)
	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "t1",
			Filter: "select * from t1",
		}},
	}
	execStatements(t, []string{
		"insert into t1 values (1, 1)",
		"insert into t1 values (2, 2)",
		"insert into _vt.internal1 values (1)",
		"insert into _vt.internal2 values (1)",
		"insert into _vt.internal2 values (2)",
	})
	options := &binlogdatapb.VStreamOptions{
		InternalTables: []string{"internal1", "internal2"},
	}
	ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(10*time.Second))
	defer cancel()
	wantRowEvents := map[string]int{
		"t1":        2,
		"internal1": 1,
		"internal2": 2,
	}
	gotRowEvents := make(map[string]int)
	gotFieldEvents := make(map[string]int)
	err := engine.Stream(ctx, position, nil, filter, "", func(events []*binlogdatapb.VEvent) error {
		for _, ev := range events {
			if ev.Type == binlogdatapb.VEventType_ROW {
				gotRowEvents[ev.RowEvent.TableName]++
				require.Equal(t, slices.Contains(options.InternalTables, ev.RowEvent.TableName), ev.RowEvent.IsInternalTable)
			}
			if ev.Type == binlogdatapb.VEventType_FIELD {
				require.Equal(t, slices.Contains(options.InternalTables, ev.FieldEvent.TableName), ev.FieldEvent.IsInternalTable)
				gotFieldEvents[ev.FieldEvent.TableName]++
			}
		}
		return nil
	}, options)
	require.NoError(t, err)
	require.Equal(t, wantRowEvents, gotRowEvents)
	for k, v := range gotFieldEvents {
		require.Equal(t, 1, v, "gotFieldEvents[%s] = %d", k, v)
	}
}

// TestVStreamMissingFieldsInLastPK tests that we error out if the lastpk for a table is missing the fields spec.
func TestVStreamMissingFieldsInLastPK(t *testing.T) {
	ts := &TestSpec{
		t: t,
		ddls: []string{
			"create table t1(id11 int, id12 int, primary key(id11))",
		},
	}
	ts.Init()
	defer ts.Close()

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "t1",
			Filter: "select * from t1",
		}},
	}
	var tablePKs []*binlogdatapb.TableLastPK
	tablePKs = append(tablePKs, getTablePK("t1", 1))
	for _, tpk := range tablePKs {
		tpk.Lastpk.Fields = nil
	}
	ctx := t.Context()
	ch := make(chan []*binlogdatapb.VEvent)
	err := vstream(ctx, t, "", tablePKs, filter, ch, false)
	require.ErrorContains(t, err, "lastpk for table t1 has no fields defined")
}

func TestVStreamCopySimpleFlow(t *testing.T) {
	ts := &TestSpec{
		t: t,
		ddls: []string{
			"create table t1(id11 int, id12 int, primary key(id11))",
			"create table t2(id21 int, id22 int, primary key(id21))",
		},
	}
	ts.Init()
	defer ts.Close()
	log.Info("Pos before bulk insert: " + primaryPosition(t))
	insertSomeRows(t, 10)
	log.Info("Pos after bulk insert: " + primaryPosition(t))

	ctx := t.Context()
	qr, err := env.Mysqld.FetchSuperQuery(ctx, "SELECT count(*) as cnt from t1, t2 where t1.id11 = t2.id21")
	require.NoError(t, err, "Query failed")
	require.Equal(t, "[[INT64(10)]]", fmt.Sprintf("%v", qr.Rows))

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "t1",
			Filter: "select * from t1",
		}, {
			Match:  "t2",
			Filter: "select * from t2",
		}},
	}

	var tablePKs []*binlogdatapb.TableLastPK
	tablePKs = append(tablePKs, getTablePK("t1", 1))
	tablePKs = append(tablePKs, getTablePK("t2", 2))
	t1FieldEvent := &TestFieldEvent{
		table: "t1",
		db:    testenv.DBName,
		cols: []*TestColumn{
			{name: "id11", dataType: "INT32", colType: "int(11)", len: 11, collationID: 63},
			{name: "id12", dataType: "INT32", colType: "int(11)", len: 11, collationID: 63},
		},
		enumSetStrings: true,
	}
	t2FieldEvent := &TestFieldEvent{
		table: "t2",
		db:    testenv.DBName,
		cols: []*TestColumn{
			{name: "id21", dataType: "INT32", colType: "int(11)", len: 11, collationID: 63},
			{name: "id22", dataType: "INT32", colType: "int(11)", len: 11, collationID: 63},
		},
		enumSetStrings: true,
	}

	t1Events := []string{}
	t2Events := []string{}
	for i := 1; i <= 10; i++ {
		t1Events = append(t1Events,
			fmt.Sprintf("type:ROW row_event:{table_name:\"t1\" row_changes:{after:{lengths:%d lengths:%d values:\"%d%d\"}}}", len(strconv.Itoa(i)), len(strconv.Itoa(i*10)), i, i*10))
		t2Events = append(t2Events,
			fmt.Sprintf("type:ROW row_event:{table_name:\"t2\" row_changes:{after:{lengths:%d lengths:%d values:\"%d%d\"}}}", len(strconv.Itoa(i)), len(strconv.Itoa(i*20)), i, i*20))
	}
	t1Events = append(t1Events, "lastpk", "commit")
	t2Events = append(t2Events, "lastpk", "commit")

	// Now we're past the copy phase and have no ENUM or SET columns.
	t1FieldEvent.enumSetStrings = false
	t2FieldEvent.enumSetStrings = false
	insertEvents1 := []string{
		"begin",
		t1FieldEvent.String(),
		getRowEvent(ts, t1FieldEvent, "insert into t1 values (101, 1010)"),
		"gtid",
		"commit",
	}
	insertEvents2 := []string{
		"begin",
		t2FieldEvent.String(),
		getRowEvent(ts, t2FieldEvent, "insert into t2 values (202, 2020)"),
		"gtid",
		"commit",
	}

	testcases := []testcase{
		{
			input:  []string{},
			output: [][]string{{"begin", t1FieldEvent.String()}, {"gtid"}, t1Events, {"begin", "lastpk", "commit"}, {"begin", t2FieldEvent.String()}, t2Events, {"begin", "lastpk", "commit"}, {"copy_completed"}},
		},

		{
			input: []string{
				"insert into t1 values (101, 1010)",
			},
			output: [][]string{insertEvents1},
		},
		{
			input: []string{
				"insert into t2 values (202, 2020)",
			},
			output: [][]string{insertEvents2},
		},
	}

	runCases(t, filter, testcases, "vscopy", tablePKs)
	log.Info("Pos at end of test: " + primaryPosition(t))
}

func TestVStreamCopyWithDifferentFilters(t *testing.T) {
	ts := &TestSpec{
		t: t,
		ddls: []string{
			"create table t1(id1 int, id2 int, id3 int, primary key(id1)) charset=utf8mb4",
			"create table t2a(id1 int, id2 int, primary key(id1)) charset=utf8mb4",
			"create table t2b(id1 varchar(20), id2 int, primary key(id1)) charset=utf8mb4",
		},
	}
	ts.Init()
	defer ts.Close()

	ctx := t.Context()
	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match: "/t2.*",
		}, {
			Match:  "t1",
			Filter: "select id1, id2 from t1",
		}},
	}

	t1FieldEvent := &TestFieldEvent{
		table: "t1",
		db:    testenv.DBName,
		cols: []*TestColumn{
			{name: "id1", dataType: "INT32", colType: "int(11)", len: 11, collationID: 63},
			{name: "id2", dataType: "INT32", colType: "int(11)", len: 11, collationID: 63},
		},
		enumSetStrings: true,
	}

	execStatements(t, []string{
		"insert into t1(id1, id2, id3) values (1, 2, 3)",
		"insert into t2a(id1, id2) values (1, 4)",
		"insert into t2b(id1, id2) values ('b', 6)",
		"insert into t2b(id1, id2) values ('a', 5)",
	})

	// All field events in this test are in the copy phase so they should all
	// have the enum_set_string_values field set.
	for _, fe := range ts.fieldEvents {
		fe.enumSetStrings = true
	}

	expectedEvents := []string{
		"begin",
		t1FieldEvent.String(),
		"gtid",
		getRowEvent(ts, t1FieldEvent, "insert into t1 values (1, 2)"),
		getLastPKEvent("t1", "id1", sqltypes.Int32, []sqltypes.Value{sqltypes.NewInt32(1)}, collations.CollationBinaryID, uint32(53251)),
		"commit",
		"begin",
		getCopyCompletedEvent("t1"),
		"commit",
		"begin",
		ts.fieldEvents["t2a"].String(),
		getRowEvent(ts, ts.fieldEvents["t2a"], "insert into t2a values (1, 4)"),
		getLastPKEvent("t2a", "id1", sqltypes.Int32, []sqltypes.Value{sqltypes.NewInt32(1)}, collations.CollationBinaryID, uint32(53251)),
		"commit",
		"begin",
		getCopyCompletedEvent("t2a"),
		"commit",
		"begin",
		ts.fieldEvents["t2b"].String(),
		getRowEvent(ts, ts.fieldEvents["t2b"], "insert into t2b values ('a', 5)"),
		getRowEvent(ts, ts.fieldEvents["t2b"], "insert into t2b values ('b', 6)"),
		getLastPKEvent("t2b", "id1", sqltypes.VarChar, []sqltypes.Value{sqltypes.NewVarChar("b")}, uint32(testenv.DefaultCollationID), uint32(20483)),
		"commit",
		"begin",
		getCopyCompletedEvent("t2b"),
		"commit",
	}

	var allEvents []*binlogdatapb.VEvent
	var wg sync.WaitGroup
	wg.Add(1)
	ctx2, cancel2 := context.WithDeadline(ctx, time.Now().Add(10*time.Second))
	defer cancel2()

	var errGoroutine error
	go func() {
		defer wg.Done()
		engine.Stream(ctx2, "", nil, filter, throttlerapp.VStreamerName, func(evs []*binlogdatapb.VEvent) error {
			for _, ev := range evs {
				if ev.Type == binlogdatapb.VEventType_HEARTBEAT {
					continue
				}
				if ev.Throttled {
					continue
				}
				allEvents = append(allEvents, ev)
			}
			if len(allEvents) == len(expectedEvents) {
				log.Info(fmt.Sprintf("Got %d events as expected", len(allEvents)))
				for i, ev := range allEvents {
					ev.Timestamp = 0
					switch ev.Type {
					case binlogdatapb.VEventType_FIELD:
						for j := range ev.FieldEvent.Fields {
							ev.FieldEvent.Fields[j].Flags = 0
						}
						ev.FieldEvent.Keyspace = ""
						ev.FieldEvent.Shard = ""
						// All events in this test are in the copy phase so they should
						// all have the enum_set_string_values field set.
						ev.FieldEvent.EnumSetStringValues = true
					case binlogdatapb.VEventType_ROW:
						ev.RowEvent.Keyspace = ""
						ev.RowEvent.Shard = ""
					}
					ev.Keyspace = ""
					ev.Shard = ""
					got := ev.String()
					want := expectedEvents[i]
					switch want {
					case "begin", "commit", "gtid":
						want = "type:" + strings.ToUpper(want)
					default:
						want = env.RemoveAnyDeprecatedDisplayWidths(want)
					}
					if !strings.HasPrefix(got, want) {
						errGoroutine = fmt.Errorf("event %d did not match, want %s, got %s", i, want, got)
						return errGoroutine
					}
				}

				return io.EOF
			}
			return nil
		}, nil)
	}()
	wg.Wait()
	require.NoError(t, errGoroutine)
}

// TestFilteredVarBinary confirms that adding a filter using a varbinary column results in the correct set of events.
func TestFilteredVarBinary(t *testing.T) {
	ts := &TestSpec{
		t: t,
		ddls: []string{
			"create table t1(id1 int, val varbinary(128), primary key(id1))",
		},
		options: &TestSpecOptions{
			filter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{
					Match:  "t1",
					Filter: "select id1, val from t1 where val = 'newton'",
				}},
			},
		},
	}
	defer ts.Close()
	ts.Init()
	ts.tests = [][]*TestQuery{{
		{"begin", nil},
		{"insert into t1 values (1, 'kepler')", noEvents},
		{"insert into t1 values (2, 'newton')", nil},
		{"insert into t1 values (3, 'newton')", nil},
		{"insert into t1 values (4, 'kepler')", noEvents},
		{"insert into t1 values (5, 'newton')", nil},
		{"update t1 set val = 'newton' where id1 = 1", []TestRowEvent{
			{spec: &TestRowEventSpec{table: "t1", changes: []TestRowChange{{before: []string{"1", "kepler"}, after: []string{"1", "newton"}}}}},
		}},
		{"update t1 set val = 'kepler' where id1 = 2", []TestRowEvent{
			{spec: &TestRowEventSpec{table: "t1", changes: []TestRowChange{{before: []string{"2", "newton"}, after: []string{"2", "kepler"}}}}},
		}},
		{"update t1 set val = 'newton' where id1 = 2", []TestRowEvent{
			{spec: &TestRowEventSpec{table: "t1", changes: []TestRowChange{{before: []string{"2", "kepler"}, after: []string{"2", "newton"}}}}},
		}},
		{"update t1 set val = 'kepler' where id1 = 1", []TestRowEvent{
			{spec: &TestRowEventSpec{table: "t1", changes: []TestRowChange{{before: []string{"1", "newton"}, after: []string{"1", "kepler"}}}}},
		}},
		{"delete from t1 where id1 in (2,3)", []TestRowEvent{
			{spec: &TestRowEventSpec{table: "t1", changes: []TestRowChange{{before: []string{"2", "newton"}}, {before: []string{"3", "newton"}}}}},
		}},
		{"commit", nil},
	}}
	ts.Run()
}

// TestPartialFilteredInt confirms that adding a filter using an int column results in the correct set of events.
func TestPartialFilteredInt(t *testing.T) {
	ts := &TestSpec{
		t: t,
		ddls: []string{
			"create table t1(id1 int, id2 int, primary key(id1))",
		},
		options: &TestSpecOptions{
			filter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{
					Match:  "t1",
					Filter: "select id1, id2 from t1 where id2 > 100 and id2 < 200",
				}},
			},
		},
	}
	defer ts.Close()
	fe := &TestFieldEvent{
		table: "stream1",
		db:    testenv.DBName,
		cols: []*TestColumn{
			{name: "id1", dataType: "INT32", colType: "int(11)", len: 11, collationID: 63},
			{name: "id2", dataType: "INT32", colType: "int(11)", len: 11, collationID: 63},
		},
	}
	_ = fe
	ts.Init()
	ts.tests = [][]*TestQuery{{
		{"begin", nil},
		{"insert into t1 values (1, 150)", nil},
		{"update t1 set id2 = 100 where id1 = 1", []TestRowEvent{
			{spec: &TestRowEventSpec{table: "t1", changes: []TestRowChange{{before: []string{"1", "150"}, after: []string{"1", "100"}}}}},
		}},
		{"update t1 set id2 = 200 where id1 = 1", noEvents},
		{"update t1 set id2 = 110 where id1 = 1", []TestRowEvent{
			{spec: &TestRowEventSpec{table: "t1", changes: []TestRowChange{{before: []string{"1", "200"}, after: []string{"1", "110"}}}}},
		}},
		{"commit", nil},
	}}
	ts.Run()
}

// TestFilteredInt confirms that adding a filter using an int column results in the correct set of events.
func TestFilteredInt(t *testing.T) {
	ts := &TestSpec{
		t: t,
		ddls: []string{
			"create table t1(id1 int, id2 int, val varbinary(128), primary key(id1))",
		},
		options: &TestSpecOptions{
			filter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{
					Match:  "t1",
					Filter: "select id1, val from t1 where id2 = 200",
				}},
			},
		},
	}
	defer ts.Close()
	ts.Init()
	ts.fieldEvents["t1"].cols[1].skip = true
	ts.tests = [][]*TestQuery{{
		{"begin", nil},
		{"insert into t1 values (1, 100, 'aaa')", noEvents},
		{"insert into t1 values (2, 200, 'bbb')", nil},
		{"insert into t1 values (3, 100, 'ccc')", noEvents},
		{"insert into t1 values (4, 200, 'ddd')", nil},
		{"insert into t1 values (5, 200, 'eee')", nil},
		{"update t1 set val = 'newddd' where id1 = 4", []TestRowEvent{
			{spec: &TestRowEventSpec{table: "t1", changes: []TestRowChange{{before: []string{"4", "ddd"}, after: []string{"4", "newddd"}}}}},
		}},
		{"update t1 set id2 = 200 where id1 = 1", []TestRowEvent{
			{spec: &TestRowEventSpec{table: "t1", changes: []TestRowChange{{before: []string{"1", "aaa"}, after: []string{"1", "aaa"}}}}},
		}},
		{"update t1 set id2 = 100 where id1 = 2", []TestRowEvent{
			{spec: &TestRowEventSpec{table: "t1", changes: []TestRowChange{{before: []string{"2", "bbb"}, after: []string{"2", "bbb"}}}}},
		}},
		{"update t1 set id2 = 100 where id1 = 1", []TestRowEvent{
			{spec: &TestRowEventSpec{table: "t1", changes: []TestRowChange{{before: []string{"1", "aaa"}, after: []string{"1", "aaa"}}}}},
		}},
		{"update t1 set id2 = 200 where id1 = 2", []TestRowEvent{
			{spec: &TestRowEventSpec{table: "t1", changes: []TestRowChange{{before: []string{"2", "bbb"}, after: []string{"2", "bbb"}}}}},
		}},
		{"commit", nil},
	}}
	ts.Run()
}

// TestSavepoint confirms that rolling back to a savepoint drops the dmls that were executed during the savepoint.
func TestSavepoint(t *testing.T) {
	ts := &TestSpec{
		t: t,
		ddls: []string{
			"create table stream1(id int, val varbinary(128), primary key(id))",
		},
	}
	defer ts.Close()
	ts.Init()
	ts.tests = [][]*TestQuery{{
		{"begin", nil},
		{"insert into stream1 values (1, 'aaa')", nil},
		{"savepoint a", noEvents},
		{"insert into stream1 values (2, 'aaa')", noEvents},
		{"rollback work to savepoint a", noEvents},
		{"savepoint b", noEvents},
		{"update stream1 set val='bbb' where id = 1", []TestRowEvent{
			{spec: &TestRowEventSpec{table: "stream1", changes: []TestRowChange{{before: []string{"1", "aaa"}, after: []string{"1", "bbb"}}}}},
		}},
		{"release savepoint b", noEvents},
		{"commit", nil},
	}}
	ts.Run()
}

// TestSavepointWithFilter tests that using savepoints with both filtered and unfiltered tables works as expected.
func TestSavepointWithFilter(t *testing.T) {
	ts := &TestSpec{
		t: t,
		ddls: []string{
			"create table stream1(id int, val varbinary(128), primary key(id))",
			"create table stream2(id int, val varbinary(128), primary key(id))",
		},
		options: &TestSpecOptions{
			filter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{
					Match:  "stream2",
					Filter: "select * from stream2",
				}},
			},
		},
	}
	defer ts.Close()
	ts.Init()
	ts.tests = [][]*TestQuery{{
		{"begin", nil},
		{"insert into stream1 values (1, 'aaa')", noEvents},
		{"savepoint a", noEvents},
		{"insert into stream1 values (2, 'aaa')", noEvents},
		{"savepoint b", noEvents},
		{"insert into stream1 values (3, 'aaa')", noEvents},
		{"savepoint c", noEvents},
		{"insert into stream1 values (4, 'aaa')", noEvents},
		{"savepoint d", noEvents},
		{"commit", nil},
	}, {
		{"begin", nil},
		{"insert into stream1 values (5, 'aaa')", noEvents},
		{"savepoint d", noEvents},
		{"insert into stream1 values (6, 'aaa')", noEvents},
		{"savepoint c", noEvents},
		{"insert into stream1 values (7, 'aaa')", noEvents},
		{"savepoint b", noEvents},
		{"insert into stream1 values (8, 'aaa')", noEvents},
		{"savepoint a", noEvents},
		{"commit", nil},
	}, {
		{"begin", nil},
		{"insert into stream1 values (9, 'aaa')", noEvents},
		{"savepoint a", noEvents},
		{"insert into stream2 values (1, 'aaa')", nil},
		{"savepoint b", noEvents},
		{"insert into stream1 values (10, 'aaa')", noEvents},
		{"savepoint c", noEvents},
		{"insert into stream2 values (2, 'aaa')", []TestRowEvent{
			{spec: &TestRowEventSpec{table: "stream2", changes: []TestRowChange{{after: []string{"2", "aaa"}}}}},
		}},
		{"savepoint d", noEvents},
		{"commit", nil},
	}}
	ts.Run()
}

func TestStatements(t *testing.T) {
	ts := &TestSpec{
		t: t,
		ddls: []string{
			"create table stream1(id int, val varbinary(128), primary key(id))",
			"create table stream2(id int, val varbinary(128), primary key(id))",
		},
	}
	defer ts.Close()
	ts.Init()
	fe := &TestFieldEvent{
		table: "stream1",
		db:    testenv.DBName,
		cols: []*TestColumn{
			{name: "id", dataType: "INT32", colType: "int(11)", len: 11, collationID: 63},
			{name: "val", dataType: "VARBINARY", colType: "varbinary(256)", len: 256, collationID: 63},
		},
	}
	ddlAlterWithPrefixAndSuffix := "/* prefix */ alter table stream1 change column val val varbinary(256) /* suffix */"
	ddlTruncate := "truncate table stream2"
	ddlReverseAlter := "/* prefix */ alter table stream1 change column val val varbinary(128) /* suffix */"
	ts.tests = [][]*TestQuery{{
		{"begin", nil},
		{"insert into stream1 values (1, 'aaa')", nil},
		{"update stream1 set val='bbb' where id = 1", []TestRowEvent{
			{spec: &TestRowEventSpec{table: "stream1", changes: []TestRowChange{{before: []string{"1", "aaa"}, after: []string{"1", "bbb"}}}}},
		}},
		{"commit", nil},
	}, { // Normal DDL.
		{"alter table stream1 change column val val varbinary(128)", nil},
	}, { // DDL padded with comments.
		{ddlAlterWithPrefixAndSuffix, []TestRowEvent{
			{event: "gtid"},
			{event: ts.getDDLEvent(ddlAlterWithPrefixAndSuffix)},
		}},
	}, { // Multiple tables, and multiple rows changed per statement.
		{"begin", nil},
		{"insert into stream1 values (2, 'bbb')", []TestRowEvent{
			{event: fe.String()},
			{spec: &TestRowEventSpec{table: "stream1", changes: []TestRowChange{{after: []string{"2", "bbb"}}}}},
		}},
		{"insert into stream2 values (1, 'aaa')", nil},
		{"update stream1 set val='ccc'", []TestRowEvent{
			{spec: &TestRowEventSpec{table: "stream1", changes: []TestRowChange{{before: []string{"1", "bbb"}, after: []string{"1", "ccc"}}, {before: []string{"2", "bbb"}, after: []string{"2", "ccc"}}}}},
		}},
		{"delete from stream1", []TestRowEvent{
			{spec: &TestRowEventSpec{table: "stream1", changes: []TestRowChange{{before: []string{"1", "ccc"}}, {before: []string{"2", "ccc"}}}}},
		}},
		{"commit", nil},
	}, {
		{ddlTruncate, []TestRowEvent{
			{event: "gtid"},
			{event: ts.getDDLEvent(ddlTruncate)},
		}},
	}, {
		{ddlReverseAlter, []TestRowEvent{
			{event: "gtid"},
			{event: ts.getDDLEvent(ddlReverseAlter)},
		}},
	}}
	ts.Run()

	ts.Reset()
	// Test FilePos flavor
	savedEngine := engine
	defer func() { engine = savedEngine }()
	engine = customEngine(t, func(in mysql.ConnParams) mysql.ConnParams {
		in.Flavor = "FilePos"
		return in
	})
	defer engine.Close()
	ts.Run()
}

// TestOther tests "other" and "priv" statements. These statements can
// produce very different events depending on the version of mysql or
// mariadb. So, we just show that vreplication transmits "OTHER" events
// if the binlog is affected by the statement.
func TestOther(t *testing.T) {
	ts := &TestSpec{
		t: t,
		ddls: []string{
			"create table stream1(id int, val varbinary(128), primary key(id))",
			"create table stream2(id int, val varbinary(128), primary key(id))",
		},
	}
	ts.Init()
	defer ts.Close()

	testcases := []string{
		"repair table stream2",
		"optimize table stream2",
		"analyze table stream2",
		"select * from stream1",
		"set @val=1",
		"show tables",
		"describe stream1",
		"grant select on stream1 to current_user()",
		"revoke select on stream1 from current_user()",
	}

	// customRun is a modified version of runCases.
	customRun := func(mode string) {
		t.Logf("Run mode: %v", mode)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		wg, ch := startStream(ctx, t, nil, "", nil)
		defer wg.Wait()
		want := [][]string{{
			`gtid`,
			`type:OTHER`,
		}}

		for _, stmt := range testcases {
			startPosition := primaryPosition(t)
			execStatement(t, stmt)
			endPosition := primaryPosition(t)
			if startPosition == endPosition {
				t.Logf("statement %s did not affect binlog", stmt)
				continue
			}
			expectLog(ctx, t, stmt, ch, want)
		}
		cancel()
		if evs, ok := <-ch; ok {
			require.Failf(t, "unexpected evs", "%v", evs)
		}
	}
	customRun("gtid")

	// Test FilePos flavor
	savedEngine := engine
	defer func() { engine = savedEngine }()
	engine = customEngine(t, func(in mysql.ConnParams) mysql.ConnParams {
		in.Flavor = "FilePos"
		return in
	})
	defer engine.Close()
	customRun("filePos")
}

// TestRegexp tests a filter which has a regexp suffix.
func TestRegexp(t *testing.T) {
	ts := &TestSpec{
		t: t,
		ddls: []string{
			"create table yes_stream(id int, val varbinary(128), primary key(id))",
			"create table no_stream(id int, val varbinary(128), primary key(id))",
		},
		options: &TestSpecOptions{
			filter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{
					Match: "/yes.*/",
				}},
			},
		},
	}
	defer ts.Close()

	ts.Init()

	ts.tests = [][]*TestQuery{{
		{"begin", nil},
		{"insert into yes_stream values (1, 'aaa')", nil},
		{"insert into no_stream values (2, 'bbb')", noEvents},
		{"update yes_stream set val='bbb' where id = 1", nil},
		{"update no_stream set val='bbb' where id = 2", noEvents},
		{"commit", nil},
	}}
	ts.Run()
}

func TestREKeyRange(t *testing.T) {
	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "/.*/",
			Filter: "-80",
		}},
	}
	ts := &TestSpec{
		t: t,
		ddls: []string{
			"create table t1(id1 int, id2 int, val varbinary(128), primary key(id1))",
		},
		options: &TestSpecOptions{
			filter: filter,
		},
	}
	ignoreKeyspaceShardInFieldAndRowEvents = false
	defer func() {
		ignoreKeyspaceShardInFieldAndRowEvents = true
	}()
	ts.Init()
	defer ts.Close()

	setVSchema(t, shardedVSchema)
	defer env.SetVSchema("{}")

	// 1, 2, 3 and 5 are in shard -80.
	// 4 and 6 are in shard 80-.
	ts.tests = [][]*TestQuery{{
		{"begin", nil},
		{"insert into t1 values (1, 1, 'aaa')", nil},
		{"insert into t1 values (4, 1, 'bbb')", noEvents},
		{"update t1 set id1 = 2 where id1 = 1", []TestRowEvent{ // Stays in shard.
			{spec: &TestRowEventSpec{table: "t1", changes: []TestRowChange{{before: []string{"1", "1", "aaa"}, after: []string{"2", "1", "aaa"}}}}},
		}},
		{"update t1 set id1 = 6 where id1 = 2", []TestRowEvent{ // Moves from -80 to 80-.
			{spec: &TestRowEventSpec{table: "t1", changes: []TestRowChange{{before: []string{"2", "1", "aaa"}}}}},
		}},
		{"update t1 set id1 = 3 where id1 = 4", []TestRowEvent{ // Moves from 80- back to -80.
			{spec: &TestRowEventSpec{table: "t1", changes: []TestRowChange{{after: []string{"3", "1", "bbb"}}}}},
		}},
		{"commit", nil},
	}}
	ts.Run()

	// Switch the vschema to make id2 the primary vindex.
	altVSchema := `{
  "sharded": true,
  "vindexes": {
    "hash": {
      "type": "hash"
    }
  },
  "tables": {
    "t1": {
      "column_vindexes": [
        {
          "column": "id2",
          "name": "hash"
        }
      ]
    }
  }
}`
	setVSchema(t, altVSchema)
	ts.Reset()
	// Only the first insert should be sent.
	ts.tests = [][]*TestQuery{{
		{"begin", nil},
		{"insert into t1 values (4, 1, 'aaa')", nil},
		{"insert into t1 values (1, 4, 'aaa')", noEvents},
		{"commit", nil},
	}}
	ts.Init()
	ts.Run()
}

func TestInKeyRangeMultiColumn(t *testing.T) {
	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "t1",
			Filter: "select id, region, val, keyspace_id() from t1 where in_keyrange('-80')",
		}},
	}
	ts := &TestSpec{
		t: t,
		ddls: []string{
			"create table t1(region int, id int, val varbinary(128), primary key(id))",
		},
		options: &TestSpecOptions{
			filter: filter,
		},
	}
	ts.Init()
	defer ts.Close()

	setVSchema(t, multicolumnVSchema)
	defer env.SetVSchema("{}")

	fe := &TestFieldEvent{
		table: "t1",
		db:    testenv.DBName,
		cols: []*TestColumn{
			{name: "id", dataType: "INT32", colType: "int(11)", len: 11, collationID: 63},
			{name: "region", dataType: "INT32", colType: "int(11)", len: 11, collationID: 63},
			{name: "val", dataType: "VARBINARY", colType: "varbinary(128)", len: 128, collationID: 63},
			{name: "keyspace_id", dataType: "VARBINARY", colType: "varbinary(256)", len: 256, collationID: 63},
		},
	}

	// 1 and 2 are in shard -80.
	// 128 is in shard 80-.
	keyspaceId1 := "\x01\x16k@\xb4J\xbaK\xd6"
	keyspaceId2 := "\x02\x16k@\xb4J\xbaK\xd6"
	keyspaceId3 := "\x01\x06\xe7\xea\"Βp\x8f"
	ts.tests = [][]*TestQuery{{
		{"begin", nil},
		{"insert into t1 values (1, 1, 'aaa')", []TestRowEvent{
			{event: fe.String()},
			{spec: &TestRowEventSpec{table: "t1", changes: []TestRowChange{{after: []string{"1", "1", "aaa", keyspaceId1}}}}},
		}},
		{"insert into t1 values (128, 2, 'bbb')", noEvents},
		{"update t1 set region = 2 where id = 1", []TestRowEvent{
			{spec: &TestRowEventSpec{table: "t1", changes: []TestRowChange{{before: []string{"1", "1", "aaa", keyspaceId1}, after: []string{"1", "2", "aaa", keyspaceId2}}}}},
		}},
		{"update t1 set region = 128 where id = 1", []TestRowEvent{
			{spec: &TestRowEventSpec{table: "t1", changes: []TestRowChange{{before: []string{"1", "2", "aaa", keyspaceId2}}}}},
		}},
		{"update t1 set region = 1 where id = 2", []TestRowEvent{
			{spec: &TestRowEventSpec{table: "t1", changes: []TestRowChange{{after: []string{"2", "1", "bbb", keyspaceId3}}}}},
		}},
		{"commit", nil},
	}}
	ts.Run()
}

func TestREMultiColumnVindex(t *testing.T) {
	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "/.*/",
			Filter: "-80",
		}},
	}
	ts := &TestSpec{
		t: t,
		ddls: []string{
			"create table t1(region int, id int, val varbinary(128), primary key(id))",
		},
		options: &TestSpecOptions{
			filter: filter,
		},
	}
	ts.Init()
	defer ts.Close()

	setVSchema(t, multicolumnVSchema)
	defer env.SetVSchema("{}")
	// (region, id) is the primary vindex.
	// (1,1), (1, 2)  are in shard -80.
	// (128, 1) (128, 2) are in shard 80-.
	ts.tests = [][]*TestQuery{{
		{"begin", nil},
		{"insert into t1 values (1, 1, 'aaa')", nil},
		{"insert into t1 values (128, 2, 'bbb')", noEvents},
		{"update t1 set region = 2 where id = 1", nil},
		{"update t1 set region = 128 where id = 1", []TestRowEvent{
			{spec: &TestRowEventSpec{table: "t1", changes: []TestRowChange{{before: []string{"2", "1", "aaa"}}}}},
		}},
		{"update t1 set region = 1 where id = 2", []TestRowEvent{
			{spec: &TestRowEventSpec{table: "t1", changes: []TestRowChange{{after: []string{"1", "2", "bbb"}}}}},
		}},
		{"commit", nil},
	}}
	ts.Run()
}

// TestSelectFilter tests a filter with an in_keyrange function, used in a sharded keyspace.
func TestSelectFilter(t *testing.T) {
	fe := &TestFieldEvent{
		table: "t1",
		db:    testenv.DBName,
		cols: []*TestColumn{
			{name: "id2", dataType: "INT32", colType: "int(11)", len: 11, collationID: 63},
			{name: "val", dataType: "VARBINARY", colType: "varbinary(128)", len: 128, collationID: 63},
		},
	}
	ts := &TestSpec{
		t: t,
		ddls: []string{
			"create table t1(id1 int, id2 int, val varbinary(128), primary key(id1))",
		},
		options: &TestSpecOptions{
			filter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{
					Match:  "t1",
					Filter: "select id2, val from t1 where in_keyrange(id2, 'hash', '-80')",
				}},
			},
		},
	}
	defer ts.Close()

	ts.Init()

	ts.tests = [][]*TestQuery{{
		{"begin", nil},
		{"insert into t1 values (4, 1, 'aaa')", []TestRowEvent{
			{event: fe.String()},
			{spec: &TestRowEventSpec{table: "t1", changes: []TestRowChange{{after: []string{"1", "aaa"}}}}},
		}},
		{"insert into t1 values (2, 4, 'aaa')", noEvents}, // not in keyrange
		{"commit", nil},
	}}
	ts.Run()
}

func TestDDLAddColumn(t *testing.T) {
	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "ddl_test2",
			Filter: "select * from ddl_test2",
		}, {
			Match: "/.*/",
		}},
	}

	ts := &TestSpec{
		t: t,
		ddls: []string{
			"create table ddl_test1(id int, val1 varbinary(128), primary key(id))",
			"create table ddl_test2(id int, val1 varbinary(128), primary key(id))",
		},
		options: &TestSpecOptions{
			// Test RE as well as select-based filters.
			filter: filter,
		},
	}
	defer ts.Close()
	// Record position before the next few statements.
	ts.Init()
	pos := primaryPosition(t)
	ts.SetStartPosition(pos)
	alterTest1 := "alter table ddl_test1 add column val2 varbinary(128)"
	alterTest2 := "alter table ddl_test2 add column val2 varbinary(128)"
	fe1 := &TestFieldEvent{
		table: "ddl_test1",
		db:    testenv.DBName,
		cols: []*TestColumn{
			{name: "id", dataType: "INT32", colType: "int(11)", len: 11, collationID: 63},
			{name: "val1", dataType: "VARBINARY", colType: "varbinary(128)", len: 128, collationID: 63},
			{name: "val2", dataType: "VARBINARY", colType: "varbinary(128)", len: 128, collationID: 63},
		},
	}
	fe2 := &TestFieldEvent{
		table: "ddl_test2",
		db:    testenv.DBName,
		cols: []*TestColumn{
			{name: "id", dataType: "INT32", colType: "int(11)", len: 11, collationID: 63},
			{name: "val1", dataType: "VARBINARY", colType: "varbinary(128)", len: 128, collationID: 63},
			{name: "val2", dataType: "VARBINARY", colType: "varbinary(128)", len: 128, collationID: 63},
		},
	}
	ts.tests = [][]*TestQuery{{
		{"begin", nil},
		{"insert into ddl_test1 values(1, 'aaa')", nil},
		{"insert into ddl_test2 values(1, 'aaa')", nil},
		{"commit", nil},
	}, {
		// Adding columns is allowed.
		{alterTest1, []TestRowEvent{
			{event: "gtid"},
			{event: ts.getDDLEvent(alterTest1)},
		}},
	}, {
		{alterTest2, []TestRowEvent{
			{event: "gtid"},
			{event: ts.getDDLEvent(alterTest2)},
		}},
	}, {
		{"begin", nil},
		{"insert into ddl_test1 values(2, 'bbb', 'ccc')", []TestRowEvent{
			{event: fe1.String()},
			{spec: &TestRowEventSpec{table: "ddl_test1", changes: []TestRowChange{{after: []string{"2", "bbb", "ccc"}}}}},
		}},
		{"insert into ddl_test2 values(2, 'bbb', 'ccc')", []TestRowEvent{
			{event: fe2.String()},
			{spec: &TestRowEventSpec{table: "ddl_test2", changes: []TestRowChange{{after: []string{"2", "bbb", "ccc"}}}}},
		}},
		{"commit", nil},
	}}
	ts.Run()
}

// TestVStreamReloadsSchemaForEachDDL checks that every DDL in a stream reloads
// the schema engine. The schema engine keeps the position of its last reload,
// so a stream must not share its own position with it, or a later DDL looks
// already reloaded. TestSpec reloads the schema engine after each statement
// group, so this test streams by itself.
func TestVStreamReloadsSchemaForEachDDL(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(func() {
		execStatements(t, []string{"drop table if exists reload_ddl_a", "drop table if exists reload_ddl_b"})
	})
	wg, ch := startStream(ctx, t, nil, "", nil)
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})
	for _, table := range []string{"reload_ddl_a", "reload_ddl_b"} {
		ddl := "create table " + table + "(id int, primary key(id))"
		execStatements(t, []string{ddl})
		expectLog(ctx, t, table, ch, [][]string{{`gtid`, `type:DDL statement:"` + ddl + `"`}})
		// The stream reloads the schema before it sends the DDL event.
		require.NotNil(t, env.SchemaEngine.GetTable(sqlparser.NewIdentifierCS(table)), "%s is not in the schema engine", table)
	}
}

func TestDDLDropColumn(t *testing.T) {
	execStatement(t, "create table ddl_test2(id int, val1 varbinary(128), val2 varbinary(128), primary key(id))")
	defer execStatement(t, "drop table ddl_test2")

	// Record position before the next few statements.
	pos := primaryPosition(t)
	execStatements(t, []string{
		"insert into ddl_test2 values(1, 'aaa', 'ccc')",
		// Adding columns is allowed.
		"alter table ddl_test2 drop column val2",
		"insert into ddl_test2 values(2, 'bbb')",
	})

	ctx := t.Context()

	ch := make(chan []*binlogdatapb.VEvent)
	go func() {
		for range ch {
		}
	}()
	defer close(ch)
	err := vstream(ctx, t, pos, nil, nil, ch, false)
	want := "cannot determine table columns"
	assert.ErrorContains(t, err, want, "err: %v, must contain %s", err, want)
}

func TestUnsentDDL(t *testing.T) {
	execStatement(t, "create table unsent(id int, val varbinary(128), primary key(id))")

	testcases := []testcase{{
		input: []string{
			"drop table unsent",
		},
		// An unsent DDL is sent as an empty transaction.
		output: [][]string{{
			`gtid`,
			`type:OTHER`,
		}},
	}}

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match: "/none/",
		}},
	}
	runCases(t, filter, testcases, "", nil)
}

func TestVStreamFilteredTerminalEventsFlushBufferedState(t *testing.T) {
	execStatement(t, "create table filtered_terminal_flush(id int, val varbinary(128), primary key(id))")
	defer execStatement(t, "drop table filtered_terminal_flush")

	pos := primaryPosition(t)
	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "filtered_terminal_flush",
			Filter: "select * from filtered_terminal_flush",
		}},
	}
	options := &binlogdatapb.VStreamOptions{
		EventTypes: []binlogdatapb.VEventType{
			binlogdatapb.VEventType_GTID,
			binlogdatapb.VEventType_DDL,
		},
	}

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	var (
		mu      sync.Mutex
		batches [][]binlogdatapb.VEventType
		wg      sync.WaitGroup
	)
	wg.Go(func() {
		_ = engine.Stream(ctx, pos, nil, filter, throttlerapp.VStreamerName, func(evs []*binlogdatapb.VEvent) error {
			var batch []binlogdatapb.VEventType
			for _, ev := range evs {
				if ev.Type == binlogdatapb.VEventType_HEARTBEAT {
					continue
				}
				batch = append(batch, ev.Type)
			}
			if len(batch) == 0 {
				return nil
			}
			mu.Lock()
			batches = append(batches, batch)
			count := len(batches)
			mu.Unlock()
			if count == 2 {
				return io.EOF
			}
			return nil
		}, options)
	})

	execStatements(t, []string{
		"insert into filtered_terminal_flush values (1, 'aaa')",
		"insert into filtered_terminal_flush values (2, 'bbb')",
	})

	assert.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(batches) == 2
	}, 3*time.Second, 50*time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, [][]binlogdatapb.VEventType{
		{binlogdatapb.VEventType_GTID},
		{binlogdatapb.VEventType_GTID},
	}, batches)

	cancel()
	wg.Wait()
}

// TestVStreamSkipEmptyTransactions checks that with SkipEmptyTransactions a
// stream holds back transactions that have none of its tables' events (rows
// query events included), sends one when no transaction was sent for
// HeartbeatTime, sends the held one when the stream goes idle, so that its
// position catches up, and never sends positions out of order.
func TestVStreamSkipEmptyTransactions(t *testing.T) {
	execStatements(t, []string{
		"create table skip_empty_a(id int, primary key(id))",
		"create table skip_empty_b(id int, primary key(id))",
	})
	t.Cleanup(func() { execStatements(t, []string{"drop table skip_empty_a", "drop table skip_empty_b"}) })

	pos := primaryPosition(t)
	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{Match: "skip_empty_a", Filter: "select * from skip_empty_a"}},
	}
	options := &binlogdatapb.VStreamOptions{SkipEmptyTransactions: true}

	ctx, cancel := context.WithCancel(t.Context())
	var (
		mu         sync.Mutex
		batches    [][]binlogdatapb.VEventType
		positions  []replication.Position
		heartbeats int
		wg         sync.WaitGroup
	)
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})
	wg.Go(func() {
		_ = engine.Stream(ctx, pos, nil, filter, throttlerapp.VStreamerName, func(evs []*binlogdatapb.VEvent) error {
			mu.Lock()
			defer mu.Unlock()
			var batch []binlogdatapb.VEventType
			for _, ev := range evs {
				switch ev.Type {
				case binlogdatapb.VEventType_HEARTBEAT:
					heartbeats++
					continue
				case binlogdatapb.VEventType_GTID:
					pos, err := replication.DecodePosition(ev.Gtid)
					if err != nil {
						return err
					}
					positions = append(positions, pos)
				}
				batch = append(batch, ev.Type)
			}
			if len(batch) > 0 {
				batches = append(batches, batch)
			}
			return nil
		}, options)
	})
	caughtUp := func(end replication.Position) bool {
		mu.Lock()
		defer mu.Unlock()
		return len(positions) > 0 && positions[len(positions)-1].AtLeast(end)
	}

	// With rows query events, every transaction has one, whatever its tables.
	// The session's connection is pooled, so turn them off again.
	rowsQueryOn := checkIfOptionIsSupported(t, "binlog_rows_query_log_events")
	// write runs queries and waits for the stream to catch up with them, and
	// returns how long that took.
	write := func(queries []string) time.Duration {
		if rowsQueryOn {
			queries = append([]string{"set @@session.binlog_rows_query_log_events=ON"}, queries...)
			queries = append(queries, "set @@session.binlog_rows_query_log_events=OFF")
		}
		start := time.Now()
		execStatements(t, queries)
		end, err := replication.DecodePosition(primaryPosition(t))
		require.NoError(t, err)
		// The last transactions are held until the stream is idle for a heartbeat.
		assert.Eventually(t, func() bool { return caughtUp(end) }, 30*time.Second, 50*time.Millisecond)
		return time.Since(start)
	}
	var queries []string
	for i := range 20 {
		if i == 10 {
			queries = append(queries, "insert into skip_empty_a values (1)")
		}
		queries = append(queries, fmt.Sprintf("insert into skip_empty_b values (%d)", i))
	}
	elapsed1 := write(queries)

	// A held transaction is dropped when a later one is sent, so an idle
	// heartbeat must not send it after that later one.
	queries = nil
	for i := range 5 {
		queries = append(queries, fmt.Sprintf("insert into skip_empty_b values (%d)", 100+i))
	}
	elapsed2 := write(append(queries, "insert into skip_empty_a values (2)"))
	mu.Lock()
	idle := heartbeats
	mu.Unlock()
	assert.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return heartbeats > idle
	}, 30*time.Second, 50*time.Millisecond)

	mu.Lock()
	for i := 1; i < len(positions); i++ {
		assert.True(t, positions[i].AtLeast(positions[i-1]), "position %d is before position %d", i, i-1)
	}
	var empties, withRows int
	for _, batch := range batches {
		if slices.Contains(batch, binlogdatapb.VEventType_ROW) {
			withRows++
		} else {
			empties++
		}
	}
	assert.Equal(t, 2, withRows)
	// About one empty transaction is sent per HeartbeatTime until the stream
	// caught up, and one when it went idle; without the option, all 25 would be.
	maxEmpties := 4 + int((elapsed1+elapsed2)/HeartbeatTime)
	assert.LessOrEqual(t, empties, maxEmpties, "catching up took %v and %v", elapsed1, elapsed2)
	assert.Positive(t, empties)
	mu.Unlock()
	// The stream reads HeartbeatTime, which the subtest changes.
	cancel()
	wg.Wait()

	t.Run("heartbeats inside a transaction", func(t *testing.T) {
		// Heartbeats in the middle of a transaction, as a throttled stream sends,
		// send it in parts; the rest of it is sent though it has no rows.
		saved := HeartbeatTime
		HeartbeatTime = 100 * time.Millisecond
		t.Cleanup(func() { HeartbeatTime = saved })
		assert.Equal(t, streamHeartbeatsInTransaction(t, false), streamHeartbeatsInTransaction(t, true))
	})
}

// streamHeartbeatsInTransaction feeds parseEvents an empty transaction, then a
// transaction with heartbeats inside it, then a statement, and returns the
// types of the events it sends, without heartbeats.
func streamHeartbeatsInTransaction(t *testing.T, skipEmpty bool) []binlogdatapb.VEventType {
	ctx, cancel := context.WithCancel(t.Context())
	var got []binlogdatapb.VEventType
	sentOther := make(chan struct{})
	sentHeartbeat := make(chan struct{}, 100)
	send := func(evs []*binlogdatapb.VEvent) error {
		for _, ev := range evs {
			switch ev.Type {
			case binlogdatapb.VEventType_HEARTBEAT:
				select {
				case sentHeartbeat <- struct{}{}:
				default:
				}
				continue
			case binlogdatapb.VEventType_OTHER:
				close(sentOther)
			}
			got = append(got, ev.Type)
		}
		return nil
	}
	options := &binlogdatapb.VStreamOptions{SkipEmptyTransactions: skipEmpty}
	filter := &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: "/.*/"}}}
	vs, err := newVStreamer(ctx, env.Dbcfgs.DbaWithDB(), env.SchemaEngine, "", "", filter,
		&localVSchema{}, throttlerapp.VStreamerName, send, "replicate", engine, options)
	require.NoError(t, err)
	events := make(chan mysql.BinlogEvent)
	done := make(chan error, 1)
	go func() { done <- vs.parseEvents(ctx, events, make(chan error)) }()
	var parseErr error
	stop := sync.OnceFunc(func() {
		cancel()
		parseErr = <-done
	})
	defer stop()
	timeout := time.After(30 * time.Second)
	wait := func(c <-chan struct{}, what string) {
		select {
		case <-c:
		case <-timeout:
			require.FailNow(t, "timed out waiting for "+what)
		}
	}
	feed := func(ev mysql.BinlogEvent) {
		select {
		case events <- ev:
		case parseErr = <-done:
			done <- parseErr
			require.FailNow(t, "parseEvents ended", "%v", parseErr)
		case <-timeout:
			require.FailNow(t, "timed out feeding events")
		}
	}
	format := mysql.NewMySQL56BinlogFormat()
	stream := mysql.NewFakeBinlogStream()
	begin := mysql.NewQueryEvent(format, stream, mysql.Query{Database: "vttest", SQL: "BEGIN"})
	feed(mysql.NewFormatDescriptionEvent(format, stream))
	// An empty transaction.
	feed(begin)
	feed(mysql.NewXIDEvent(format, stream))
	// Heartbeats in the next transaction: of three sent after its BEGIN was
	// read, one may come before the stream handles it.
	for len(sentHeartbeat) > 0 {
		<-sentHeartbeat
	}
	feed(begin)
	for range 3 {
		wait(sentHeartbeat, "heartbeats")
	}
	feed(mysql.NewXIDEvent(format, stream))
	// A statement, which is sent at once and so drops a held transaction.
	feed(mysql.NewQueryEvent(format, stream, mysql.Query{Database: "vttest", SQL: "flush privileges"}))
	wait(sentOther, "the statement")
	stop()
	require.NoError(t, parseErr)
	return got
}

// TestVStreamSharedBinlogReader checks that vstreams share one binary log
// reader once they reach its position, that each gets every row of its table
// once, that a stalled vstream is detached only while others wait for events,
// that it doesn't hold back the vstreams of another throttler app, that the
// reader stops with its last vstream, and that a reader error ends every
// vstream that shares it.
func TestVStreamSharedBinlogReader(t *testing.T) {
	savedShared, savedStall, savedJoin :=
		sharedBinlogReader, sharedReaderStallTimeout, sharedReaderJoinInterval
	sharedBinlogReader = true
	sharedReaderStallTimeout = time.Second
	sharedReaderJoinInterval = 0
	execStatements(t, []string{
		"create table shared_a(id int, primary key(id))",
		"create table shared_b(id int, primary key(id))",
	})
	var wg sync.WaitGroup
	t.Cleanup(func() {
		wg.Wait()
		sharedBinlogReader, sharedReaderStallTimeout, sharedReaderJoinInterval =
			savedShared, savedStall, savedJoin
		execStatements(t, []string{"drop table shared_a", "drop table shared_b"})
	})
	hub := engine.binlogHub
	subscribers := func() int64 { return hub.subscribers.Get() }

	// stream streams the rows of table from pos until ctx ends, and keeps the
	// ids it gets and the error it ends with.
	type result struct {
		mu  sync.Mutex
		ids []string
		// positions are the positions of the transactions it got.
		positions []string
		err       chan error
	}
	streamWithOptions := func(ctx context.Context, table, pos string, beforeSend func(),
		options *binlogdatapb.VStreamOptions,
	) *result {
		res := &result{err: make(chan error, 1)}
		filter := &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{Match: table, Filter: "select * from " + table}},
		}
		wg.Go(func() {
			send := func(evs []*binlogdatapb.VEvent) error {
				if beforeSend != nil {
					beforeSend()
				}
				res.mu.Lock()
				defer res.mu.Unlock()
				for _, ev := range evs {
					switch ev.Type {
					case binlogdatapb.VEventType_ROW:
						for _, change := range ev.RowEvent.RowChanges {
							res.ids = append(res.ids, string(change.After.Values))
						}
					case binlogdatapb.VEventType_GTID:
						res.positions = append(res.positions, ev.Gtid)
					}
				}
				return nil
			}
			res.err <- engine.Stream(ctx, pos, nil, filter, throttlerapp.VStreamerName, send, options)
		})
		return res
	}
	stream := func(ctx context.Context, table, pos string, beforeSend func()) *result {
		return streamWithOptions(ctx, table, pos, beforeSend, nil)
	}

	ids := func(res *result) []string {
		res.mu.Lock()
		defer res.mu.Unlock()
		return slices.Clone(res.ids)
	}
	insert := func(table string, from, to int) []string {
		var want []string
		for id := from; id <= to; id++ {
			execStatements(t, []string{fmt.Sprintf("insert into %s values (%d)", table, id)})
			want = append(want, strconv.Itoa(id))
		}
		return want
	}
	// insertUntil inserts rows into table from id from, one transaction at a
	// time, until joined reports true.
	insertUntil := func(table string, from int, joined func() bool) []string {
		var want []string
		deadline := time.Now().Add(30 * time.Second)
		for id := from; !joined(); id++ {
			require.True(t, time.Now().Before(deadline), "the vstream never joined the reader")
			want = append(want, insert(table, id, id)...)
		}
		return want
	}
	// stalled returns a send hook that blocks until the returned func is called.
	stalled := func() (func(), func()) {
		release := make(chan struct{})
		var once sync.Once
		releaseFunc := func() { once.Do(func() { close(release) }) }
		t.Cleanup(releaseFunc)
		return func() { <-release }, releaseFunc
	}
	eventually := func(condition func() bool) {
		t.Helper()
		assert.Eventually(t, condition, 30*time.Second, 10*time.Millisecond)
	}
	ended := func(res *result) error {
		select {
		case err := <-res.err:
			return err
		case <-time.After(30 * time.Second):
			require.FailNow(t, "the vstream did not end")
			return nil
		}
	}
	stopped := func() bool {
		hub.mu.Lock()
		defer hub.mu.Unlock()
		return len(hub.readers) == 0 && subscribers() == 0
	}

	// other returns pos with the transactions from..to of another server.
	other := func(pos replication.Position, from, to int64) replication.Position {
		for seq := from; seq <= to; seq++ {
			pos = replication.AppendGTID(pos, replication.Mysql56GTID{Server: replication.SID{1}, Sequence: seq})
		}
		return pos
	}
	// Until a reader has read the start of the binary log, it can still fail on
	// its start position, so only a vstream at that position joins it.
	start, err := replication.DecodePosition(primaryPosition(t))
	require.NoError(t, err)
	fakeHub := &binlogHub{subscribers: stats.NewGauge("", "")}
	unread := &sharedReader{pos: start}
	assert.Nil(t, fakeHub.join(unread, other(start, 1, 1)))
	assert.NotNil(t, fakeHub.join(unread, copyPosition(start)))
	// Once it has, a vstream joins it unless the vstream lacks transactions it
	// read, or has more than sharedReaderJoinAhead that it hasn't read.
	read := &sharedReader{
		pos:         other(start, 1, 1),
		formatEvent: mysql.NewFormatDescriptionEvent(mysql.NewMySQL56BinlogFormat(), mysql.NewFakeBinlogStream()),
	}
	assert.Nil(t, fakeHub.join(read, start))
	assert.NotNil(t, fakeHub.join(read, copyPosition(read.pos)))
	assert.NotNil(t, fakeHub.join(read, other(read.pos, 2, sharedReaderJoinAhead+1)))
	assert.Nil(t, fakeHub.join(read, other(read.pos, 2, sharedReaderJoinAhead+2)))

	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)

	// Two vstreams from the same position share the reader. The second joins
	// once the reader has read the start of the binary log, or else at the
	// start of a transaction.
	pos := primaryPosition(t)
	streamA := stream(ctx, "shared_a", pos, nil)
	eventually(func() bool { return subscribers() == 1 })
	streamB := stream(ctx, "shared_b", pos, nil)
	wantA := insertUntil("shared_a", 1, func() bool { return subscribers() == 2 })
	wantA = append(wantA, insert("shared_a", len(wantA)+1, len(wantA)+5)...)
	wantB := insert("shared_b", 1, 5)

	// A vstream from a position the reader is past reads over a connection of
	// its own until it catches up, then joins at the start of a transaction.
	streamC := stream(ctx, "shared_a", pos, nil)
	joinedC := func() bool { return subscribers() == 3 }
	wantA = append(wantA, insertUntil("shared_a", len(wantA)+1, joinedC)...)
	wantA = append(wantA, insert("shared_a", len(wantA)+1, len(wantA)+3)...)
	eventually(func() bool {
		return len(ids(streamA)) == len(wantA) && len(ids(streamB)) == len(wantB) &&
			len(ids(streamC)) == len(wantA)
	})
	assert.Equal(t, wantA, ids(streamA))
	assert.Equal(t, wantB, ids(streamB))
	assert.Equal(t, wantA, ids(streamC))

	// A vstream that stops taking events is detached while the others wait
	// for events.
	stalledSend, release := stalled()
	streamD := stream(ctx, "shared_b", primaryPosition(t), stalledSend)
	eventually(func() bool { return subscribers() == 4 })
	detached := hub.detached.Get()
	wantB = append(wantB, insert("shared_b", 6, 45)...)
	eventually(func() bool { return hub.detached.Get() == detached+1 })
	release()
	require.ErrorContains(t, ended(streamD), "fell behind the shared binary log reader")
	eventually(func() bool { return len(ids(streamB)) == len(wantB) })
	assert.Equal(t, wantB, ids(streamB))
	assert.EqualValues(t, 3, subscribers())

	// A slow vstream that keeps taking events is not detached: the reader
	// waits for it while the others wait for events. In each burst, it sends
	// a one-row transaction for a quarter of the stall timeout while a
	// transaction of 40 rows fills its buffer.
	slowSend := func() { <-time.After(sharedReaderStallTimeout / 4) }
	streamI := stream(ctx, "shared_b", primaryPosition(t), slowSend)
	eventually(func() bool { return subscribers() == 4 })
	var wantI []string
	for range 2 {
		next := len(wantB) + 1
		rows := insert("shared_b", next, next)
		queries := []string{"begin"}
		for id := next + 1; id <= next+40; id++ {
			queries = append(queries, fmt.Sprintf("insert into shared_b values (%d)", id))
			rows = append(rows, strconv.Itoa(id))
		}
		execStatements(t, append(queries, "commit"))
		wantB = append(wantB, rows...)
		wantI = append(wantI, rows...)
		eventually(func() bool { return len(ids(streamI)) == len(wantI) })
	}
	assert.Equal(t, detached+1, hub.detached.Get())
	assert.Equal(t, wantI, ids(streamI))
	assert.EqualValues(t, 4, subscribers())

	// The reader stops when the last vstream leaves.
	cancel()
	wg.Wait()
	assert.True(t, stopped())

	// Vstreams that stop reading while no other waits hold the reader back
	// rather than being detached, as when every vstream is throttled. They
	// stop two transactions apart, so their buffers fill at different events.
	ctx, cancel = context.WithCancel(t.Context())
	t.Cleanup(cancel)
	beforeSend, release := stalled()
	var stallE, stallE2, blockedE, blockedE2 atomic.Bool
	stallIf := func(stall, blocked *atomic.Bool) func() {
		return func() {
			if stall.Load() {
				blocked.Store(true)
				beforeSend()
			}
		}
	}
	pos = primaryPosition(t)
	streamE := stream(ctx, "shared_b", pos, stallIf(&stallE, &blockedE))
	eventually(func() bool {
		hub.mu.Lock()
		defer hub.mu.Unlock()
		reader := hub.readers[throttlerapp.VStreamerName]
		return reader != nil && reader.formatEvent != nil
	})
	streamE2 := stream(ctx, "shared_b", pos, stallIf(&stallE2, &blockedE2))
	eventually(func() bool { return subscribers() == 2 })
	// A VTGate VStream at the same position has another throttler app, and so
	// a reader of its own.
	vtgateCtx, vtgateCancel := context.WithCancel(ctx)
	streamVTGate := streamWithOptions(vtgateCtx, "shared_a", pos, nil,
		&binlogdatapb.VStreamOptions{FromVtgate: true})
	eventually(func() bool { return subscribers() == 3 })
	detached = hub.detached.Get()
	stallE.Store(true)
	wantE2 := insert("shared_b", 20001, 20002)
	eventually(func() bool { return blockedE.Load() && len(ids(streamE2)) == len(wantE2) })
	stallE2.Store(true)
	insert("shared_b", 20003, 20004)
	eventually(blockedE2.Load)
	wantA = insert("shared_a", 10001, 10040+sharedReaderJoinAhead)
	require.Never(t, func() bool { return hub.detached.Get() != detached },
		3*sharedReaderStallTimeout, 10*time.Millisecond)
	// The VTGate VStream waits for events but gets no vstream of the other app
	// detached, and they don't hold it back. Its reader stops with it, and
	// theirs keeps running.
	eventually(func() bool { return len(ids(streamVTGate)) == len(wantA) })
	assert.Equal(t, wantA, ids(streamVTGate))
	vtgateCancel()
	require.NoError(t, ended(streamVTGate))
	assert.EqualValues(t, 2, subscribers())
	hub.mu.Lock()
	assert.Len(t, hub.readers, 1)
	assert.NotNil(t, hub.readers[throttlerapp.VStreamerName])
	hub.mu.Unlock()

	// A vstream far ahead of the held-back reader doesn't join it, and so
	// doesn't wait for it: it reads over a connection of its own.
	aheadCtx, aheadCancel := context.WithCancel(ctx)
	streamAhead := stream(aheadCtx, "shared_a", primaryPosition(t), nil)
	next := 10001 + len(wantA)
	wantAhead := insert("shared_a", next, next+2)
	eventually(func() bool { return len(ids(streamAhead)) == len(wantAhead) })
	assert.Equal(t, wantAhead, ids(streamAhead))
	assert.EqualValues(t, 2, subscribers())
	assert.Equal(t, detached, hub.detached.Get())
	aheadCancel()
	require.NoError(t, ended(streamAhead))
	wantA = append(wantA, wantAhead...)

	// A vstream a little ahead of the held-back reader joins it, and skips
	// the transactions it has. It waits for events, so the vstreams that hold
	// the reader back are detached, both together, not a stall timeout apart.
	hub.mu.Lock()
	heldPos := copyPosition(hub.readers[throttlerapp.VStreamerName].pos)
	hub.mu.Unlock()
	primaryPos, err := replication.DecodePosition(primaryPosition(t))
	require.NoError(t, err)
	unreadByReader := primaryPos.GTIDSet.(replication.Mysql56GTIDSet).
		Difference(heldPos.GTIDSet.(replication.Mysql56GTIDSet)).String()
	sid, intervals, ok := strings.Cut(unreadByReader, ":")
	require.True(t, ok, unreadByReader)
	require.NotContains(t, unreadByReader, ",")
	first, _, _ := strings.Cut(intervals, "-")
	firstSeq, err := strconv.ParseInt(first, 10, 64)
	require.NoError(t, err)
	server, err := replication.ParseSID(sid)
	require.NoError(t, err)
	// nearPos is heldPos and the next two transactions the reader reads.
	nearPos := heldPos
	for seq := firstSeq; seq < firstSeq+2; seq++ {
		nearPos = replication.AppendGTID(nearPos, replication.Mysql56GTID{Server: server, Sequence: seq})
	}
	streamF := stream(ctx, "shared_a", replication.EncodePosition(nearPos), nil)
	eventually(func() bool { return subscribers() == 3 })
	eventually(func() bool { return hub.detached.Get() > detached })
	assert.Eventually(t, func() bool { return hub.detached.Get() == detached+2 },
		sharedReaderStallTimeout/2, 10*time.Millisecond)
	release()
	require.ErrorContains(t, ended(streamE), "fell behind the shared binary log reader")
	require.ErrorContains(t, ended(streamE2), "fell behind the shared binary log reader")
	next = 10001 + len(wantA)
	wantA = append(wantA, insert("shared_a", next, next+2)...)
	// F gets every row after its position, which is past the rows the reader
	// sent before it was held back.
	eventually(func() bool {
		got := ids(streamF)
		return len(got) > 0 && got[len(got)-1] == wantA[len(wantA)-1]
	})
	gotF := ids(streamF)
	require.GreaterOrEqual(t, len(wantA), len(gotF))
	assert.Equal(t, wantA[len(wantA)-len(gotF):], gotF)
	assert.Subset(t, gotF, wantAhead)
	// F skips the rest of the transaction the reader was held back in, and
	// the two after it, which are all in its position: its first transaction
	// is the one after them.
	streamF.mu.Lock()
	positionsF := slices.Clone(streamF.positions)
	streamF.mu.Unlock()
	require.NotEmpty(t, positionsF)
	firstF, err := replication.DecodePosition(positionsF[0])
	require.NoError(t, err)
	require.True(t, firstF.AtLeast(nearPos), positionsF[0])
	assert.EqualValues(t, 1, firstF.GTIDSet.(replication.Mysql56GTIDSet).
		Difference(nearPos.GTIDSet.(replication.Mysql56GTIDSet)).Count(), positionsF[0])
	cancel()
	wg.Wait()
	assert.True(t, stopped())

	// A reader error ends every vstream that shares it.
	ctx, cancel = context.WithCancel(t.Context())
	t.Cleanup(cancel)
	pos = primaryPosition(t)
	streamG := stream(ctx, "shared_a", pos, nil)
	eventually(func() bool { return subscribers() == 1 })
	streamH := stream(ctx, "shared_b", pos, nil)
	insertUntil("shared_a", 100001, func() bool { return subscribers() == 2 })
	// Kill the reader's dump thread. MySQL ends the dump threads of closed
	// connections, such as H's own, only when it next sends them an event,
	// so kill them all.
	qr, err := env.Mysqld.FetchSuperQuery(t.Context(),
		"select id from information_schema.processlist where command like 'Binlog Dump%'")
	require.NoError(t, err)
	require.NotEmpty(t, qr.Rows)
	for _, row := range qr.Rows {
		// It may have ended by itself meanwhile.
		_ = env.Mysqld.ExecuteSuperQuery(t.Context(), "kill "+row[0].ToString())
	}
	require.Error(t, ended(streamG))
	require.Error(t, ended(streamH))
	assert.True(t, stopped())
}

func TestBuffering(t *testing.T) {
	reset := AdjustPacketSize(10)
	defer reset()

	ts := &TestSpec{
		t: t,
		ddls: []string{
			"create table packet_test(id int, val varbinary(128), primary key(id))",
		},
	}
	defer ts.Close()
	ts.Init()
	ddl := "alter table packet_test change val val varchar(128)"
	ts.tests = [][]*TestQuery{{
		// All rows in one packet.
		{"begin", nil},
		{"insert into packet_test values (1, '123')", nil},
		{"insert into packet_test values (2, '456')", nil},
		{"commit", nil},
	}, {
		// A new row causes packet size to be exceeded.
		// Also test deletes
		{"begin", nil},
		{"insert into packet_test values (3, '123456')", []TestRowEvent{
			{spec: &TestRowEventSpec{table: "packet_test", changes: []TestRowChange{{after: []string{"3", "123456"}}}}},
		}},
		{"insert into packet_test values (4, '789012')", []TestRowEvent{
			{restart: true, spec: &TestRowEventSpec{table: "packet_test", changes: []TestRowChange{{after: []string{"4", "789012"}}}}},
		}},
		{"delete from packet_test where id=3", []TestRowEvent{
			{restart: true, spec: &TestRowEventSpec{table: "packet_test", changes: []TestRowChange{{before: []string{"3", "123456"}}}}},
		}},
		{"delete from packet_test where id=4", []TestRowEvent{
			{restart: true, spec: &TestRowEventSpec{table: "packet_test", changes: []TestRowChange{{before: []string{"4", "789012"}}}}},
		}},
		{"commit", nil},
	}, {
		// A single row is itself bigger than the packet size.
		{"begin", nil},
		{"insert into packet_test values (5, '123456')", []TestRowEvent{
			{spec: &TestRowEventSpec{table: "packet_test", changes: []TestRowChange{{after: []string{"5", "123456"}}}}},
		}},
		{"insert into packet_test values (6, '12345678901')", []TestRowEvent{
			{restart: true, spec: &TestRowEventSpec{table: "packet_test", changes: []TestRowChange{{after: []string{"6", "12345678901"}}}}},
		}},
		{"insert into packet_test values (7, '23456')", []TestRowEvent{
			{restart: true, spec: &TestRowEventSpec{table: "packet_test", changes: []TestRowChange{{after: []string{"7", "23456"}}}}},
		}},
		{"commit", nil},
	}, {
		// An update packet is bigger because it has a before and after image.
		{"begin", nil},
		{"insert into packet_test values (8, '123')", nil},
		{"update packet_test set val='456' where id=8", []TestRowEvent{
			{restart: true, spec: &TestRowEventSpec{table: "packet_test", changes: []TestRowChange{{before: []string{"8", "123"}, after: []string{"8", "456"}}}}},
		}},
		{"commit", nil},
	}, {
		// DDL is in its own packet.
		{ddl, []TestRowEvent{
			{event: "gtid"},
			{event: ts.getDDLEvent(ddl)},
		}},
	}}
	ts.Run()
}

// TestBestEffortNameInFieldEvent tests that we make a valid best effort
// attempt to deduce the type and collation in the event of table renames.
// In both cases the varbinary becomes a varchar. We get the correct
// collation information, however, in the binlog_row_metadata in 8.0 but
// not in 5.7. So in 5.7 our best effort uses varchar with its default
// collation for text fields.
func TestBestEffortNameInFieldEvent(t *testing.T) {
	bestEffortCollation := collations.ID(collations.CollationBinaryID)
	if strings.HasPrefix(testenv.MySQLVersion, "5.7") {
		bestEffortCollation = testenv.DefaultCollationID
	}
	filter := &binlogdatapb.Filter{
		FieldEventMode: binlogdatapb.Filter_BEST_EFFORT,
		Rules: []*binlogdatapb.Rule{{
			Match: "/.*/",
		}},
	}
	// Modeled after vttablet endtoend compatibility tests.
	execStatements(t, []string{
		"create table vitess_test(id int, val varbinary(128), primary key(id)) ENGINE=InnoDB CHARSET=utf8mb4",
	})
	position := primaryPosition(t)
	execStatements(t, []string{
		"insert into vitess_test values(1, 'abc')",
		"rename table vitess_test to vitess_test_new",
	})

	defer execStatements(t, []string{
		"drop table vitess_test_new",
	})
	testcases := []testcase{{
		input: []string{
			"insert into vitess_test_new values(2, 'abc')",
		},
		// In this case, we don't have information about vitess_test since it was renamed to vitess_test_test.
		// information returned by binlog for val column == varchar (rather than varbinary).
		output: [][]string{{
			`begin`,
			fmt.Sprintf(`type:FIELD field_event:{table_name:"vitess_test" fields:{name:"@1" type:INT32 charset:63} fields:{name:"@2" type:VARCHAR charset:%d}}`, bestEffortCollation),
			`type:ROW row_event:{table_name:"vitess_test" row_changes:{after:{lengths:1 lengths:3 values:"1abc"}}}`,
			`gtid`,
			`commit`,
		}, {
			`gtid`,
			`type:DDL statement:"rename table vitess_test to vitess_test_new"`,
		}, {
			`begin`,
			`type:FIELD field_event:{table_name:"vitess_test_new" fields:{name:"id" type:INT32 table:"vitess_test_new" org_table:"vitess_test_new" database:"vttest" org_name:"id" column_length:11 charset:63 column_type:"int(11)"} fields:{name:"val" type:VARBINARY table:"vitess_test_new" org_table:"vitess_test_new" database:"vttest" org_name:"val" column_length:128 charset:63 column_type:"varbinary(128)"}}`,
			`type:ROW row_event:{table_name:"vitess_test_new" row_changes:{after:{lengths:1 lengths:3 values:"2abc"}}}`,
			`gtid`,
			`commit`,
		}},
	}}
	runCases(t, filter, testcases, position, nil)
}

// todo: migrate to new framework
// test that vstreamer ignores tables created by OnlineDDL
func TestOnlineDDLTables(t *testing.T) {
	if version.GoOS == "darwin" {
		t.Skip("internal online ddl table matching doesn't work on Mac because it is case insensitive")
	}
	filter := &binlogdatapb.Filter{
		FieldEventMode: binlogdatapb.Filter_BEST_EFFORT,
		Rules: []*binlogdatapb.Rule{{
			Match: "/.*/",
		}},
	}
	// Modeled after vttablet endtoend compatibility tests.
	execStatements(t, []string{
		"create table vitess_test(id int, val varbinary(128), primary key(id))",
		"create table _1e275eef_3b20_11eb_a38f_04ed332e05c2_20201210204529_gho(id int, val varbinary(128), primary key(id))",
		"create table _vt_prg_1f9194b43b2011eb8a0104ed332e05c2_20201210194431_(id int, val varbinary(128), primary key(id))",
		"create table _product_old(id int, val varbinary(128), primary key(id))",
	})
	position := primaryPosition(t)
	execStatements(t, []string{
		"insert into vitess_test values(1, 'abc')",
		"insert into _1e275eef_3b20_11eb_a38f_04ed332e05c2_20201210204529_gho values(1, 'abc')",
		"insert into _vt_prg_1f9194b43b2011eb8a0104ed332e05c2_20201210194431_ values(1, 'abc')",
		"insert into _product_old values(1, 'abc')",
	})

	defer execStatements(t, []string{
		"drop table vitess_test",
		"drop table _1e275eef_3b20_11eb_a38f_04ed332e05c2_20201210204529_gho",
		"drop table _vt_prg_1f9194b43b2011eb8a0104ed332e05c2_20201210194431_",
		"drop table _product_old",
	})
	testcases := []testcase{{
		input: []string{
			"insert into vitess_test values(2, 'abc')",
		},
		// In this case, we don't have information about vitess_test since it was renamed to vitess_test_test.
		// information returned by binlog for val column == varchar (rather than varbinary).
		output: [][]string{{
			`begin`,
			`type:FIELD field_event:{table_name:"vitess_test" fields:{name:"id" type:INT32 table:"vitess_test" org_table:"vitess_test" database:"vttest" org_name:"id" column_length:11 charset:63 column_type:"int(11)"} fields:{name:"val" type:VARBINARY table:"vitess_test" org_table:"vitess_test" database:"vttest" org_name:"val" column_length:128 charset:63 column_type:"varbinary(128)"}}`,
			`type:ROW row_event:{table_name:"vitess_test" row_changes:{after:{lengths:1 lengths:3 values:"1abc"}}}`,
			`gtid`,
			`commit`,
		}, {`begin`, `gtid`, `commit`}, {`begin`, `gtid`, `commit`}, {`begin`, `gtid`, `commit`}, // => inserts into the three internal comments
			{
				`begin`,
				`type:ROW row_event:{table_name:"vitess_test" row_changes:{after:{lengths:1 lengths:3 values:"2abc"}}}`,
				`gtid`,
				`commit`,
			}},
	}}
	runCases(t, filter, testcases, position, nil)
}

func TestTypes(t *testing.T) {
	// Modeled after vttablet endtoend compatibility tests.
	execStatements(t, []string{
		"create table vitess_ints(tiny tinyint, tinyu tinyint unsigned, small smallint, smallu smallint unsigned, medium mediumint, mediumu mediumint unsigned, normal int, normalu int unsigned, big bigint, bigu bigint unsigned, y year, primary key(tiny)) ENGINE=InnoDB CHARSET=utf8mb4",
		"create table vitess_fracts(id int, deci decimal(5,2), num numeric(5,2), f float, d double, primary key(id)) ENGINE=InnoDB CHARSET=utf8mb4",
		"create table vitess_strings(vb varbinary(16), c char(16), vc varchar(16), b binary(4), tb tinyblob, bl blob, ttx tinytext, tx text, en enum('a','b'), s set('a','b'), primary key(vb)) ENGINE=InnoDB CHARSET=utf8mb4",
		"create table vitess_misc(id int, b bit(8), d date, dt datetime, t time, g geometry, primary key(id)) ENGINE=InnoDB CHARSET=utf8mb4",
		"create table vitess_null(id int, val varbinary(128), primary key(id)) ENGINE=InnoDB CHARSET=utf8mb4",
		"create table vitess_decimal(id int, dec1 decimal(12,4), dec2 decimal(13,4), primary key(id)) ENGINE=InnoDB CHARSET=utf8mb4",
	})
	defer execStatements(t, []string{
		"drop table vitess_ints",
		"drop table vitess_fracts",
		"drop table vitess_strings",
		"drop table vitess_misc",
		"drop table vitess_null",
		"drop table vitess_decimal",
	})

	testcases := []testcase{{
		input: []string{
			"insert into vitess_ints values(-128, 255, -32768, 65535, -8388608, 16777215, -2147483648, 4294967295, -9223372036854775808, 18446744073709551615, 2012)",
		},
		output: [][]string{{
			`begin`,
			`type:FIELD field_event:{table_name:"vitess_ints" fields:{name:"tiny" type:INT8 table:"vitess_ints" org_table:"vitess_ints" database:"vttest" org_name:"tiny" column_length:4 charset:63 column_type:"tinyint(4)"} fields:{name:"tinyu" type:UINT8 table:"vitess_ints" org_table:"vitess_ints" database:"vttest" org_name:"tinyu" column_length:3 charset:63 column_type:"tinyint(3) unsigned"} fields:{name:"small" type:INT16 table:"vitess_ints" org_table:"vitess_ints" database:"vttest" org_name:"small" column_length:6 charset:63 column_type:"smallint(6)"} fields:{name:"smallu" type:UINT16 table:"vitess_ints" org_table:"vitess_ints" database:"vttest" org_name:"smallu" column_length:5 charset:63 column_type:"smallint(5) unsigned"} fields:{name:"medium" type:INT24 table:"vitess_ints" org_table:"vitess_ints" database:"vttest" org_name:"medium" column_length:9 charset:63 column_type:"mediumint(9)"} fields:{name:"mediumu" type:UINT24 table:"vitess_ints" org_table:"vitess_ints" database:"vttest" org_name:"mediumu" column_length:8 charset:63 column_type:"mediumint(8) unsigned"} fields:{name:"normal" type:INT32 table:"vitess_ints" org_table:"vitess_ints" database:"vttest" org_name:"normal" column_length:11 charset:63 column_type:"int(11)"} fields:{name:"normalu" type:UINT32 table:"vitess_ints" org_table:"vitess_ints" database:"vttest" org_name:"normalu" column_length:10 charset:63 column_type:"int(10) unsigned"} fields:{name:"big" type:INT64 table:"vitess_ints" org_table:"vitess_ints" database:"vttest" org_name:"big" column_length:20 charset:63 column_type:"bigint(20)"} fields:{name:"bigu" type:UINT64 table:"vitess_ints" org_table:"vitess_ints" database:"vttest" org_name:"bigu" column_length:20 charset:63 column_type:"bigint(20) unsigned"} fields:{name:"y" type:YEAR table:"vitess_ints" org_table:"vitess_ints" database:"vttest" org_name:"y" column_length:4 charset:63 column_type:"year(4)"}}`,
			`type:ROW row_event:{table_name:"vitess_ints" row_changes:{after:{lengths:4 lengths:3 lengths:6 lengths:5 lengths:8 lengths:8 lengths:11 lengths:10 lengths:20 lengths:20 lengths:4 values:"` +
				`-128` +
				`255` +
				`-32768` +
				`65535` +
				`-8388608` +
				`16777215` +
				`-2147483648` +
				`4294967295` +
				`-9223372036854775808` +
				`18446744073709551615` +
				`2012` +
				`"}}}`,
			`gtid`,
			`commit`,
		}},
	}, {
		input: []string{
			"insert into vitess_fracts values(1, 1.99, 2.99, 3.99, 4.99)",
		},
		output: [][]string{{
			`begin`,
			`type:FIELD field_event:{table_name:"vitess_fracts" fields:{name:"id" type:INT32 table:"vitess_fracts" org_table:"vitess_fracts" database:"vttest" org_name:"id" column_length:11 charset:63 column_type:"int(11)"} fields:{name:"deci" type:DECIMAL table:"vitess_fracts" org_table:"vitess_fracts" database:"vttest" org_name:"deci" column_length:7 charset:63 decimals:2 column_type:"decimal(5,2)"} fields:{name:"num" type:DECIMAL table:"vitess_fracts" org_table:"vitess_fracts" database:"vttest" org_name:"num" column_length:7 charset:63 decimals:2 column_type:"decimal(5,2)"} fields:{name:"f" type:FLOAT32 table:"vitess_fracts" org_table:"vitess_fracts" database:"vttest" org_name:"f" column_length:12 charset:63 decimals:31 column_type:"float"} fields:{name:"d" type:FLOAT64 table:"vitess_fracts" org_table:"vitess_fracts" database:"vttest" org_name:"d" column_length:22 charset:63 decimals:31 column_type:"double"}}`,
			`type:ROW row_event:{table_name:"vitess_fracts" row_changes:{after:{lengths:1 lengths:4 lengths:4 lengths:8 lengths:8 values:"11.992.993.99E+004.99E+00"}}}`,
			`gtid`,
			`commit`,
		}},
	}, {
		// TODO(sougou): validate that binary and char data generate correct DMLs on the other end.
		input: []string{
			"insert into vitess_strings values('a', 'b', 'c', 'd\000\000\000', 'e', 'f', 'g', 'h', 'a', 'a,b')",
		},
		output: [][]string{{
			`begin`,
			fmt.Sprintf(`type:FIELD field_event:{table_name:"vitess_strings" fields:{name:"vb" type:VARBINARY table:"vitess_strings" org_table:"vitess_strings" database:"vttest" org_name:"vb" column_length:16 charset:63 column_type:"varbinary(16)"} fields:{name:"c" type:CHAR table:"vitess_strings" org_table:"vitess_strings" database:"vttest" org_name:"c" column_length:64 charset:%d column_type:"char(16)"} fields:{name:"vc" type:VARCHAR table:"vitess_strings" org_table:"vitess_strings" database:"vttest" org_name:"vc" column_length:64 charset:%d column_type:"varchar(16)"} fields:{name:"b" type:BINARY table:"vitess_strings" org_table:"vitess_strings" database:"vttest" org_name:"b" column_length:4 charset:63 column_type:"binary(4)"} fields:{name:"tb" type:BLOB table:"vitess_strings" org_table:"vitess_strings" database:"vttest" org_name:"tb" column_length:255 charset:63 column_type:"tinyblob"} fields:{name:"bl" type:BLOB table:"vitess_strings" org_table:"vitess_strings" database:"vttest" org_name:"bl" column_length:65535 charset:63 column_type:"blob"} fields:{name:"ttx" type:TEXT table:"vitess_strings" org_table:"vitess_strings" database:"vttest" org_name:"ttx" column_length:1020 charset:%d column_type:"tinytext"} fields:{name:"tx" type:TEXT table:"vitess_strings" org_table:"vitess_strings" database:"vttest" org_name:"tx" column_length:262140 charset:%d column_type:"text"} fields:{name:"en" type:ENUM table:"vitess_strings" org_table:"vitess_strings" database:"vttest" org_name:"en" column_length:4 charset:%d column_type:"enum('a','b')"} fields:{name:"s" type:SET table:"vitess_strings" org_table:"vitess_strings" database:"vttest" org_name:"s" column_length:12 charset:%d column_type:"set('a','b')"} enum_set_string_values:true}`, testenv.DefaultCollationID, testenv.DefaultCollationID, testenv.DefaultCollationID, testenv.DefaultCollationID, testenv.DefaultCollationID, testenv.DefaultCollationID),
			`type:ROW row_event:{table_name:"vitess_strings" row_changes:{after:{lengths:1 lengths:1 lengths:1 lengths:4 lengths:1 lengths:1 lengths:1 lengths:1 lengths:1 lengths:3 ` +
				`values:"abcd\x00\x00\x00efghaa,b"}}}`,
			`gtid`,
			`commit`,
		}},
	}, {
		// TODO(sougou): validate that the geometry value generates the correct DMLs on the other end.
		input: []string{
			"insert into vitess_misc values(1, '\x01', '2012-01-01', '2012-01-01 15:45:45', '15:45:45', point(1, 2))",
		},
		output: [][]string{{
			`begin`,
			`type:FIELD field_event:{table_name:"vitess_misc" fields:{name:"id" type:INT32 table:"vitess_misc" org_table:"vitess_misc" database:"vttest" org_name:"id" column_length:11 charset:63 column_type:"int(11)"} fields:{name:"b" type:BIT table:"vitess_misc" org_table:"vitess_misc" database:"vttest" org_name:"b" column_length:8 charset:63 column_type:"bit(8)"} fields:{name:"d" type:DATE table:"vitess_misc" org_table:"vitess_misc" database:"vttest" org_name:"d" column_length:10 charset:63 column_type:"date"} fields:{name:"dt" type:DATETIME table:"vitess_misc" org_table:"vitess_misc" database:"vttest" org_name:"dt" column_length:19 charset:63 column_type:"datetime"} fields:{name:"t" type:TIME table:"vitess_misc" org_table:"vitess_misc" database:"vttest" org_name:"t" column_length:10 charset:63 column_type:"time"} fields:{name:"g" type:GEOMETRY table:"vitess_misc" org_table:"vitess_misc" database:"vttest" org_name:"g" column_length:4294967295 charset:63 column_type:"geometry"}}`,
			`type:ROW row_event:{table_name:"vitess_misc" row_changes:{after:{lengths:1 lengths:1 lengths:10 lengths:19 lengths:8 lengths:25 values:"1\x012012-01-012012-01-01 15:45:4515:45:45\x00\x00\x00\x00\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\xf0?\x00\x00\x00\x00\x00\x00\x00@"}}}`,
			`gtid`,
			`commit`,
		}},
	}, {
		input: []string{
			"insert into vitess_null values(1, null)",
		},
		output: [][]string{{
			`begin`,
			`type:FIELD field_event:{table_name:"vitess_null" fields:{name:"id" type:INT32 table:"vitess_null" org_table:"vitess_null" database:"vttest" org_name:"id" column_length:11 charset:63 column_type:"int(11)"} fields:{name:"val" type:VARBINARY table:"vitess_null" org_table:"vitess_null" database:"vttest" org_name:"val" column_length:128 charset:63 column_type:"varbinary(128)"}}`,
			`type:ROW row_event:{table_name:"vitess_null" row_changes:{after:{lengths:1 lengths:-1 values:"1"}}}`,
			`gtid`,
			`commit`,
		}},
	}, {
		input: []string{
			"insert into vitess_decimal values(1, 1.23, 1.23)",
			"insert into vitess_decimal values(2, -1.23, -1.23)",
			"insert into vitess_decimal values(3, 0000000001.23, 0000000001.23)",
			"insert into vitess_decimal values(4, -0000000001.23, -0000000001.23)",
		},
		output: [][]string{{
			`begin`,
			`type:FIELD field_event:{table_name:"vitess_decimal" fields:{name:"id" type:INT32 table:"vitess_decimal" org_table:"vitess_decimal" database:"vttest" org_name:"id" column_length:11 charset:63 column_type:"int(11)"} fields:{name:"dec1" type:DECIMAL table:"vitess_decimal" org_table:"vitess_decimal" database:"vttest" org_name:"dec1" column_length:14 charset:63 decimals:4 column_type:"decimal(12,4)"} fields:{name:"dec2" type:DECIMAL table:"vitess_decimal" org_table:"vitess_decimal" database:"vttest" org_name:"dec2" column_length:15 charset:63 decimals:4 column_type:"decimal(13,4)"}}`,
			`type:ROW row_event:{table_name:"vitess_decimal" row_changes:{after:{lengths:1 lengths:6 lengths:6 values:"11.23001.2300"}}}`,
			`gtid`,
			`commit`,
		}, {
			`begin`,
			`type:ROW row_event:{table_name:"vitess_decimal" row_changes:{after:{lengths:1 lengths:7 lengths:7 values:"2-1.2300-1.2300"}}}`,
			`gtid`,
			`commit`,
		}, {
			`begin`,
			`type:ROW row_event:{table_name:"vitess_decimal" row_changes:{after:{lengths:1 lengths:6 lengths:6 values:"31.23001.2300"}}}`,
			`gtid`,
			`commit`,
		}, {
			`begin`,
			`type:ROW row_event:{table_name:"vitess_decimal" row_changes:{after:{lengths:1 lengths:7 lengths:7 values:"4-1.2300-1.2300"}}}`,
			`gtid`,
			`commit`,
		}},
	}}
	runCases(t, nil, testcases, "", nil)
}

func TestJSON(t *testing.T) {
	ts := &TestSpec{
		t: t,
		ddls: []string{
			"create table vitess_json(id int default 1, val json, primary key(id))",
		},
	}
	ts.Init()
	defer ts.Close()
	ts.tests = [][]*TestQuery{}
	queries := []*TestQuery{}
	jsonValues := []string{"{}", "123456", `"vtTablet"`, `{"foo": "bar"}`, `["abc", 3.14, true]`}
	queries = append(queries, &TestQuery{"begin", nil})
	for i, val := range jsonValues {
		queries = append(queries, &TestQuery{fmt.Sprintf("insert into vitess_json values(%d, %s)", i+1, encodeString(val)), nil})
	}
	queries = append(queries, &TestQuery{"commit", nil})

	ts.tests = append(ts.tests, queries)
	ts.Run()
}

// TestJSONNestedOpaque verifies that JSON documents containing binary and bit
// values nested inside arrays and objects stream with the surrounding document
// intact, since those values take a separate marshaling path from other JSON
// scalars.
func TestJSONNestedOpaque(t *testing.T) {
	execStatements(t, []string{
		"create table vitess_json_opaque(id int, val json, primary key(id))",
	})
	t.Cleanup(func() {
		execStatements(t, []string{
			"drop table vitess_json_opaque",
		})
	})

	testcases := []testcase{{
		input: []string{
			"begin",
			"insert into vitess_json_opaque values(1, JSON_OBJECT('k', CAST('foo' AS BINARY)))",
			"insert into vitess_json_opaque values(2, JSON_ARRAY('a', b'1010'))",
			"commit",
		},
		output: [][]string{{
			"begin",
			`type:FIELD field_event:{table_name:"vitess_json_opaque" fields:{name:"id" type:INT32 table:"vitess_json_opaque" org_table:"vitess_json_opaque" database:"vttest" org_name:"id" column_length:11 charset:63 column_type:"int(11)"} fields:{name:"val" type:JSON table:"vitess_json_opaque" org_table:"vitess_json_opaque" database:"vttest" org_name:"val" column_length:4294967295 charset:63 column_type:"json"}}`,
			`type:ROW row_event:{table_name:"vitess_json_opaque" row_changes:{after:{lengths:1 lengths:27 values:"1{\"k\": \"base64:type15:Zm9v\"}"}}}`,
			`type:ROW row_event:{table_name:"vitess_json_opaque" row_changes:{after:{lengths:1 lengths:27 values:"2[\"a\", \"base64:type15:Cg==\"]"}}}`,
			"gtid",
			"commit",
		}},
	}}
	runCases(t, nil, testcases, "", nil)
}

func TestExternalTable(t *testing.T) {
	execStatements(t, []string{
		"create database external",
		"create table external.ext(id int, val varbinary(128), primary key(id))",
	})
	defer execStatements(t, []string{
		"drop database external",
	})

	testcases := []testcase{{
		input: []string{
			"begin",
			"insert into external.ext values (1, 'aaa')",
			"commit",
		},
		// External table events don't get sent.
		output: [][]string{{
			`begin`,
			`gtid`,
			`commit`,
		}},
	}}
	runCases(t, nil, testcases, "", nil)
}

func TestJournal(t *testing.T) {
	execStatements(t, []string{
		"create table if not exists _vt.resharding_journal(id int, db_name varchar(128), val blob, primary key(id))",
	})
	defer execStatements(t, []string{
		"drop table _vt.resharding_journal",
	})

	journal1 := &binlogdatapb.Journal{
		Id:            1,
		MigrationType: binlogdatapb.MigrationType_SHARDS,
	}
	journal2 := &binlogdatapb.Journal{
		Id:            2,
		MigrationType: binlogdatapb.MigrationType_SHARDS,
	}
	testcases := []testcase{{
		input: []string{
			"begin",
			fmt.Sprintf("insert into _vt.resharding_journal values(1, 'vttest', '%v')", journal1.String()),
			fmt.Sprintf("insert into _vt.resharding_journal values(2, 'nosend', '%v')", journal2.String()),
			"commit",
		},
		// External table events don't get sent.
		output: [][]string{{
			`begin`,
			`type:JOURNAL journal:{id:1 migration_type:SHARDS}`,
			`gtid`,
			`commit`,
		}},
	}}
	runCases(t, nil, testcases, "", nil)
}

// TestMinimalMode confirms that we don't support minimal binlog_row_image mode.
func TestMinimalMode(t *testing.T) {
	replaceEngine(t, "minimal")
	err := engine.Stream(t.Context(), "current", nil, nil, throttlerapp.VStreamerName, func(evs []*binlogdatapb.VEvent) error { return nil }, nil)
	require.Error(t, err, "minimal binlog_row_image is not supported by Vitess VReplication")
}

func TestStatementMode(t *testing.T) {
	execStatements(t, []string{
		"create table stream1(id int, val varbinary(128), primary key(id))",
		"create table stream2(id int, val varbinary(128), primary key(id))",
	})

	defer execStatements(t, []string{
		"drop table stream1",
		"drop table stream2",
	})

	testcases := []testcase{{
		input: []string{
			"set @@session.binlog_format='STATEMENT'",
			"begin",
			"insert into stream1 values (1, 'aaa')",
			"update stream1 set val='bbb' where id = 1",
			"delete from stream1 where id = 1",
			"commit",
			"set @@session.binlog_format='ROW'",
		},
		output: [][]string{{
			`begin`,
			`type:INSERT dml:"insert into stream1 values (1, 'aaa')"`,
			`type:UPDATE dml:"update stream1 set val='bbb' where id = 1"`,
			`type:DELETE dml:"delete from stream1 where id = 1"`,
			`gtid`,
			`commit`,
		}},
	}}
	runCases(t, nil, testcases, "", nil)
}

func TestRowsQueryEvent(t *testing.T) {
	if !checkIfOptionIsSupported(t, "binlog_rows_query_log_events") {
		t.Skip("binlog_rows_query_log_events not supported")
	}

	execStatements(t, []string{
		"create table rq_test(id int, val varbinary(600), primary key(id))",
	})
	defer execStatements(t, []string{
		"drop table rq_test",
	})

	longVal := strings.Repeat("a", 500)

	testcases := []testcase{
		{
			input: []string{
				"set @@session.binlog_rows_query_log_events=ON",
				"begin",
				"insert into rq_test values (1, 'aaa')",
				"commit",
				"set @@session.binlog_rows_query_log_events=OFF",
			},
			output: [][]string{{
				`begin`,
				`type:ROWS_QUERY statement:"insert into rq_test values (1, 'aaa')"`,
				fmt.Sprintf(`type:FIELD field_event:{table_name:"rq_test" fields:{name:"id" type:INT32 table:"rq_test" org_table:"rq_test" database:"%s" org_name:"id" column_length:11 charset:63 column_type:"int(11)"} fields:{name:"val" type:VARBINARY table:"rq_test" org_table:"rq_test" database:"%s" org_name:"val" column_length:600 charset:63 column_type:"varbinary(600)"}}`, testenv.DBName, testenv.DBName),
				`type:ROW row_event:{table_name:"rq_test" row_changes:{after:{lengths:1 lengths:3 values:"1aaa"}}}`,
				`gtid`,
				`commit`,
			}},
		},
		{ // An SQL statement longer than 255 chars (uint8 length)
			input: []string{
				"set @@session.binlog_rows_query_log_events=ON",
				"begin",
				"insert into rq_test values (2, '" + longVal + "')",
				"commit",
				"set @@session.binlog_rows_query_log_events=OFF",
			},
			output: [][]string{{
				`begin`,
				`type:ROWS_QUERY statement:"insert into rq_test values (2, '` + longVal + `')"`,
				// No Field event is generated because we re-use the cached plan.
				`type:ROW row_event:{table_name:"rq_test" row_changes:{after:{lengths:1 lengths:500 values:"2` + longVal + `"}}}`,
				`gtid`,
				`commit`,
			}},
		},
	}
	runCases(t, nil, testcases, "", nil)
}

func TestHeartbeat(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	wg, ch := startStream(ctx, t, nil, "", nil)
	defer wg.Wait()
	evs := <-ch
	require.Len(t, evs, 1)
	assert.Equal(t, binlogdatapb.VEventType_HEARTBEAT, evs[0].Type)
	cancel()
}

func TestFullyThrottledTimeout(t *testing.T) {
	origTimeout := fullyThrottledTimeout
	origHeartbeatTime := HeartbeatTime
	t.Cleanup(func() {
		fullyThrottledTimeout = origTimeout
		HeartbeatTime = origHeartbeatTime
	})

	fullyThrottledTimeout = 100 * time.Millisecond
	HeartbeatTime = fullyThrottledTimeout * 15

	startingMetric := engine.errorCounts.Counts()[fullyThrottledMetricLabel]
	ctx := t.Context()
	wg, evs := startFullyThrottledStream(ctx, t, nil, "", nil) // Fully throttled

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(HeartbeatTime):
		require.FailNow(t, "fully throttled stall handler did not fire as expected")
	}

	require.Empty(t, evs)
	endingMetric := engine.errorCounts.Counts()[fullyThrottledMetricLabel]
	require.Equal(t, startingMetric+1, endingMetric)
}

func TestVStreamerThrottledCounts(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())

	startingMetric := engine.throttledCounts.Get()

	wg, _ := startFullyThrottledStream(ctx, t, nil, "", nil)
	defer wg.Wait()
	defer cancel()

	require.Eventually(t, func() bool {
		return engine.throttledCounts.Get() > startingMetric
	}, 30*time.Second, 50*time.Millisecond, "VStreamerThrottledCounts should increment while vstream is throttled")
}

// TestVStreamThrottlerAppName checks the app names that a stream checks the throttler with, in its copy phase
// (rowstreamer) and its binlog phase (vstreamer). A VTGate VStream, which sets VStreamOptions.FromVtgate, adds
// vtgate-vstream to both, so that a throttler rule for vtgate-vstream applies to it and not to a VReplication
// workflow, which reaches the tablet through the same VStream RPC and checks as vstreamer and rowstreamer.
func TestVStreamThrottlerAppName(t *testing.T) {
	ts := &TestSpec{
		t:    t,
		ddls: []string{"create table throttler_app(id11 int, id12 int, primary key(id11))"},
	}
	ts.Init()
	defer ts.Close()
	execStatements(t, []string{"insert into throttler_app (id11, id12) values (1, 10)"})
	// A stream with no start position copies every table in the schema engine, so it must know the new table.
	require.NoError(t, engine.se.Reload(t.Context()))

	for _, tc := range []struct {
		name            string
		fromVtgate      bool
		wantVStreamer   throttlerapp.Name
		wantRowStreamer throttlerapp.Name
	}{
		{
			name:            "VReplication workflow",
			wantVStreamer:   throttlerapp.VStreamerName,
			wantRowStreamer: throttlerapp.RowStreamerName,
		},
		{
			name:            "VTGate VStream",
			fromVtgate:      true,
			wantVStreamer:   "vstreamer:vtgate-vstream",
			wantRowStreamer: "rowstreamer:vtgate-vstream",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			filter := &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: "throttler_app", Filter: "select * from throttler_app"}}}
			var gotVStreamer, gotRowStreamer []throttlerapp.Name
			errStop := errors.New("stop after the first copied row")
			err := engine.Stream(t.Context(), "", []*binlogdatapb.TableLastPK{getTablePK("throttler_app", 1)}, filter,
				throttlerapp.VStreamerName, func(evs []*binlogdatapb.VEvent) error {
					for _, ev := range evs {
						if ev.Type != binlogdatapb.VEventType_ROW {
							continue
						}
						// Copied rows are sent from inside the rowstreamer, so this stream's uvstreamer and
						// rowstreamer are both registered in the engine now.
						engine.mu.Lock()
						defer engine.mu.Unlock()
						for _, uvs := range engine.streamers {
							if uvs.filter == filter {
								gotVStreamer = append(gotVStreamer, uvs.throttlerApp)
							}
						}
						for _, rs := range engine.rowStreamers {
							if strings.Contains(rs.query, "throttler_app") {
								gotRowStreamer = append(gotRowStreamer, rs.throttlerApp)
							}
						}
						return errStop
					}
					return nil
				}, &binlogdatapb.VStreamOptions{FromVtgate: tc.fromVtgate})
			require.ErrorContains(t, err, errStop.Error())
			assert.Equal(t, []throttlerapp.Name{tc.wantVStreamer}, gotVStreamer)
			assert.Equal(t, []throttlerapp.Name{tc.wantRowStreamer}, gotRowStreamer)
		})
	}
}

func TestNoFutureGTID(t *testing.T) {
	// Execute something to make sure we have ranges in GTIDs.
	execStatements(t, []string{
		"create table stream1(id int, val varbinary(128), primary key(id))",
	})
	defer execStatements(t, []string{
		"drop table stream1",
	})

	pos := primaryPosition(t)
	t.Logf("current position: %v", pos)
	// Both mysql and mariadb have '-' in their gtids.
	// Invent a GTID in the future.
	index := strings.LastIndexByte(pos, '-')
	num, err := strconv.Atoi(pos[index+1:])
	require.NoError(t, err)
	future := pos[:index+1] + strconv.Itoa(num+1)
	t.Logf("future position: %v", future)

	ctx := t.Context()

	ch := make(chan []*binlogdatapb.VEvent)
	go func() {
		for range ch {
		}
	}()
	defer close(ch)
	err = vstream(ctx, t, future, nil, nil, ch, false)
	want := vterrors.GTIDSetMismatch
	assert.ErrorContains(t, err, want, "err: %v, must contain %s", err, want)
}

func TestFilteredMultipleWhere(t *testing.T) {
	fe := &TestFieldEvent{
		table: "t1",
		db:    testenv.DBName,
		cols: []*TestColumn{
			{name: "id1", dataType: "INT32", colType: "int(11)", len: 11, collationID: 63},
			{name: "val", dataType: "VARBINARY", colType: "varbinary(128)", len: 128, collationID: 63},
		},
	}
	ts := &TestSpec{
		t: t,
		ddls: []string{
			"create table t1(id1 int, id2 int, id3 int, val varbinary(128), primary key(id1))",
		},
		options: &TestSpecOptions{
			filter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{
					Match:  "t1",
					Filter: "select id1, val from t1 where in_keyrange('-80') and id2 = 200 and id3 = 1000 and val = 'newton' and id1 in (1, 2, 129)",
				}},
			},
			customFieldEvents: true,
		},
	}
	_ = fe
	defer ts.Close() // Ensure clean-up

	ts.Init()

	setVSchema(t, shardedVSchema)
	defer env.SetVSchema("{}")

	ts.tests = [][]*TestQuery{{
		{"begin", nil},
		{"insert into t1 values (1, 100, 1000, 'kepler')", noEvents},
		{"insert into t1 values (2, 200, 1000, 'newton')", []TestRowEvent{
			{event: fe.String()},
			{spec: &TestRowEventSpec{table: "t1", changes: []TestRowChange{{after: []string{"2", "newton"}}}}},
		}},
		{"insert into t1 values (3, 100, 2000, 'kepler')", noEvents},
		{"insert into t1 values (128, 200, 1000, 'newton')", noEvents},
		{"insert into t1 values (5, 200, 2000, 'kepler')", noEvents},
		{"insert into t1 values (129, 200, 1000, 'kepler')", noEvents},
		{"commit", nil},
	}}
	ts.Run()
}

// TestGeneratedColumns just confirms that generated columns are sent in a vstream as expected
func TestGeneratedColumns(t *testing.T) {
	ts := &TestSpec{
		t: t,
		ddls: []string{
			"create table t1(id int, val varbinary(6), val2 varbinary(6) as (concat(id, val)), val3 varbinary(6) as (concat(val, id)), id2 int, primary key(id))",
		},
		options: &TestSpecOptions{
			customFieldEvents: true,
		},
	}
	defer ts.Close()

	ts.Init()

	fe := &TestFieldEvent{
		table: "t1",
		db:    testenv.DBName,
		cols: []*TestColumn{
			{name: "id", dataType: "INT32", colType: "int(11)", len: 11, collationID: 63},
			{name: "val", dataType: "VARBINARY", colType: "varbinary(6)", len: 6, collationID: 63},
			{name: "val2", dataType: "VARBINARY", colType: "varbinary(6)", len: 6, collationID: 63},
			{name: "val3", dataType: "VARBINARY", colType: "varbinary(6)", len: 6, collationID: 63},
			{name: "id2", dataType: "INT32", colType: "int(11)", len: 11, collationID: 63},
		},
	}

	ts.tests = [][]*TestQuery{{
		{"begin", nil},
		{"insert into t1(id, val, id2) values (1, 'aaa', 10)", []TestRowEvent{
			{event: fe.String()},
			{spec: &TestRowEventSpec{table: "t1", changes: []TestRowChange{{after: []string{"1", "aaa", "1aaa", "aaa1", "10"}}}}},
		}},
		{"insert into t1(id, val, id2) values (2, 'bbb', 20)", []TestRowEvent{
			{spec: &TestRowEventSpec{table: "t1", changes: []TestRowChange{{after: []string{"2", "bbb", "2bbb", "bbb2", "20"}}}}},
		}},
		{"commit", nil},
	}}
	ts.Run()
}

// TestGeneratedInvisiblePrimaryKey validates that generated invisible primary keys are sent in row events.
func TestGeneratedInvisiblePrimaryKey(t *testing.T) {
	if !env.HasCapability(testenv.ServerCapabilityGeneratedInvisiblePrimaryKey) {
		t.Skip("skipping test as server does not support generated invisible primary keys")
	}

	execStatement(t, "SET @@session.sql_generate_invisible_primary_key=ON")
	defer execStatement(t, "SET @@session.sql_generate_invisible_primary_key=OFF")
	ts := &TestSpec{
		t: t,
		ddls: []string{
			"create table t1(val varbinary(6))",
		},
		options: nil,
	}
	defer ts.Close()

	ts.Init()

	fe := &TestFieldEvent{
		table: "t1",
		db:    testenv.DBName,
		cols: []*TestColumn{
			{name: "my_row_id", dataType: "UINT64", colType: "bigint unsigned", len: 20, collationID: 63},
			{name: "val", dataType: "VARBINARY", colType: "varbinary(6)", len: 6, collationID: 63},
		},
	}

	ts.tests = [][]*TestQuery{{
		{"begin", nil},
		{"insert into t1 values ('aaa')", []TestRowEvent{
			{event: fe.String()},
			{spec: &TestRowEventSpec{table: "t1", changes: []TestRowChange{{after: []string{"1", "aaa"}}}}},
		}},
		{"update t1 set val = 'bbb' where my_row_id = 1", []TestRowEvent{
			{spec: &TestRowEventSpec{table: "t1", changes: []TestRowChange{{before: []string{"1", "aaa"}, after: []string{"1", "bbb"}}}}},
		}},
		{"commit", nil},
	}}
	ts.Run()
}

func TestFilteredInOperator(t *testing.T) {
	ts := &TestSpec{
		t: t,
		ddls: []string{
			"create table t1(id1 int, id2 int, val varbinary(128), primary key(id1))",
		},
		options: &TestSpecOptions{
			filter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{
					Match:  "t1",
					Filter: "select id1, val from t1 where val in ('eee', 'bbb', 'ddd') and id1 in (4, 5)",
				}},
			},
		},
	}
	defer ts.Close()
	ts.Init()
	ts.fieldEvents["t1"].cols[1].skip = true
	ts.tests = [][]*TestQuery{{
		{"begin", nil},
		{"insert into t1 values (1, 100, 'aaa')", noEvents},
		{"insert into t1 values (2, 200, 'bbb')", noEvents},
		{"insert into t1 values (3, 100, 'ccc')", noEvents},
		{"insert into t1 values (4, 200, 'ddd')", nil},
		{"insert into t1 values (5, 200, 'eee')", nil},
		{"commit", nil},
	}}
	ts.Run()
}

func TestFilteredBetweenOperator(t *testing.T) {
	testCases := []struct {
		name        string
		filter      string
		testQueries []*TestQuery
	}{
		{
			name:   "between-int",
			filter: "select id1, val from t1 where id1 between 2 and 5",
			testQueries: []*TestQuery{
				{"begin", nil},
				{"insert into t1 values (1, 100, 'aaa')", noEvents},
				{"insert into t1 values (2, 200, 'bbb')", nil},
				{"insert into t1 values (3, 100, 'ccc')", nil},
				{"insert into t1 values (4, 200, 'ddd')", nil},
				{"insert into t1 values (5, 200, 'eee')", nil},
				{"insert into t1 values (6, 200, 'fff')", noEvents},
				{"commit", nil},
			},
		},
		{
			name:   "between-varchar",
			filter: "select id1, val from t1 where val between 'c' and 'e'",
			testQueries: []*TestQuery{
				{"begin", nil},
				{"insert into t1 values (1, 100, 'a')", noEvents},
				{"insert into t1 values (2, 200, 'b')", noEvents},
				{"insert into t1 values (3, 100, 'c')", nil},
				{"insert into t1 values (4, 200, 'd')", nil},
				{"insert into t1 values (5, 200, 'e')", nil},
				{"insert into t1 values (6, 200, 'f')", noEvents},
				{"commit", nil},
			},
		},
		{
			name:   "not-between-int",
			filter: "select id1, val from t1 where id1 not between 3 and 5",
			testQueries: []*TestQuery{
				{"begin", nil},
				{"insert into t1 values (1, 100, 'aaa')", nil},
				{"insert into t1 values (2, 200, 'bbb')", nil},
				{"insert into t1 values (3, 100, 'ccc')", noEvents},
				{"insert into t1 values (4, 200, 'ddd')", noEvents},
				{"insert into t1 values (5, 200, 'eee')", noEvents},
				{"insert into t1 values (6, 200, 'fff')", nil},
				{"commit", nil},
			},
		},
		{
			name:   "not-between-varchar",
			filter: "select id1, val from t1 where val not between 'b' and 'e'",
			testQueries: []*TestQuery{
				{"begin", nil},
				{"insert into t1 values (1, 100, 'a')", nil},
				{"insert into t1 values (2, 200, 'b')", noEvents},
				{"insert into t1 values (3, 100, 'c')", noEvents},
				{"insert into t1 values (4, 200, 'd')", noEvents},
				{"insert into t1 values (5, 200, 'e')", noEvents},
				{"insert into t1 values (6, 200, 'f')", nil},
				{"insert into t1 values (7, 100, 'g')", nil},
				{"commit", nil},
			},
		},
		{
			name:   "between-and-not-between",
			filter: "select id1, val from t1 where id1 between 2 and 6 and val not between 'd' and 'f'",
			testQueries: []*TestQuery{
				{"begin", nil},
				{"insert into t1 values (1, 100, 'a')", noEvents},
				{"insert into t1 values (2, 200, 'b')", nil},
				{"insert into t1 values (3, 100, 'c')", nil},
				{"insert into t1 values (4, 200, 'd')", noEvents},
				{"insert into t1 values (5, 200, 'e')", noEvents},
				{"insert into t1 values (6, 200, 'f')", noEvents},
				{"insert into t1 values (7, 100, 'g')", noEvents},
				{"commit", nil},
			},
		},
		{
			name:   "between-and-not-between-and-additional-compare",
			filter: "select id1, val from t1 where id1 between 2 and 10 and id1 != 9 and val not between 'd' and 'f' and val in ('a','e')",
			testQueries: []*TestQuery{
				{"begin", nil},
				{"insert into t1 values (1, 100, 'a')", noEvents},
				{"insert into t1 values (2, 200, 'b')", noEvents},
				{"insert into t1 values (3, 100, 'c')", noEvents},
				{"insert into t1 values (4, 200, 'd')", noEvents},
				{"insert into t1 values (5, 200, 'e')", noEvents},
				{"insert into t1 values (6, 200, 'f')", noEvents},
				{"insert into t1 values (7, 100, 'g')", noEvents},
				{"insert into t1 values (8, 100, 'a')", nil},
				{"insert into t1 values (9, 100, 'a')", noEvents},
				{"commit", nil},
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ts := &TestSpec{
				t: t,
				ddls: []string{
					"create table t1(id1 int, id2 int, val varbinary(128), primary key(id1))",
				},
				options: &TestSpecOptions{
					filter: &binlogdatapb.Filter{
						Rules: []*binlogdatapb.Rule{{
							Match:  "t1",
							Filter: tc.filter,
						}},
					},
				},
			}
			defer ts.Close()
			ts.Init()
			ts.fieldEvents["t1"].cols[1].skip = true
			ts.tests = [][]*TestQuery{tc.testQueries}
			ts.Run()
		})
	}
}

func TestFilteredIsNullOperator(t *testing.T) {
	testCases := []struct {
		name        string
		filter      string
		testQueries []*TestQuery
	}{
		{
			name:   "is-null",
			filter: "select id1, val from t1 where val is null",
			testQueries: []*TestQuery{
				{"begin", nil},
				{"insert into t1 values (1, 100, 'aaa')", noEvents},
				{"insert into t1 values (2, 200, 'bbb')", noEvents},
				{"insert into t1 values (3, 100, 'ccc')", noEvents},
				{"insert into t1 values (4, 200, NULL)", nil},
				{"insert into t1 values (5, 200, NULL)", nil},
				{"commit", nil},
			},
		},
		{
			name:   "is-null-and-is-not-null",
			filter: "select id1, val from t1 where val is null and id2 is not null",
			testQueries: []*TestQuery{
				{"begin", nil},
				{"insert into t1 values (1, 100, 'aaa')", noEvents},
				{"insert into t1 values (2, 200, 'bbb')", noEvents},
				{"insert into t1 values (3, 100, NULL)", nil},
				{"insert into t1 values (4, NULL, NULL)", noEvents},
				{"insert into t1 values (5, 200, NULL)", nil},
				{"commit", nil},
			},
		},
		{
			name:   "is-null-and-other-op",
			filter: "select id1, val from t1 where val is null and id1 != 4 and id2 not between 100 and 150",
			testQueries: []*TestQuery{
				{"begin", nil},
				{"insert into t1 values (1, 100, 'd')", noEvents},
				{"insert into t1 values (2, 200, 'e')", noEvents},
				{"insert into t1 values (3, 100, NULL)", noEvents},
				{"insert into t1 values (4, 200, NULL)", noEvents},
				{"insert into t1 values (5, 200, NULL)", nil},
				{"commit", nil},
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ts := &TestSpec{
				t: t,
				ddls: []string{
					"create table t1(id1 int, id2 int, val varbinary(128), primary key(id1))",
				},
				options: &TestSpecOptions{
					filter: &binlogdatapb.Filter{
						Rules: []*binlogdatapb.Rule{{
							Match:  "t1",
							Filter: tc.filter,
						}},
					},
				},
			}
			defer ts.Close()
			ts.Init()
			ts.fieldEvents["t1"].cols[1].skip = true
			ts.tests = [][]*TestQuery{tc.testQueries}
			ts.Run()
		})
	}
}

func TestUVStreamerNoCopyWithGTID(t *testing.T) {
	execStatements(t, []string{
		"create table t1(id int, val varchar(128), primary key(id))",
		"insert into t1 values (1, 'val1')",
	})
	defer execStatements(t, []string{
		"drop table t1",
	})
	ctx := t.Context()
	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "t1",
			Filter: "select * from t1",
		}},
	}
	pos := primaryPosition(t)
	options := &binlogdatapb.VStreamOptions{
		TablesToCopy: []string{"t1"},
	}
	uvs := newUVStreamer(ctx, engine, env.Dbcfgs.DbaWithDB(), env.SchemaEngine, pos,
		nil, filter, testLocalVSchema, throttlerapp.VStreamerName,
		func([]*binlogdatapb.VEvent) error { return nil }, options)
	err := uvs.init()
	require.NoError(t, err)
	require.Empty(t, uvs.plans, "Should not build table plans when startPos is set")
}

// TestMinimalSchemaEnumSetColumnTypeLifecycle follows the ENUM/SET column type
// definitions captured for schema version tracking through their full
// lifecycle (issue #20175): the marshalled schema is enriched with the full
// type definition of every ENUM and SET column — including binary-collation
// ones, which report as BINARY in field metadata and so must be matched by
// name — and once the live schema diverges, getFields preserves the historical
// definitions (whether the live column was modified or dropped) so that the
// integer-to-string mappings for historical ROW events can still be built.
func TestMinimalSchemaEnumSetColumnTypeLifecycle(t *testing.T) {
	ctx := t.Context()
	// The column attributes that the marshalled schema carries are only
	// fetched when schema version tracking is enabled.
	env.TabletEnv.Config().TrackSchemaVersions = true
	defer func() { env.TabletEnv.Config().TrackSchemaVersions = false }()
	const tableName = "enum_set_lifecycle"
	execStatements(t, []string{
		"create table " + tableName + "(id int, plan enum('free','standard') not null, " +
			"roles set('admin','user') not null, " +
			"bin_plan enum('gold','silver') collate utf8mb4_bin not null, " +
			"bin_roles set('a','b') collate utf8mb4_bin not null, " +
			"n int, primary key(id))",
	})
	defer execStatements(t, []string{"drop table " + tableName})
	require.NoError(t, env.SchemaEngine.Reload(ctx))

	// Phase 1: the marshalled schema carries the type definition of every
	// ENUM/SET column and of nothing else. The binary-collation columns
	// report as BINARY in field metadata, yet are still recorded.
	blob, err := env.SchemaEngine.MarshalMinimalSchema()
	require.NoError(t, err)
	ms := &binlogdatapb.MinimalSchema{}
	require.NoError(t, ms.UnmarshalVT(blob))

	var table *binlogdatapb.MinimalTable
	for _, mt := range ms.Tables {
		if mt.Name == tableName {
			table = mt
			break
		}
	}
	require.NotNil(t, table, "%s not found in marshalled schema", tableName)

	fieldTypes := make(map[string]querypb.Type)
	columnTypes := make(map[string]string)
	for _, f := range table.Fields {
		fieldTypes[f.Name] = f.Type
		columnTypes[f.Name] = f.ColumnType
	}
	require.Equal(t, querypb.Type_BINARY, fieldTypes["bin_plan"], "binary-collation ENUM should report as BINARY in field metadata")
	require.Equal(t, querypb.Type_BINARY, fieldTypes["bin_roles"], "binary-collation SET should report as BINARY in field metadata")
	require.Equal(t, map[string]string{
		"id":        "",
		"plan":      "enum('free','standard')",
		"roles":     "set('admin','user')",
		"bin_plan":  "enum('gold','silver')",
		"bin_roles": "set('a','b')",
		"n":         "",
	}, columnTypes)

	// Phase 2: the live schema diverges — the regular columns' definitions
	// change and the binary-collation columns are dropped. getFields must
	// preserve the historical definitions in both cases: a still-existing
	// column's live definition must not overwrite the tracked one, and a
	// dropped column has no live definition to consult at all.
	execStatements(t, []string{
		"alter table " + tableName + " modify plan enum('free','basic','standard') not null, " +
			"modify roles set('admin','ops','user') not null, " +
			"drop column bin_plan, drop column bin_roles",
	})

	cp := env.Dbcfgs.DbaWithDB()
	fields, err := getFields(ctx, cp, env.SchemaEngine, tableName, cp.DBName(), table.Fields)
	require.NoError(t, err)

	columnTypes = make(map[string]string)
	for _, f := range fields {
		columnTypes[f.Name] = f.ColumnType
	}
	require.Equal(t, "enum('free','standard')", columnTypes["plan"])
	require.Equal(t, "set('admin','user')", columnTypes["roles"])
	require.Equal(t, "enum('gold','silver')", columnTypes["bin_plan"])
	require.Equal(t, "set('a','b')", columnTypes["bin_roles"])

	// Phase 3: the integer-to-string mappings for a historical ROW event can
	// be built from the preserved definitions. For the binary-collation
	// columns the binlog TableMap metadata carries the real column type in
	// the high byte.
	metadata := make([]uint16, len(fields))
	colIdx := make(map[string]int)
	for i, f := range fields {
		colIdx[f.Name] = i
		switch f.Name {
		case "bin_plan":
			metadata[i] = mysqlbinlog.TypeEnum<<8 | 1
		case "bin_roles":
			metadata[i] = mysqlbinlog.TypeSet<<8 | 1
		}
	}
	plan := &Plan{}
	require.NoError(t, addEnumAndSetMappingstoPlan(env.SchemaEngine.Environment(), plan, fields, metadata))
	assert.Equal(t, map[int]string{1: "free", 2: "standard"}, plan.EnumSetValuesMap[colIdx["plan"]])
	assert.Equal(t, map[int]string{1: "admin", 2: "user"}, plan.EnumSetValuesMap[colIdx["roles"]])
	assert.Equal(t, map[int]string{1: "gold", 2: "silver"}, plan.EnumSetValuesMap[colIdx["bin_plan"]])
	assert.Equal(t, map[int]string{1: "a", 2: "b"}, plan.EnumSetValuesMap[colIdx["bin_roles"]])
}

// TestAddEnumAndSetMappingsActionableError confirms that when an ENUM/SET column
// has no usable type definition (e.g. it was dropped and no tracked schema
// version supplies it), the failure names the likely cause and the
// --track-schema-versions requirement instead of an opaque empty value.
func TestAddEnumAndSetMappingsActionableError(t *testing.T) {
	cols := []*querypb.Field{
		{Name: "plan", Type: querypb.Type_ENUM, ColumnType: ""},
	}
	metadata := []uint16{0}
	err := addEnumAndSetMappingstoPlan(env.SchemaEngine.Environment(), &Plan{}, cols, metadata)
	require.Error(t, err)
	require.ErrorContains(t, err, "enum or set column plan does not have valid string values")
	assert.ErrorContains(t, err, "--track-schema-versions")
}

// TestBuildSetStringValue64thMember verifies that a SET column with the maximum
// of 64 members does not drop its 64th value when converted to a string. The
// 64th member is stored as bit 1<<63 in the bitmap.
func TestBuildSetStringValue64thMember(t *testing.T) {
	// A 64-member SET, mapping keyed 1..64 as ParseEnumOrSetTokensMap builds it.
	setValues := make(map[int]string, 64)
	for i := 1; i <= 64; i++ {
		setValues[i] = fmt.Sprintf("v%d", i)
	}
	plan := &streamerPlan{
		Plan: &Plan{
			Table: &Table{
				Name:   "t",
				Fields: []*querypb.Field{{Name: "s", Type: querypb.Type_SET}},
			},
			EnumSetValuesMap: map[int]map[int]string{0: setValues},
		},
	}

	// A stored value with member 1 and member 64 set (member k -> bit k-1).
	value := sqltypes.NewUint64(uint64(1)<<0 | uint64(1)<<63)
	got, err := buildSetStringValue(env.SchemaEngine.Environment(), plan, 0, value)
	require.NoError(t, err)
	assert.Equal(t, "v1,v64", got.ToString())
}

// TestEventGTIDAcrossBinlogRotation checks that every event of a transaction
// carries that transaction's own GTID in EventGtid, both for back-to-back
// transactions in one binlog file and across a binlog rotation, where the
// vstreamer clears its current GTID.
func TestEventGTIDAcrossBinlogRotation(t *testing.T) {
	execStatement(t, "create table event_gtid_rotation(id int, val varbinary(128), primary key(id))")
	defer execStatement(t, "drop table event_gtid_rotation")

	decode := func(pos string) replication.Position {
		t.Helper()
		p, err := replication.DecodePosition(pos)
		require.NoError(t, err)
		return p
	}
	startPos := primaryPosition(t)
	positions := []replication.Position{decode(startPos)}

	execStatement(t, "insert into event_gtid_rotation values (1, 'aaa')")
	positions = append(positions, decode(primaryPosition(t)))
	execStatement(t, "insert into event_gtid_rotation values (2, 'bbb')")
	positions = append(positions, decode(primaryPosition(t)))
	execStatement(t, "flush binary logs")
	execStatement(t, "insert into event_gtid_rotation values (3, 'ccc')")
	positions = append(positions, decode(primaryPosition(t)))

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "event_gtid_rotation",
			Filter: "select * from event_gtid_rotation",
		}},
	}
	wg, ch := startStream(ctx, t, filter, startPos, nil)
	defer wg.Wait()
	defer cancel()

	var trx [][]*binlogdatapb.VEvent
	var cur []*binlogdatapb.VEvent
	for len(trx) < len(positions)-1 {
		select {
		case evs, ok := <-ch:
			require.True(t, ok, "stream ended after %d transactions", len(trx))
			for _, ev := range evs {
				if ev.Type == binlogdatapb.VEventType_HEARTBEAT {
					continue
				}
				cur = append(cur, ev)
				if ev.Type == binlogdatapb.VEventType_COMMIT {
					trx = append(trx, cur)
					cur = nil
				}
			}
		case <-ctx.Done():
			require.FailNow(t, "timed out", "got %d transactions: %v", len(trx), trx)
		}
	}

	flavor := positions[0].GTIDSet.Flavor()
	seen := make(map[string]bool)
	for i, events := range trx {
		before, after := positions[i], positions[i+1]
		gtid := events[0].EventGtid
		require.NotEmpty(t, gtid, "transaction %d: first event %v has no EventGtid", i, events[0])
		parsed, err := replication.ParseGTID(flavor, gtid)
		require.NoError(t, err)
		require.True(t, after.GTIDSet.ContainsGTID(parsed), "transaction %d: %s is not in %s", i, gtid, after)
		require.False(t, before.GTIDSet.ContainsGTID(parsed), "transaction %d: %s is already in %s", i, gtid, before)

		sawRow := false
		for _, ev := range events {
			require.Equal(t, gtid, ev.EventGtid, "transaction %d: %v event", i, ev.Type)
			sawRow = sawRow || ev.Type == binlogdatapb.VEventType_ROW
		}
		require.True(t, sawRow, "transaction %d has no ROW event: %v", i, events)
		require.False(t, seen[gtid], "transaction %d reuses %s", i, gtid)
		seen[gtid] = true
	}
}

// TestTableMapRejectedTableCache checks that the TABLE_MAP events of a table
// the filter rejects, and of a table with a plan, are skipped after reading
// only their names, and that an id reused for another table is parsed again:
// one of the keyspace's tables gets its FIELD event.
func TestTableMapRejectedTableCache(t *testing.T) {
	ctx := t.Context()
	execStatements(t, []string{"create table accepted (id int primary key)"})
	t.Cleanup(func() { execStatements(t, []string{"drop table accepted"}) })
	require.NoError(t, engine.se.Reload(ctx))
	pos, err := replication.DecodePosition(primaryPosition(t))
	require.NoError(t, err)
	format := mysql.NewMySQL56BinlogFormat()
	vs := &vstreamer{
		ctx: ctx,
		se:  engine.se,
		cp:  env.Dbcfgs.AppWithDB(),
		vse: engine,
		pos: pos,
		filter: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{Match: "accepted", Filter: "select * from accepted"}},
		},
		vschema:  engine.lvschema,
		plans:    make(map[uint64]*streamerPlan),
		rejected: make(map[uint64]string),
		format:   format,
	}
	keyspaceDB := vs.cp.DBName()
	stream := mysql.NewFakeBinlogStream()
	// tableMap returns a TABLE_MAP event; with corrupt set, the names parse but
	// the column definitions don't.
	tableMap := func(id uint64, database, name string, corrupt bool) mysql.BinlogEvent {
		ev := mysql.NewTableMapEvent(format, stream, id, &mysql.TableMap{
			Database:  database,
			Name:      name,
			Types:     []byte{mysqlbinlog.TypeLong},
			CanBeNull: mysql.NewServerBitmap(1),
			Metadata:  []uint16{0},
		})
		if !corrupt {
			return ev
		}
		raw := slices.Clone(ev.Bytes())
		// The metadata length follows the id, flags, names and the one column type.
		raw[int(format.HeaderLength)+6+2+1+len(database)+1+1+len(name)+1+1+1] = 5
		return mysql.NewMysql56BinlogEvent(raw)
	}
	parse := func(ev mysql.BinlogEvent) []*binlogdatapb.VEvent {
		t.Helper()
		vevents, err := vs.parseEvent(ev, nil)
		require.NoError(t, err)
		return vevents
	}

	_, err = vs.parseEvent(tableMap(6, keyspaceDB, "rejected", true), nil)
	require.Error(t, err, "a table seen for the first time is parsed")

	assert.Empty(t, parse(tableMap(7, keyspaceDB, "rejected", false)))
	assert.Equal(t, map[uint64]string{7: "rejected"}, vs.rejected)
	assert.Empty(t, parse(tableMap(7, keyspaceDB, "rejected", true)), "the rejection is cached")

	// The id now names a table of another database.
	assert.Empty(t, parse(tableMap(7, "other_db", "rejected", false)))
	assert.Empty(t, vs.rejected)
	assert.Contains(t, vs.plans, uint64(7))
	assert.Nil(t, vs.plans[7])

	// The id now names an accepted table, as after a MySQL restart.
	assert.Empty(t, parse(tableMap(8, keyspaceDB, "rejected", false)))
	vevents := parse(tableMap(8, keyspaceDB, "accepted", false))
	require.Len(t, vevents, 1)
	assert.Equal(t, binlogdatapb.VEventType_FIELD, vevents[0].Type)
	assert.Equal(t, "accepted", vevents[0].FieldEvent.TableName)
	assert.Empty(t, vs.rejected)
	assert.Empty(t, parse(tableMap(8, keyspaceDB, "accepted", true)), "the plan is cached")

	for id := range uint64(maxRejectedTables + 1) {
		parse(tableMap(100+id, keyspaceDB, "rejected", false))
	}
	assert.Len(t, vs.rejected, 1, "the cache is cleared when full")
}
