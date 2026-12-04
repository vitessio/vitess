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

package vreplication

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	vttablet "vitess.io/vitess/go/vt/vttablet/common"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/vstreamer/testenv"

	"vitess.io/vitess/go/vt/log"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/binlog/binlogplayer"
	"vitess.io/vitess/go/vt/log/logtest"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	qh "vitess.io/vitess/go/vt/vttablet/tabletmanager/vreplication/queryhistory"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/throttlerapp"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/vstreamer"
)

func TestNewCopyWorkerFactoryUsesMaxQuerySize(t *testing.T) {
	stats := binlogplayer.NewStats()
	dbClient := binlogplayer.NewMockDBClient(t)
	vr := &vreplicator{
		dbClient: newVDBClient(dbClient, stats, vttablet.DefaultVReplicationConfig.RelayLogMaxItems),
		stats:    stats,
	}

	workerFactory := newVCopier(vr).newCopyWorkerFactory(1, 123)
	worker, err := workerFactory(t.Context())
	require.NoError(t, err)
	require.NotNil(t, worker)
	assert.Equal(t, int64(123), worker.maxQuerySize)
	assert.Same(t, vr.dbClient, worker.vdbClient)
}

func TestPlayerCopyRespectsMaxQuerySize(t *testing.T) {
	testVcopierTestCases(t, testPlayerCopyRespectsMaxQuerySize, commonVcopierTestCases())
}

func testPlayerCopyRespectsMaxQuerySize(t *testing.T) {
	defer deleteTablet(addTablet(100))

	reset := vstreamer.AdjustPacketSize(1 << 20)
	defer reset()

	ctx := t.Context()
	qr, err := env.Mysqld.FetchSuperQuery(ctx, "select @@global.max_allowed_packet")
	require.NoError(t, err)
	originalMaxAllowedPacket, err := qr.Rows[0][0].ToInt64()
	require.NoError(t, err)

	val1 := strings.Repeat("a", 350)
	val2 := strings.Repeat("b", 350)
	val3 := strings.Repeat("c", 350)

	execStatements(t, []string{
		"create table src(id int, val varchar(512), primary key(id))",
		fmt.Sprintf("create table %s.dst(id int, val varchar(512), primary key(id))", vrepldb),
		fmt.Sprintf("insert into src values(1, '%s')", val1),
		fmt.Sprintf("insert into src values(2, '%s')", val2),
		fmt.Sprintf("insert into src values(3, '%s')", val3),
		"set @@global.max_allowed_packet=1024",
	})
	defer execStatements(t, []string{
		fmt.Sprintf("set @@global.max_allowed_packet=%d", originalMaxAllowedPacket),
		"drop table src",
		fmt.Sprintf("drop table %s.dst", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "dst",
			Filter: "select * from src",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}

	query := binlogplayer.CreateVReplicationState("test", bls, "", binlogdatapb.VReplicationWorkflowState_Init, playerEngine.dbName, 0, 0)
	vrqr, err := playerEngine.Exec(query)
	require.NoError(t, err)

	t.Cleanup(func() {
		query := fmt.Sprintf("delete from _vt.vreplication where id = %d", vrqr.InsertID)
		_, err := playerEngine.Exec(query)
		require.NoError(t, err)
		expectDeleteQueries(t)
		playerEngine.Close()
		playerEngine.Open(context.WithoutCancel(t.Context()))
	})

	expectNontxQueries(t, qh.Expect(
		"/insert into _vt.vreplication",
		"/update _vt.vreplication set message='Picked source tablet.*",
		"/insert into _vt.copy_state",
		"/update _vt.vreplication set state='Copying'",
		fmt.Sprintf("insert into dst(id,val) values (1,'%s'), (2,'%s')", val1, val2),
		fmt.Sprintf("insert into dst(id,val) values (3,'%s')", val3),
		"/insert into _vt.copy_state",
		"/delete cs, pca from _vt.copy_state as cs left join _vt.post_copy_action as pca on cs.vrepl_id=pca.vrepl_id and cs.table_name=pca.table_name.*dst",
		"/update _vt.vreplication set state='Running",
	), recvTimeout)

	expectData(t, "dst", [][]string{
		{"1", val1},
		{"2", val2},
		{"3", val3},
	})
}

// TestPlayerCopyTablesJSONStreamSQL verifies that JSON values round-trip correctly through MySQL
// when using the streaming JSON_OBJECT/JSON_ARRAY SQL encoding path.
func TestPlayerCopyTablesJSONStreamSQL(t *testing.T) {
	testVcopierTestCases(t, testPlayerCopyTablesJSONStreamSQL, commonVcopierTestCases())
}

func testPlayerCopyTablesJSONStreamSQL(t *testing.T) {
	defer deleteTablet(addTablet(100))

	execStatements(t, []string{
		"create table src(id int, j json, primary key(id))",
		fmt.Sprintf("create table %s.dst(id int, j json, primary key(id))", vrepldb),
		`insert into src values(1, '{"foo": "bar"}')`,
		`insert into src values(2, JSON_ARRAY(123456789012345678901234567890, "abcd"))`,
		`insert into src values(3, '{"flag": true, "items": [1, false, null]}')`,
		`insert into src values(4, '{"val": 1.5}')`,
		`insert into src values(5, 'null')`,
		`insert into src values(6, null)`,
		`insert into src values(7, '{}')`,
		`insert into src values(8, '[]')`,
		`insert into src values(9, '{"keywordSourceId": 930701976723823}')`,
	})
	defer execStatements(t, []string{
		"drop table src",
		fmt.Sprintf("drop table %s.dst", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "dst",
			Filter: "select * from src",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}

	query := binlogplayer.CreateVReplicationState("test", bls, "", binlogdatapb.VReplicationWorkflowState_Init, playerEngine.dbName, 0, 0)
	qr, err := playerEngine.Exec(query)
	require.NoError(t, err)

	t.Cleanup(func() {
		query := fmt.Sprintf("delete from _vt.vreplication where id = %d", qr.InsertID)
		_, err := playerEngine.Exec(query)
		require.NoError(t, err)
		expectDeleteQueries(t)
		playerEngine.Close()
		playerEngine.Open(context.WithoutCancel(t.Context()))
	})

	expectNontxQueries(t, qh.Expect(
		"/insert into _vt.vreplication",
		"/update _vt.vreplication set message='Picked source tablet.*",
		"/insert into _vt.copy_state",
		"/update _vt.vreplication set state='Copying'",
		"/insert into dst",
		"/insert into _vt.copy_state",
		"/delete cs, pca from _vt.copy_state as cs left join _vt.post_copy_action as pca on cs.vrepl_id=pca.vrepl_id and cs.table_name=pca.table_name.*dst",
		"/update _vt.vreplication set state='Running",
	), recvTimeout)

	expectData(t, "dst", [][]string{
		{"1", `{"foo": "bar"}`},
		{"2", `[123456789012345678901234567890, "abcd"]`},
		{"3", `{"flag": true, "items": [1, false, null]}`},
		{"4", `{"val": 1.5}`},
		{"5", "null"},
		{"6", ""},
		{"7", "{}"},
		{"8", "[]"},
		{"9", `{"keywordSourceId": 930701976723823}`},
	})
}

type vcopierTestCase struct {
	vreplicationExperimentalFlags     int64
	vreplicationParallelInsertWorkers int
}

func commonVcopierTestCases() []vcopierTestCase {
	return []vcopierTestCase{
		// Default experimental flags.
		{
			vreplicationExperimentalFlags: vttablet.DefaultVReplicationConfig.ExperimentalFlags,
		},
		// Parallel bulk inserts enabled with 4 workers.
		{
			vreplicationExperimentalFlags:     vttablet.DefaultVReplicationConfig.ExperimentalFlags,
			vreplicationParallelInsertWorkers: 4,
		},
	}
}

func testVcopierTestCases(t *testing.T, test func(*testing.T), cases []vcopierTestCase) {
	oldVreplicationExperimentalFlags := vttablet.DefaultVReplicationConfig.ExperimentalFlags
	oldVreplicationParallelInsertWorkers := vttablet.DefaultVReplicationConfig.ParallelInsertWorkers
	// Extra reset at the end in case we return prematurely.
	defer func() {
		vttablet.DefaultVReplicationConfig.ExperimentalFlags = oldVreplicationExperimentalFlags
		vttablet.DefaultVReplicationConfig.ParallelInsertWorkers = oldVreplicationParallelInsertWorkers
	}()

	for _, tc := range cases {
		// Set test flags.
		vttablet.DefaultVReplicationConfig.ExperimentalFlags = tc.vreplicationExperimentalFlags
		vttablet.DefaultVReplicationConfig.ParallelInsertWorkers = tc.vreplicationParallelInsertWorkers
		// Run test case.
		t.Run(
			fmt.Sprintf(
				"%s=%d,vreplication_parallel_insert_workers=%d", "vreplication-experimental-flags",
				tc.vreplicationExperimentalFlags, tc.vreplicationParallelInsertWorkers,
			),
			test,
		)
		// Reset.
		vttablet.DefaultVReplicationConfig.ExperimentalFlags = oldVreplicationExperimentalFlags
		vttablet.DefaultVReplicationConfig.ParallelInsertWorkers = oldVreplicationParallelInsertWorkers
	}
}

func TestPlayerCopyCharPK(t *testing.T) {
	testVcopierTestCases(t, testPlayerCopyCharPK, commonVcopierTestCases())
}

func testPlayerCopyCharPK(t *testing.T) {
	defer deleteTablet(addTablet(100))

	reset := vstreamer.AdjustPacketSize(1)
	defer reset()

	savedCopyPhaseDuration := vttablet.DefaultVReplicationConfig.CopyPhaseDuration
	// copyPhaseDuration should be low enough to have time to send one row.
	vttablet.DefaultVReplicationConfig.CopyPhaseDuration = 500 * time.Millisecond
	defer func() { vttablet.DefaultVReplicationConfig.CopyPhaseDuration = savedCopyPhaseDuration }()

	savedWaitRetryTime := waitRetryTime
	// waitRetry time should be very low to cause the wait loop to execute multiple times.
	waitRetryTime = 10 * time.Millisecond
	defer func() { waitRetryTime = savedWaitRetryTime }()

	execStatements(t, []string{
		"create table src(idc binary(2), val int, primary key(idc))",
		"insert into src values('a', 1), ('c', 2)",
		fmt.Sprintf("create table %s.dst(idc binary(2), val int, primary key(idc))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table src",
		fmt.Sprintf("drop table %s.dst", vrepldb),
	})

	count := 0
	vstreamRowsSendHook = func(ctx context.Context) {
		defer func() { count++ }()
		// Allow the first two calls to go through: field info and one row.
		if count <= 1 {
			return
		}
		// Insert a row with PK which is < the lastPK till now because of the utf8mb4 collation
		execStatements(t, []string{
			"update src set val = 3 where idc = 'a\000'",
		})
		// Wait for context to expire and then send the row.
		// This will cause the copier to abort and go back to catchup mode.
		<-ctx.Done()
		// Do this no more than once.
		vstreamRowsSendHook = nil
	}

	vstreamHook = func(context.Context) {
		// Sleeping 50ms guarantees that the catchup wait loop executes multiple times.
		// This is because waitRetryTime is set to 10ms.
		time.Sleep(50 * time.Millisecond)
		// Do this no more than once.
		vstreamHook = nil
	}

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "dst",
			Filter: "select * from src",
		}},
	}

	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}

	query := binlogplayer.CreateVReplicationState("test", bls, "", binlogdatapb.VReplicationWorkflowState_Init, playerEngine.dbName, 0, 0)
	qr, err := playerEngine.Exec(query)
	require.NoError(t, err)
	defer func() {
		query := fmt.Sprintf("delete from _vt.vreplication where id = %d", qr.InsertID)
		_, err := playerEngine.Exec(query)
		require.NoError(t, err)
		expectDeleteQueries(t)
	}()

	expectNontxQueries(t, qh.Expect(
		"/insert into _vt.vreplication",
		"/update _vt.vreplication set message='Picked source tablet.*",
		"/insert into _vt.copy_state",
		"/update _vt.vreplication set state='Copying'",
		"insert into dst(idc,val) values (_binary'a\\0',1)",
		`/insert into _vt.copy_state \(lastpk, vrepl_id, table_name\) values \(_binary'fields:{name:"idc" type:BINARY charset:63 flags:20611} rows:{lengths:2 values:"a\\\\x00"}'.*`,
		`update dst set val=3 where idc=_binary'a\0' and (_binary'a\0') <= (_binary'a\0')`,
		"insert into dst(idc,val) values (_binary'c\\0',2)",
		`/insert into _vt.copy_state \(lastpk, vrepl_id, table_name\) values \(_binary'fields:{name:"idc" type:BINARY charset:63 flags:20611} rows:{lengths:2 values:"c\\\\x00"}'.*`,
		"/delete cs, pca from _vt.copy_state as cs left join _vt.post_copy_action as pca on cs.vrepl_id=pca.vrepl_id and cs.table_name=pca.table_name.*dst",
		"/update _vt.vreplication set state='Running",
	), recvTimeout)

	expectData(t, "dst", [][]string{
		{"a\000", "3"},
		{"c\000", "2"},
	})
}

// TestPlayerCopyVarcharPKCaseInsensitive tests the copy/catchup phase for a table with a varchar primary key
// which is case insensitive.
func TestPlayerCopyVarcharPKCaseInsensitive(t *testing.T) {
	testVcopierTestCases(t, testPlayerCopyVarcharPKCaseInsensitive, commonVcopierTestCases())
}

func testPlayerCopyVarcharPKCaseInsensitive(t *testing.T) {
	defer deleteTablet(addTablet(100))

	// Set packet size low so that we send one row at a time.
	reset := vstreamer.AdjustPacketSize(1)
	defer reset()

	savedCopyPhaseDuration := vttablet.DefaultVReplicationConfig.CopyPhaseDuration
	// copyPhaseDuration should be low enough to have time to send one row.
	vttablet.DefaultVReplicationConfig.CopyPhaseDuration = 500 * time.Millisecond
	defer func() { vttablet.DefaultVReplicationConfig.CopyPhaseDuration = savedCopyPhaseDuration }()

	savedWaitRetryTime := waitRetryTime
	// waitRetry time should be very low to cause the wait loop to execute multiple times.
	waitRetryTime = 10 * time.Millisecond
	defer func() { waitRetryTime = savedWaitRetryTime }()

	execStatements(t, []string{
		"create table src(idc varchar(20), val int, primary key(idc)) character set utf8mb4 collate utf8mb4_general_ci", // Use general_ci so that we have the same behavior across 5.7 and 8.0
		"insert into src values('a', 1), ('c', 2)",
		fmt.Sprintf("create table %s.dst(idc varchar(20), val int, primary key(idc))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table src",
		fmt.Sprintf("drop table %s.dst", vrepldb),
	})

	count := 0
	vstreamRowsSendHook = func(ctx context.Context) {
		defer func() { count++ }()
		// Allow the first two calls to go through: field info and one row.
		if count <= 1 {
			return
		}
		// Insert a row with PK which is < the lastPK till now because of the utf8mb4 collation
		execStatements(t, []string{
			"insert into src values('B', 3)",
		})
		// Wait for context to expire and then send the row.
		// This will cause the copier to abort and go back to catchup mode.
		<-ctx.Done()
		// Do this no more than once.
		vstreamRowsSendHook = nil
	}

	vstreamHook = func(context.Context) {
		// Sleeping 50ms guarantees that the catchup wait loop executes multiple times.
		// This is because waitRetryTime is set to 10ms.
		time.Sleep(50 * time.Millisecond)
		// Do this no more than once.
		vstreamHook = nil
	}

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "dst",
			Filter: "select * from src",
		}},
	}

	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}

	query := binlogplayer.CreateVReplicationState("test", bls, "", binlogdatapb.VReplicationWorkflowState_Init, playerEngine.dbName, 0, 0)
	qr, err := playerEngine.Exec(query)
	require.NoError(t, err)
	defer func() {
		query := fmt.Sprintf("delete from _vt.vreplication where id = %d", qr.InsertID)
		_, err := playerEngine.Exec(query)
		require.NoError(t, err)
		expectDeleteQueries(t)
	}()

	expectNontxQueries(t, qh.Expect(
		"/insert into _vt.vreplication",
		"/update _vt.vreplication set message='Picked source tablet.*",
		"/insert into _vt.copy_state",
		"/update _vt.vreplication set state='Copying'",
		// Copy mode.
		"insert into dst(idc,val) values ('a',1)",
		`/insert into _vt.copy_state \(lastpk, vrepl_id, table_name\) values \(_binary'fields:{name:"idc" type:VARCHAR charset:45 flags:20483} rows:{lengths:1 values:"a"}'.*`,
		// Copy-catchup mode.
		`/insert into dst\(idc,val\) select 'B', 3 from dual where \( .* 'B' COLLATE .* \) <= \( .* 'a' COLLATE .* \)`,
	).Then(func(expect qh.ExpectationSequencer) qh.ExpectationSequencer {
		// Back to copy mode.
		// Inserts can happen out of order.
		// Updates must happen in order.
		// upd1 := expect.
		upd1 := expect.Then(qh.Eventually(
			"insert into dst(idc,val) values ('B',3)",
			`/insert into _vt.copy_state \(lastpk, vrepl_id, table_name\) values \(_binary'fields:{name:"idc" type:VARCHAR charset:45 flags:20483} rows:{lengths:1 values:"B"}'.*`,
		))
		upd2 := expect.Then(qh.Eventually(
			"insert into dst(idc,val) values ('c',2)",
			`/insert into _vt.copy_state \(lastpk, vrepl_id, table_name\) values \(_binary'fields:{name:"idc" type:VARCHAR charset:45 flags:20483} rows:{lengths:1 values:"c"}'.*`,
		))
		upd1.Then(upd2.Eventually())
		return upd2
	}).Then(qh.Immediately(
		"/delete cs, pca from _vt.copy_state as cs left join _vt.post_copy_action as pca on cs.vrepl_id=pca.vrepl_id and cs.table_name=pca.table_name.*dst",
		"/update _vt.vreplication set state='Running'",
	)), recvTimeout)

	expectData(t, "dst", [][]string{
		{"a", "1"},
		{"B", "3"},
		{"c", "2"},
	})
}

// TestPlayerCopyVarcharPKCaseSensitiveCollation tests the copy/catchup phase for a table with varbinary columns
// (which has a case sensitive collation with upper case alphabets below lower case in sort order)
func TestPlayerCopyVarcharCompositePKCaseSensitiveCollation(t *testing.T) {
	testVcopierTestCases(t, testPlayerCopyVarcharCompositePKCaseSensitiveCollation, commonVcopierTestCases())
}

func testPlayerCopyVarcharCompositePKCaseSensitiveCollation(t *testing.T) {
	defer deleteTablet(addTablet(100))

	reset := vstreamer.AdjustPacketSize(1)
	defer reset()

	savedCopyPhaseDuration := vttablet.DefaultVReplicationConfig.CopyPhaseDuration
	// copyPhaseDuration should be low enough to have time to send one row.
	vttablet.DefaultVReplicationConfig.CopyPhaseDuration = 500 * time.Millisecond
	defer func() { vttablet.DefaultVReplicationConfig.CopyPhaseDuration = savedCopyPhaseDuration }()

	savedWaitRetryTime := waitRetryTime
	// waitRetry time should be very low to cause the wait loop to execute multiple times.
	waitRetryTime = 10 * time.Millisecond
	defer func() { waitRetryTime = savedWaitRetryTime }()

	execStatements(t, []string{
		"create table src(id int, idc varbinary(20), idc2 varbinary(20), val int, primary key(id,idc,idc2))",
		"insert into src values(1, _binary'a', _binary'a', 1), (1, _binary'c', _binary'c', 2)",
		fmt.Sprintf("create table %s.dst(id int, idc varbinary(20), idc2 varbinary(20), val int, primary key(id,idc,idc2))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table src",
		fmt.Sprintf("drop table %s.dst", vrepldb),
	})
	env.SchemaEngine.Reload(t.Context())

	count := 0
	vstreamRowsSendHook = func(ctx context.Context) {
		defer func() { count++ }()
		// Allow the first two calls to go through: field info and one row.
		if count <= 1 {
			return
		}
		// Insert a row with PK which is < the lastPK till now because of the utf8mb4 collation
		execStatements(t, []string{
			"insert into src values(1, _binary'B', _binary'B', 3)",
		})
		// Wait for context to expire and then send the row.
		// This will cause the copier to abort and go back to catchup mode.
		<-ctx.Done()
		// Do this no more than once.
		vstreamRowsSendHook = nil
	}

	vstreamHook = func(context.Context) {
		// Sleeping 50ms guarantees that the catchup wait loop executes multiple times.
		// This is because waitRetryTime is set to 10ms.
		time.Sleep(50 * time.Millisecond)
		// Do this no more than once.
		vstreamHook = nil
	}

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "dst",
			Filter: "select * from src",
		}},
	}

	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}

	query := binlogplayer.CreateVReplicationState("test", bls, "", binlogdatapb.VReplicationWorkflowState_Init, playerEngine.dbName, 0, 0)
	qr, err := playerEngine.Exec(query)
	require.NoError(t, err)
	defer func() {
		query := fmt.Sprintf("delete from _vt.vreplication where id = %d", qr.InsertID)
		_, err := playerEngine.Exec(query)
		require.NoError(t, err)
		expectDeleteQueries(t)
	}()

	expectNontxQueries(t, qh.Expect(
		"/insert into _vt.vreplication",
		"/update _vt.vreplication set message='Picked source tablet.*",
		"/insert into _vt.copy_state",
		"/update _vt.vreplication set state='Copying'",
		// Copy mode.
		"insert into dst(id,idc,idc2,val) values (1,_binary'a',_binary'a',1)",
		`/insert into _vt.copy_state \(lastpk, vrepl_id, table_name\) values \(_binary'fields:{name:"id" type:INT32 charset:63 flags:53251} fields:{name:"idc" type:VARBINARY charset:63 flags:20611} fields:{name:"idc2" type:VARBINARY charset:63 flags:20611} rows:{lengths:1 lengths:1 lengths:1 values:"1aa"}'.*`,
		// Copy-catchup mode.
		`insert into dst(id,idc,idc2,val) select 1, _binary'B', _binary'B', 3 from dual where (1,_binary'B',_binary'B') <= (1,_binary'a',_binary'a')`,
		// Copy mode.
		"insert into dst(id,idc,idc2,val) values (1,_binary'c',_binary'c',2)",
		`/insert into _vt.copy_state \(lastpk, vrepl_id, table_name\) values \(_binary'fields:{name:"id" type:INT32 charset:63 flags:53251} fields:{name:"idc" type:VARBINARY charset:63 flags:20611} fields:{name:"idc2" type:VARBINARY charset:63 flags:20611} rows:{lengths:1 lengths:1 lengths:1 values:"1cc"}'.*`,
		// Wrap-up.
		"/delete cs, pca from _vt.copy_state as cs left join _vt.post_copy_action as pca on cs.vrepl_id=pca.vrepl_id and cs.table_name=pca.table_name.*dst",
		"/update _vt.vreplication set state='Running'",
	), recvTimeout)

	expectData(t, "dst", [][]string{
		{"1", "B", "B", "3"},
		{"1", "a", "a", "1"},
		{"1", "c", "c", "2"},
	})
}

// TestPlayerCopyTablesWithFK validates that vreplication disables foreign keys during the copy phase
func TestPlayerCopyTablesWithFK(t *testing.T) {
	testVcopierTestCases(t, testPlayerCopyTablesWithFK, commonVcopierTestCases())
}

func testPlayerCopyTablesWithFK(t *testing.T) {
	testForeignKeyQueries = true
	defer func() {
		testForeignKeyQueries = false
	}()

	defer deleteTablet(addTablet(100))

	execStatements(t, []string{
		"create table src2(id int, id2 int, primary key(id))",
		"create table src1(id int, id2 int, primary key(id), foreign key (id2) references src2(id) on delete cascade)",
		"insert into src2 values(1, 21), (2, 22)",
		"insert into src1 values(1, 1), (2, 2)",
		fmt.Sprintf("create table %s.dst2(id int, id2 int, primary key(id))", vrepldb),
		fmt.Sprintf("create table %s.dst1(id int, id2 int, primary key(id), foreign key (id2) references dst2(id) on delete cascade)", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table src1",
		fmt.Sprintf("drop table %s.dst1", vrepldb),
		"drop table src2",
		fmt.Sprintf("drop table %s.dst2", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "dst1",
			Filter: "select * from src1",
		}, {
			Match:  "dst2",
			Filter: "select * from src2",
		}},
	}

	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	query := binlogplayer.CreateVReplicationState("test", bls, "", binlogdatapb.VReplicationWorkflowState_Init, playerEngine.dbName, 0, 0)
	qr, err := playerEngine.Exec(query)
	require.NoError(t, err)

	expectDBClientQueries(t, qh.Expect(
		"/insert into _vt.vreplication",
		"/update _vt.vreplication set message='Picked source tablet.*",
		"select @@foreign_key_checks",
		// Create the list of tables to copy and transition to Copying state.
		"begin",
		"/insert into _vt.copy_state",
		"/update _vt.vreplication set state='Copying'",
		"commit",
		"set @@session.foreign_key_checks=0",
		// The first fast-forward has no starting point. So, it just saves the current position.
		"/update _vt.vreplication set pos=",
	).Then(func(expect qh.ExpectationSequencer) qh.ExpectationSequencer {
		// With parallel inserts, new db client connects are created on-the-fly.
		if vttablet.DefaultVReplicationConfig.ParallelInsertWorkers > 1 {
			return expect.Then(qh.Eventually("set @@session.foreign_key_checks=0"))
		}
		return expect
	}).Then(qh.Eventually(
		// Copy.
		// Inserts may happen out-of-order. Update happen in-order.
		"begin",
		"insert into dst1(id,id2) values (1,1), (2,2)",
		`/insert into _vt.copy_state \(lastpk, vrepl_id, table_name\) values \(_binary'fields:{name:"id" type:INT32 charset:63 flags:53251} rows:{lengths:1 values:"2"}'.*`,
		"commit",
	)).Then(qh.Immediately(
		"set @@session.foreign_key_checks=0",
		// copy of dst1 is done: delete from copy_state.
		"/delete cs, pca from _vt.copy_state as cs left join _vt.post_copy_action as pca on cs.vrepl_id=pca.vrepl_id and cs.table_name=pca.table_name.*dst1",
		// The next FF executes and updates the position before copying.
		"set @@session.foreign_key_checks=0",
		"begin",
		"/update _vt.vreplication set pos=",
		"commit",
	)).Then(func(expect qh.ExpectationSequencer) qh.ExpectationSequencer {
		// With parallel inserts, new db client connects are created on-the-fly.
		if vttablet.DefaultVReplicationConfig.ParallelInsertWorkers > 1 {
			return expect.Then(qh.Eventually("set @@session.foreign_key_checks=0"))
		}
		return expect
	}).Then(qh.Eventually(
		// copy dst2
		"begin",
		"insert into dst2(id,id2) values (1,21), (2,22)",
		`/insert into _vt.copy_state \(lastpk, vrepl_id, table_name\) values \(_binary'fields:{name:"id" type:INT32 charset:63 flags:53251} rows:{lengths:1 values:"2"}'.*`,
		"commit",
	)).Then(qh.Immediately(
		"set @@session.foreign_key_checks=0",
		// copy of dst1 is done: delete from copy_state.
		"/delete cs, pca from _vt.copy_state as cs left join _vt.post_copy_action as pca on cs.vrepl_id=pca.vrepl_id and cs.table_name=pca.table_name.*dst2",
		// All tables copied. Final catch up followed by Running state.
		"set @@session.foreign_key_checks=1",
		"/update _vt.vreplication set state='Running'",
	)))

	expectData(t, "dst1", [][]string{
		{"1", "1"},
		{"2", "2"},
	})
	expectData(t, "dst2", [][]string{
		{"1", "21"},
		{"2", "22"},
	})

	validateCopyRowCountStat(t, 4)

	query = fmt.Sprintf("delete from _vt.vreplication where id = %d", qr.InsertID)
	_, err = playerEngine.Exec(query)
	require.NoError(t, err)
	expectDBClientQueries(t, qh.Expect(
		"set @@session.foreign_key_checks=1",
		"begin",
		"/delete from _vt.vreplication",
		"/delete from _vt.copy_state",
		"/delete from _vt.post_copy_action",
		"commit",
	))
}

func TestPlayerCopyTables(t *testing.T) {
	testVcopierTestCases(t, testPlayerCopyTables, commonVcopierTestCases())
}

func testPlayerCopyTables(t *testing.T) {
	defer deleteTablet(addTablet(100))
	logs := logtest.Capture(t, slog.LevelInfo)

	execStatements(t, []string{
		"create table ast1(id int, primary key(id))",
		"create table src1(id int, val varchar(128), d decimal(8,0), j json, primary key(id))",
		"insert into src1 values(2, 'bbb', 1, '{\"foo\": \"bar\"}'), (1, 'aaa', 0, JSON_ARRAY(123456789012345678901234567890, \"abcd\")), (3, 'ccc', 2, 'null'), (4, 'ddd', 3, '{\"name\": \"matt\", \"size\": null}'), (5, 'eee', 4, null)",
		fmt.Sprintf("create table %s.ast1(id int, primary key(id))", vrepldb),
		// InnoDB never recalculates the statistics of a table created with
		// stats_auto_recalc=0, so the copy has to analyze it.
		fmt.Sprintf("create table %s.dst1(id int, val varchar(128), val2 varchar(128), d decimal(8,0), j json, primary key(id)) stats_auto_recalc=0", vrepldb),
		"create table yes(id int, val varchar(128), primary key(id))",
		fmt.Sprintf("create table %s.yes(id int, val varchar(128), primary key(id))", vrepldb),
		"create table no(id int, val varchar(128), primary key(id))",
	})
	defer execStatements(t, []string{
		"drop table ast1",
		"drop table src1",
		fmt.Sprintf("drop table %s.ast1", vrepldb),
		fmt.Sprintf("drop table %s.dst1", vrepldb),
		"drop table yes",
		fmt.Sprintf("drop table %s.yes", vrepldb),
		"drop table no",
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "dst1",
			Filter: "select id, val, val as val2, d, j from src1",
		}, {
			Match:  "ast1",
			Filter: "select * from ast1",
		}, {
			Match: "/yes",
		}},
	}

	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	query := binlogplayer.CreateVReplicationState("test", bls, "", binlogdatapb.VReplicationWorkflowState_Init, playerEngine.dbName, 0, 0)
	qr, err := playerEngine.Exec(query)
	require.NoError(t, err)
	defer func() {
		query := fmt.Sprintf("delete from _vt.vreplication where id = %d", qr.InsertID)
		_, err := playerEngine.Exec(query)
		require.NoError(t, err)
		expectDeleteQueries(t)
	}()

	expectDBClientQueries(t, qh.Expect(
		// Filters should be lexicographically ordered by name.
		regexp.QuoteMeta("/insert into _vt.vreplication (workflow, source, pos, max_tps, max_replication_lag, time_updated, transaction_timestamp, state, db_name, workflow_type, workflow_sub_type, options) values ('test', 'keyspace:\"vttest\" shard:\"0\" filter:{rules:{match:\"ast1\" filter:\"select * from ast1\"} rules:{match:\"dst1\" filter:\"select id, val, val as val2, d, j from src1\"} rules:{match:\"/yes\"}}'"),
		"/update _vt.vreplication set message='Picked source tablet.*",
		// Create the list of tables to copy and transition to Copying state.
		"begin",
		// The table names should be lexicographically ordered by name.
		fmt.Sprintf("insert into _vt.copy_state(vrepl_id, table_name) values (%d, 'ast1'), (%d, 'dst1'), (%d, 'yes')", qr.InsertID, qr.InsertID, qr.InsertID),
		"/update _vt.vreplication set state='Copying'",
		"commit",
		// The first fast-forward has no starting point. So, it just saves the current position.
		"/update _vt.vreplication set pos=",
		// Now the tables should be copied in lexicographical order: ast1, dst1, yes.
		// Nothing to copy from ast1. Delete from copy_state.
		"/delete cs, pca from _vt.copy_state as cs left join _vt.post_copy_action as pca on cs.vrepl_id=pca.vrepl_id and cs.table_name=pca.table_name.*ast1",
		// The next FF executes and updates the position before copying.
		"begin",
		"/update _vt.vreplication set pos=",
		"commit",
		"begin",
		"insert into dst1(id,val,val2,d,j) values (1,'aaa','aaa',0,JSON_ARRAY(123456789012345678901234567890, _utf8mb4'abcd')), (2,'bbb','bbb',1,JSON_OBJECT(_utf8mb4'foo', _utf8mb4'bar')), (3,'ccc','ccc',2,CAST(_utf8mb4'null' as JSON)), (4,'ddd','ddd',3,JSON_OBJECT(_utf8mb4'name', _utf8mb4'matt', _utf8mb4'size', null)), (5,'eee','eee',4,null)",
		`/insert into _vt.copy_state \(lastpk, vrepl_id, table_name\) values \(_binary'fields:{name:"id" type:INT32 charset:63 flags:53251} rows:{lengths:1 values:"5"}'.*`,
		"commit",
		// copy of dst1 is done: analyze it, as it has stats_auto_recalc=0, and delete from copy_state.
		// ast1 and yes don't have it, so they aren't analyzed.
		fmt.Sprintf("analyze table `%s`.`dst1`", vrepldb),
		"/delete cs, pca from _vt.copy_state as cs left join _vt.post_copy_action as pca on cs.vrepl_id=pca.vrepl_id and cs.table_name=pca.table_name.*dst1",
		// The next FF executes and updates the position before copying. Source and target share
		// one MySQL here, so the FF first streams the binlogged ANALYZE TABLE, an OTHER event,
		// which updates the position outside of a transaction.
		"/update _vt.vreplication set pos=",
		"begin",
		"/update _vt.vreplication set pos=",
		"commit",
		// Nothing to copy from yes. Delete from copy_state.
		"/delete cs, pca from _vt.copy_state as cs left join _vt.post_copy_action as pca on cs.vrepl_id=pca.vrepl_id and cs.table_name=pca.table_name.*yes",
		// All tables copied. Final catch up followed by Running state.
		"/update _vt.vreplication set state='Running'",
	))
	expectData(t, "dst1", [][]string{
		{"1", "aaa", "aaa", "0", "[123456789012345678901234567890, \"abcd\"]"},
		{"2", "bbb", "bbb", "1", "{\"foo\": \"bar\"}"},
		{"3", "ccc", "ccc", "2", "null"},
		{"4", "ddd", "ddd", "3", "{\"name\": \"matt\", \"size\": null}"},
		{"5", "eee", "eee", "4", ""},
	})
	expectData(t, "yes", [][]string{})
	validateCopyRowCountStat(t, 5)

	var copying []any
	finished := make(map[any]map[string]any)
	for _, record := range logs.Records(t) {
		switch record["msg"] {
		case "Copying table":
			assert.Equal(t, "test", record["workflow"])
			assert.EqualValues(t, qr.InsertID, record["stream_id"])
			copying = append(copying, record["table"])
		case "Copy of the table finished":
			finished[record["table"]] = record
		}
	}
	assert.Equal(t, []any{"ast1", "dst1", "yes"}, copying)
	require.Contains(t, finished, "dst1")
	assert.Equal(t, "test", finished["dst1"]["workflow"])
	assert.EqualValues(t, qr.InsertID, finished["dst1"]["stream_id"])
	assert.Contains(t, finished["dst1"]["last_pk"], `values:\"5\"`)

	ctx, cancel := context.WithCancel(t.Context())

	// The analyzed dst1 has statistics for its five rows, instead of the empty ones InnoDB saved at create time.
	statsQuery := fmt.Sprintf("select n_rows from mysql.innodb_table_stats where database_name = '%s' and table_name = 'dst1'", vrepldb)
	statsQR, err := env.Mysqld.FetchSuperQuery(ctx, statsQuery)
	require.NoError(t, err)
	require.Len(t, statsQR.Rows, 1)
	assert.Equal(t, "5", statsQR.Rows[0][0].ToString())

	type logTestCase struct {
		name string
		typ  string
	}
	testCases := []logTestCase{
		{name: "Check log for start of copy", typ: "LogCopyStarted"},
		{name: "Check log for end of copy", typ: "LogCopyEnded"},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			query = fmt.Sprintf("select count(*) from _vt.vreplication_log where type = '%s'", testCase.typ)
			qr, err := env.Mysqld.FetchSuperQuery(ctx, query)
			require.NoError(t, err)
			require.NotNil(t, qr)
			require.Len(t, qr.Rows, 1)
		})
	}
	cancel()
}

// TestPlayerCopyBigTable ensures the copy-catchup back-and-forth loop works correctly.
func TestPlayerCopyBigTable(t *testing.T) {
	testVcopierTestCases(t, testPlayerCopyBigTable, commonVcopierTestCases())
}

func testPlayerCopyBigTable(t *testing.T) {
	defer deleteTablet(addTablet(100))

	reset := vstreamer.AdjustPacketSize(1)
	defer reset()

	// The test is written to match the behavior w/o
	// VReplicationExperimentalFlagOptimizeInserts enabled.
	origExperimentalFlags := vttablet.DefaultVReplicationConfig.ExperimentalFlags
	vttablet.DefaultVReplicationConfig.ExperimentalFlags = 0
	defer func() {
		vttablet.DefaultVReplicationConfig.ExperimentalFlags = origExperimentalFlags
	}()

	savedCopyPhaseDuration := vttablet.DefaultVReplicationConfig.CopyPhaseDuration
	// copyPhaseDuration should be low enough to have time to send one row.
	vttablet.DefaultVReplicationConfig.CopyPhaseDuration = 500 * time.Millisecond
	defer func() { vttablet.DefaultVReplicationConfig.CopyPhaseDuration = savedCopyPhaseDuration }()

	savedWaitRetryTime := waitRetryTime
	// waitRetry time should be very low to cause the wait loop to execute multiple times.
	waitRetryTime = 10 * time.Millisecond
	defer func() { waitRetryTime = savedWaitRetryTime }()

	execStatements(t, []string{
		"create table src(id int, val varchar(128), primary key(id))",
		"insert into src values(1, 'aaa'), (2, 'bbb')",
		// With stats_auto_recalc=0, every copy cycle ends by analyzing the table.
		fmt.Sprintf("create table %s.dst(id int, val varchar(128), primary key(id)) stats_auto_recalc=0", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table src",
		fmt.Sprintf("drop table %s.dst", vrepldb),
	})

	count := 0
	vstreamRowsSendHook = func(ctx context.Context) {
		defer func() { count++ }()
		// Allow the first two calls to go through: field info and one row.
		if count <= 1 {
			return
		}
		// Insert a statement to test that catchup gets new events.
		execStatements(t, []string{
			"insert into src values(3, 'ccc')",
		})
		// Wait for context to expire and then send the row.
		// This will cause the copier to abort and go back to catchup mode.
		<-ctx.Done()
		// Do this at most once.
		vstreamRowsSendHook = nil
	}

	vstreamHook = func(context.Context) {
		// Sleeping 50ms guarantees that the catchup wait loop executes multiple times.
		// This is because waitRetryTime is set to 10ms.
		time.Sleep(50 * time.Millisecond)
		// Do this no more than once.
		vstreamHook = nil
	}

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "dst",
			Filter: "select * from src",
		}},
	}

	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}

	query := binlogplayer.CreateVReplicationState("test", bls, "", binlogdatapb.VReplicationWorkflowState_Init, playerEngine.dbName, 0, 0)
	qr, err := playerEngine.Exec(query)
	require.NoError(t, err)
	defer func() {
		query := fmt.Sprintf("delete from _vt.vreplication where id = %d", qr.InsertID)
		_, err := playerEngine.Exec(query)
		require.NoError(t, err)
		expectDeleteQueries(t)
	}()

	expectNontxQueries(t, qh.Expect(
		"/insert into _vt.vreplication",
		"/update _vt.vreplication set message='Picked source tablet.*",
		"/insert into _vt.copy_state",
		// The first fast-forward has no starting point. So, it just saves the current position.
		"/update _vt.vreplication set state='Copying'",
		"insert into dst(id,val) values (1,'aaa')",
		`/insert into _vt.copy_state \(lastpk, vrepl_id, table_name\) values \(_binary'fields:{name:"id" type:INT32 charset:63 flags:53251} rows:{lengths:1 values:"1"}'.*`,
		// The copy phase duration ends the first cycle, which analyzes what it copied.
		fmt.Sprintf("analyze table `%s`.`dst`", vrepldb),
		// The next catchup executes the new row insert, but will be a no-op.
		"insert into dst(id,val) select 3, 'ccc' from dual where (3) <= (1)",
		// fastForward has nothing to add. Just saves position.
		// Back to copy mode.
		// Inserts can happen out-of-order.
		// Updates happen in-order.
	).Then(func(expect qh.ExpectationSequencer) qh.ExpectationSequencer {
		ins1 := expect.Then(qh.Eventually("insert into dst(id,val) values (2,'bbb')"))
		upd1 := ins1.Then(qh.Eventually(
			`/insert into _vt.copy_state \(lastpk, vrepl_id, table_name\) values \(_binary'fields:{name:"id" type:INT32 charset:63 flags:53251} rows:{lengths:1 values:"2"}'.*`,
		))
		// Third row copied without going back to catchup state.
		ins3 := expect.Then(qh.Eventually("insert into dst(id,val) values (3,'ccc')"))
		upd3 := ins3.Then(qh.Eventually(
			`/insert into _vt.copy_state \(lastpk, vrepl_id, table_name\) values \(_binary'fields:{name:"id" type:INT32 charset:63 flags:53251} rows:{lengths:1 values:"3"}'.*`,
		))
		upd1.Then(upd3.Eventually())
		return upd3
	}).Then(qh.Eventually(
		// Wrap-up: the last cycle analyzes the table too.
		fmt.Sprintf("analyze table `%s`.`dst`", vrepldb),
		"/delete cs, pca from _vt.copy_state as cs left join _vt.post_copy_action as pca on cs.vrepl_id=pca.vrepl_id and cs.table_name=pca.table_name.*dst",
		// Copy is done. Go into running state.
		// All tables copied. Final catch up followed by Running state.
		"/update _vt.vreplication set state='Running'",
	)), recvTimeout)

	expectData(t, "dst", [][]string{
		{"1", "aaa"},
		{"2", "bbb"},
		{"3", "ccc"},
	})
	validateCopyRowCountStat(t, 3)

	// this check is very flaky in CI and should be done manually while testing catchup locally
	// validateQueryCountStat(t, "catchup", 1)
}

// TestPlayerCopyWildcardRule ensures the copy-catchup back-and-forth loop works correctly
// when the filter uses a wildcard rule
func TestPlayerCopyWildcardRule(t *testing.T) {
	testVcopierTestCases(t, testPlayerCopyWildcardRule, commonVcopierTestCases())
}

func testPlayerCopyWildcardRule(t *testing.T) {
	defer deleteTablet(addTablet(100))

	reset := vstreamer.AdjustPacketSize(1)
	defer reset()

	// The test is written to match the behavior w/o
	// VReplicationExperimentalFlagOptimizeInserts enabled.
	origExperimentalFlags := vttablet.DefaultVReplicationConfig.ExperimentalFlags
	vttablet.DefaultVReplicationConfig.ExperimentalFlags = 0
	defer func() {
		vttablet.DefaultVReplicationConfig.ExperimentalFlags = origExperimentalFlags
	}()

	savedCopyPhaseDuration := vttablet.DefaultVReplicationConfig.CopyPhaseDuration
	// copyPhaseDuration should be low enough to have time to send one row.
	vttablet.DefaultVReplicationConfig.CopyPhaseDuration = 500 * time.Millisecond
	defer func() { vttablet.DefaultVReplicationConfig.CopyPhaseDuration = savedCopyPhaseDuration }()

	savedWaitRetryTime := waitRetryTime
	// waitRetry time should be very low to cause the wait loop to execute multiple times.
	waitRetryTime = 10 * time.Millisecond
	defer func() { waitRetryTime = savedWaitRetryTime }()

	execStatements(t, []string{
		"create table src(id int, val varchar(128), primary key(id))",
		"insert into src values(1, 'aaa'), (2, 'bbb')",
		fmt.Sprintf("create table %s.src(id int, val varchar(128), primary key(id))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table src",
		fmt.Sprintf("drop table %s.src", vrepldb),
	})

	count := 0
	vstreamRowsSendHook = func(ctx context.Context) {
		defer func() { count++ }()
		// Allow the first two calls to go through: field info and one row.
		if count <= 1 {
			return
		}
		// Insert a statement to test that catchup gets new events.
		execStatements(t, []string{
			"insert into src values(3, 'ccc')",
		})
		// Wait for context to expire and then send the row.
		// This will cause the copier to abort and go back to catchup mode.
		<-ctx.Done()
		// Do this no more than once.
		vstreamRowsSendHook = nil
	}

	vstreamHook = func(context.Context) {
		// Sleeping 50ms guarantees that the catchup wait loop executes multiple times.
		// This is because waitRetryTime is set to 10ms.
		time.Sleep(50 * time.Millisecond)
		// Do this no more than once.
		vstreamHook = nil
	}

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "/.*",
			Filter: "",
		}},
	}

	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	query := binlogplayer.CreateVReplicationState("test", bls, "", binlogdatapb.VReplicationWorkflowState_Init, playerEngine.dbName, 0, 0)
	qr, err := playerEngine.Exec(query)
	require.NoError(t, err)
	defer func() {
		query := fmt.Sprintf("delete from _vt.vreplication where id = %d", qr.InsertID)
		_, err := playerEngine.Exec(query)
		require.NoError(t, err)
		expectDeleteQueries(t)
	}()

	expectNontxQueries(t, qh.Expect(
		"/insert into _vt.vreplication",
		"/update _vt.vreplication set message='Picked source tablet.*",
		"/insert into _vt.copy_state",
		"/update _vt.vreplication set state='Copying'",
		// The first fast-forward has no starting point. So, it just saves the current position.
		"insert into src(id,val) values (1,'aaa')",
		`/insert into _vt.copy_state \(lastpk, vrepl_id, table_name\) values \(_binary'fields:{name:"id" type:INT32 charset:63 flags:53251} rows:{lengths:1 values:"1"}'.*`,
		// The next catchup executes the new row insert, but will be a no-op.
		"insert into src(id,val) select 3, 'ccc' from dual where (3) <= (1)",
		// fastForward has nothing to add. Just saves position.
		// Return to copy mode.
		// Inserts can happen out-of-order.
		// Updates happen in-order.
	).Then(func(expect qh.ExpectationSequencer) qh.ExpectationSequencer {
		ins1 := expect.Then(qh.Eventually("insert into src(id,val) values (2,'bbb')"))
		upd1 := ins1.Then(qh.Eventually(
			`/insert into _vt.copy_state \(lastpk, vrepl_id, table_name\) values \(_binary'fields:{name:"id" type:INT32 charset:63 flags:53251} rows:{lengths:1 values:"2"}'.*`,
		))
		// Third row copied without going back to catchup state.
		ins3 := expect.Then(qh.Eventually("insert into src(id,val) values (3,'ccc')"))
		upd3 := ins3.Then(qh.Eventually(
			`/insert into _vt.copy_state \(lastpk, vrepl_id, table_name\) values \(_binary'fields:{name:"id" type:INT32 charset:63 flags:53251} rows:{lengths:1 values:"3"}'.*`,
		))
		upd1.Then(upd3.Eventually())
		return upd3
	}).Then(qh.Immediately(
		// Wrap-up.
		"/delete cs, pca from _vt.copy_state as cs left join _vt.post_copy_action as pca on cs.vrepl_id=pca.vrepl_id and cs.table_name=pca.table_name.*src",
		// Copy is done. Go into running state.
		"/update _vt.vreplication set state='Running'",
	)), recvTimeout)

	expectData(t, "src", [][]string{
		{"1", "aaa"},
		{"2", "bbb"},
		{"3", "ccc"},
	})
}

// TestPlayerCopyTableContinuation tests the copy workflow where tables have been partially copied.
// TODO(maxenglander): this test isn't repeatable, even with the same flags.
func TestPlayerCopyTableContinuation(t *testing.T) {
	testVcopierTestCases(t, testPlayerCopyTableContinuation, []vcopierTestCase{
		{
			vreplicationExperimentalFlags: 0,
		},
	})
}

func testPlayerCopyTableContinuation(t *testing.T) {
	defer deleteTablet(addTablet(100))

	execStatements(t, []string{
		// src1 is initialized as partially copied.
		// lastpk will be initialized at (6,6) later below.
		// dst1 only copies id1 and val. This will allow us to test for correctness if id2 changes in the source.
		"create table src1(id1 int, id2 int, val varchar(128), primary key(id1, id2))",
		"insert into src1 values(2,2,'no change'), (3,3,'update'), (4,4,'delete'), (5,5,'move within'), (6,6,'move out'), (8,8,'no change'), (9,9,'delete'), (10,10,'update'), (11,11,'move in')",
		fmt.Sprintf("create table %s.dst1(id int, val varchar(128), primary key(id))", vrepldb),
		fmt.Sprintf("insert into %s.dst1 values(2,'no change'), (3,'update'), (4,'delete'), (5,'move within'), (6,'move out')", vrepldb),
		// copied is initialized as fully copied
		"create table copied(id int, val varchar(128), primary key(id))",
		"insert into copied values(1,'aaa')",
		fmt.Sprintf("create table %s.copied(id int, val varchar(128), primary key(id))", vrepldb),
		fmt.Sprintf("insert into %s.copied values(1,'aaa')", vrepldb),
		// not_copied yet to be copied.
		"create table not_copied(id int, val varchar(128), primary key(id))",
		"insert into not_copied values(1,'aaa')",
		fmt.Sprintf("create table %s.not_copied(id int, val varchar(128), primary key(id))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table src1",
		fmt.Sprintf("drop table %s.dst1", vrepldb),
		"drop table copied",
		fmt.Sprintf("drop table %s.copied", vrepldb),
		"drop table not_copied",
		fmt.Sprintf("drop table %s.not_copied", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "dst1",
			Filter: "select id1 as id, val from src1",
		}, {
			Match:  "copied",
			Filter: "select * from copied",
		}, {
			Match:  "not_copied",
			Filter: "select * from not_copied",
		}},
	}
	pos := primaryPosition(t)
	execStatements(t, []string{
		// insert inside and outside current range.
		"insert into src1 values(1,1,'insert in'), (7,7,'insert out')",
		// update inside and outside current range.
		"update src1 set val='updated' where id1 in (3,10)",
		// delete inside and outside current range.
		"delete from src1 where id1 in (4,9)",
		// move row within range by changing id2.
		"update src1 set id2=10 where id1=5",
		// move row from within to outside range.
		"update src1 set id1=12 where id1=6",
		// move row from outside to within range.
		"update src1 set id1=4 where id1=11",
		// modify the copied table.
		"update copied set val='bbb' where id=1",
		// modify the uncopied table.
		"update not_copied set val='bbb' where id=1",
	})

	// Set a hook to execute statements just before the copy begins from src1.
	vstreamRowsHook = func(context.Context) {
		execStatements(t, []string{
			"update src1 set val='updated again' where id1 = 3",
		})
		// Set it back to nil. Otherwise, this will get executed again when copying not_copied.
		vstreamRowsHook = nil
	}

	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	query := binlogplayer.CreateVReplicationState("test", bls, "", binlogdatapb.VReplicationWorkflowState_Stopped, playerEngine.dbName, 0, 0)
	qr, err := playerEngine.Exec(query)
	require.NoError(t, err)
	// As mentioned above. lastpk cut-off is set at (6,6)
	lastpk := sqltypes.ResultToProto3(sqltypes.MakeTestResult(
		sqltypes.MakeTestFields(
			"id1|id2",
			"int32|int32",
		),
		"6|6",
	))
	lastpk.RowsAffected = 0
	execStatements(t, []string{
		fmt.Sprintf("insert into _vt.copy_state (vrepl_id, table_name, lastpk) values(%d, '%s', %s)", qr.InsertID, "dst1", encodeString(fmt.Sprintf("%v", lastpk))),
		fmt.Sprintf("insert into _vt.copy_state (vrepl_id, table_name, lastpk) values(%d, '%s', null)", qr.InsertID, "not_copied"),
	})
	id := qr.InsertID
	_, err = playerEngine.Exec(fmt.Sprintf("update _vt.vreplication set state='Copying', pos=%s where id=%d", encodeString(pos), id))
	require.NoError(t, err)
	defer func() {
		query := fmt.Sprintf("delete from _vt.vreplication where id = %d", id)
		_, err := playerEngine.Exec(query)
		require.NoError(t, err)
		expectDeleteQueries(t)
	}()

	for q := range globalDBQueries {
		if strings.HasPrefix(q, "update") {
			break
		}
	}

	expectNontxQueries(t, qh.Expect(
		// Catchup
		"/update _vt.vreplication set message='Picked source tablet.*",
		"/update _vt.vreplication set state='Copying'",
		"insert into dst1(id,val) select 1, 'insert in' from dual where (1,1) <= (6,6)",
		"insert into dst1(id,val) select 7, 'insert out' from dual where (7,7) <= (6,6)",
		"update dst1 set val='updated' where id=3 and (3,3) <= (6,6)",
		"update dst1 set val='updated' where id=10 and (10,10) <= (6,6)",
		"delete from dst1 where id=4 and (4,4) <= (6,6)",
		"delete from dst1 where id=9 and (9,9) <= (6,6)",
		"delete from dst1 where id=5 and (5,5) <= (6,6)",
		"insert into dst1(id,val) select 5, 'move within' from dual where (5,10) <= (6,6)",
		"delete from dst1 where id=6 and (6,6) <= (6,6)",
		"insert into dst1(id,val) select 12, 'move out' from dual where (12,6) <= (6,6)",
		"delete from dst1 where id=11 and (11,11) <= (6,6)",
		"insert into dst1(id,val) select 4, 'move in' from dual where (4,11) <= (6,6)",
		"update copied set val='bbb' where id=1",
		// Fast-forward
		"update dst1 set val='updated again' where id=3 and (3,3) <= (6,6)",
	).Then(qh.Immediately(
		"insert into dst1(id,val) values (7,'insert out'), (8,'no change'), (10,'updated'), (12,'move out')",
	)).Then(qh.Eventually(
		`/insert into _vt.copy_state \(lastpk, vrepl_id, table_name\) values \(_binary'fields:{name:"id1" type:INT32 charset:63 flags:53251} fields:{name:"id2" type:INT32 charset:63 flags:53251} rows:{lengths:2 lengths:1 values:"126"}'.*`,
	)).Then(qh.Immediately(
		"/delete cs, pca from _vt.copy_state as cs left join _vt.post_copy_action as pca on cs.vrepl_id=pca.vrepl_id and cs.table_name=pca.table_name.*dst1",
		"insert into not_copied(id,val) values (1,'bbb')",
	)).Then(qh.Eventually(
		// Copy again. There should be no events for catchup.
		`/insert into _vt.copy_state \(lastpk, vrepl_id, table_name\) values \(_binary'fields:{name:"id" type:INT32 charset:63 flags:53251} rows:{lengths:1 values:"1"}'.*`,
	)).Then(qh.Immediately(
		"/delete cs, pca from _vt.copy_state as cs left join _vt.post_copy_action as pca on cs.vrepl_id=pca.vrepl_id and cs.table_name=pca.table_name.*not_copied",
		"/update _vt.vreplication set state='Running'",
	)), recvTimeout)

	expectData(t, "dst1", [][]string{
		{"1", "insert in"},
		{"2", "no change"},
		{"3", "updated again"},
		{"4", "move in"},
		{"5", "move within"},
		{"7", "insert out"},
		{"8", "no change"},
		{"10", "updated"},
		{"12", "move out"},
	})
	expectData(t, "copied", [][]string{
		{"1", "bbb"},
	})
	expectData(t, "not_copied", [][]string{
		{"1", "bbb"},
	})
}

// TestPlayerCopyWildcardTableContinuation.
func TestPlayerCopyWildcardTableContinuation(t *testing.T) {
	testVcopierTestCases(t, testPlayerCopyWildcardTableContinuation, commonVcopierTestCases())
	testVcopierTestCases(t, testPlayerCopyWildcardTableContinuation, []vcopierTestCase{
		// Optimize inserts without parallel inserts.
		{
			vreplicationExperimentalFlags: vttablet.VReplicationExperimentalFlagOptimizeInserts,
		},
		// Optimize inserts with parallel inserts.
		{
			vreplicationExperimentalFlags:     vttablet.VReplicationExperimentalFlagOptimizeInserts,
			vreplicationParallelInsertWorkers: 4,
		},
	})
}

func testPlayerCopyWildcardTableContinuation(t *testing.T) {
	defer deleteTablet(addTablet(100))

	execStatements(t, []string{
		"create table src(id int, val varchar(128), primary key(id))",
		"insert into src values(2,'copied'), (3,'uncopied')",
		fmt.Sprintf("create table %s.dst(id int, val varchar(128), primary key(id))", vrepldb),
		fmt.Sprintf("insert into %s.dst values(2,'copied')", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table src",
		fmt.Sprintf("drop table %s.dst", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "dst",
			Filter: "select * from src",
		}},
	}
	pos := primaryPosition(t)
	execStatements(t, []string{
		"insert into src values(4,'new')",
	})

	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	query := binlogplayer.CreateVReplicationState("test", bls, "", binlogdatapb.VReplicationWorkflowState_Stopped, playerEngine.dbName, 0, 0)
	qr, err := playerEngine.Exec(query)
	require.NoError(t, err)
	lastpk := sqltypes.ResultToProto3(sqltypes.MakeTestResult(sqltypes.MakeTestFields(
		"id",
		"int32"),
		"2",
	))
	lastpk.RowsAffected = 0
	execStatements(t, []string{
		fmt.Sprintf("insert into _vt.copy_state (vrepl_id, table_name, lastpk) values(%d, '%s', %s)", qr.InsertID, "dst", encodeString(fmt.Sprintf("%v", lastpk))),
	})
	id := qr.InsertID
	_, err = playerEngine.Exec(fmt.Sprintf("update _vt.vreplication set state='Copying', pos=%s where id=%d", encodeString(pos), id))
	require.NoError(t, err)
	defer func() {
		query := fmt.Sprintf("delete from _vt.vreplication where id = %d", id)
		_, err := playerEngine.Exec(query)
		require.NoError(t, err)
		expectDeleteQueries(t)
	}()

	optimizeInsertsEnabled := vttablet.DefaultVReplicationConfig.ExperimentalFlags /**/ & /**/ vttablet.VReplicationExperimentalFlagOptimizeInserts != 0

	expectNontxQueries(t, qh.Expect(
		"/insert into _vt.vreplication",
		"/update _vt.vreplication set state = 'Copying'",
		"/update _vt.vreplication set message='Picked source tablet.*",
		"/update _vt.vreplication set state='Copying'",
	).Then(func(expect qh.ExpectationSequencer) qh.ExpectationSequencer {
		if !optimizeInsertsEnabled {
			expect = expect.Then(qh.Immediately("insert into dst(id,val) select 4, 'new' from dual where (4) <= (2)"))
		}
		return expect.Then(qh.Immediately("insert into dst(id,val) values (3,'uncopied'), (4,'new')"))
	}).Then(qh.Immediately(
		`/insert into _vt.copy_state .*`,
		"/delete cs, pca from _vt.copy_state as cs left join _vt.post_copy_action as pca on cs.vrepl_id=pca.vrepl_id and cs.table_name=pca.table_name.*dst",
		"/update _vt.vreplication set state='Running'",
	)), recvTimeout)

	expectData(t, "dst", [][]string{
		{"2", "copied"},
		{"3", "uncopied"},
		{"4", "new"},
	})
	if optimizeInsertsEnabled {
		for _, ct := range playerEngine.controllers {
			require.Equal(t, int64(1), ct.blpStats.NoopQueryCount.Counts()["insert"])
			break
		}
	}
}

func setExperimentalFlags(flags int64) func() {
	oldVreplicationExperimentalFlags := vttablet.DefaultVReplicationConfig.ExperimentalFlags
	vttablet.DefaultVReplicationConfig.ExperimentalFlags = flags
	return func() {
		vttablet.DefaultVReplicationConfig.ExperimentalFlags = oldVreplicationExperimentalFlags
	}
}

// TestPlayerCopyWildcardTableContinuationWithOptimizeInserts tests the copy workflow where tables have been partially copied
// enabling the optimize inserts functionality
func TestPlayerCopyWildcardTableContinuationWithOptimizeInserts(t *testing.T) {
	defer setExperimentalFlags(vttablet.VReplicationExperimentalFlagOptimizeInserts)()

	defer deleteTablet(addTablet(100))

	execStatements(t, []string{
		"create table src(id int, val varchar(128), primary key(id))",
		"insert into src values(2,'copied'), (3,'uncopied')",
		fmt.Sprintf("create table %s.dst(id int, val varchar(128), primary key(id))", vrepldb),
		fmt.Sprintf("insert into %s.dst values(2,'copied')", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table src",
		fmt.Sprintf("drop table %s.dst", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "dst",
			Filter: "select * from src",
		}},
	}
	pos := primaryPosition(t)
	execStatements(t, []string{
		"insert into src values(4,'new')",
	})

	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	query := binlogplayer.CreateVReplicationState("test", bls, "", binlogdatapb.VReplicationWorkflowState_Stopped, playerEngine.dbName, 0, 0)
	qr, err := playerEngine.Exec(query)
	require.NoError(t, err)
	lastpk := sqltypes.ResultToProto3(sqltypes.MakeTestResult(sqltypes.MakeTestFields(
		"id",
		"int32"),
		"2",
	))
	lastpk.RowsAffected = 0
	execStatements(t, []string{
		fmt.Sprintf("insert into _vt.copy_state (vrepl_id, table_name, lastpk) values(%d, '%s', %s)", qr.InsertID, "dst", encodeString(fmt.Sprintf("%v", lastpk))),
	})
	id := qr.InsertID
	_, err = playerEngine.Exec(fmt.Sprintf("update _vt.vreplication set state='Copying', pos=%s where id=%d", encodeString(pos), id))
	require.NoError(t, err)
	defer func() {
		query := fmt.Sprintf("delete from _vt.vreplication where id = %d", id)
		_, err := playerEngine.Exec(query)
		require.NoError(t, err)
		expectDeleteQueries(t)
	}()

	expectNontxQueries(t, qh.Expect(
		// Catchup
		"/insert into _vt.vreplication",
		"/update _vt.vreplication set state = 'Copying'",
		"/update _vt.vreplication set message='Picked source tablet.*",
		"/update _vt.vreplication set state='Copying'",
		// Copy
		"insert into dst(id,val) values (3,'uncopied'), (4,'new')",
		`/insert into _vt.copy_state .*`,
		"/delete cs, pca from _vt.copy_state as cs left join _vt.post_copy_action as pca on cs.vrepl_id=pca.vrepl_id and cs.table_name=pca.table_name.*dst",
		"/update _vt.vreplication set state='Running'",
	), recvTimeout)
	expectData(t, "dst", [][]string{
		{"2", "copied"},
		{"3", "uncopied"},
		{"4", "new"},
	})
	for _, ct := range playerEngine.controllers {
		require.Equal(t, int64(1), ct.blpStats.NoopQueryCount.Counts()["insert"])
		break
	}
}

func TestPlayerCopyTablesNone(t *testing.T) {
	testVcopierTestCases(t, testPlayerCopyTablesNone, commonVcopierTestCases())
}

func testPlayerCopyTablesNone(t *testing.T) {
	defer deleteTablet(addTablet(100))

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "dst1",
			Filter: "select * from src1",
		}},
	}

	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	query := binlogplayer.CreateVReplicationState("test", bls, "", binlogdatapb.VReplicationWorkflowState_Init, playerEngine.dbName, 0, 0)
	qr, err := playerEngine.Exec(query)
	require.NoError(t, err)
	defer func() {
		query := fmt.Sprintf("delete from _vt.vreplication where id = %d", qr.InsertID)
		_, err := playerEngine.Exec(query)
		require.NoError(t, err)
		expectDeleteQueries(t)
	}()

	expectDBClientQueries(t, qh.Expect(
		"/insert into _vt.vreplication",
		"/update _vt.vreplication set message='Picked source tablet.*",
		"begin",
		"/update _vt.vreplication set state='Stopped'",
		"commit",
	))
}

func TestPlayerCopyTablesStopAfterCopy(t *testing.T) {
	testVcopierTestCases(t, testPlayerCopyTablesStopAfterCopy, commonVcopierTestCases())
}

func testPlayerCopyTablesStopAfterCopy(t *testing.T) {
	defer deleteTablet(addTablet(100))

	execStatements(t, []string{
		"create table src1(id int, val varchar(128), primary key(id))",
		"insert into src1 values(2, 'bbb'), (1, 'aaa')",
		fmt.Sprintf("create table %s.dst1(id int, val varchar(128), primary key(id))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table src1",
		fmt.Sprintf("drop table %s.dst1", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "dst1",
			Filter: "select * from src1",
		}},
	}

	bls := &binlogdatapb.BinlogSource{
		Keyspace:      env.KeyspaceName,
		Shard:         env.ShardName,
		Filter:        filter,
		OnDdl:         binlogdatapb.OnDDLAction_IGNORE,
		StopAfterCopy: true,
	}
	query := binlogplayer.CreateVReplicationState("test", bls, "", binlogdatapb.VReplicationWorkflowState_Init, playerEngine.dbName, 0, 0)
	qr, err := playerEngine.Exec(query)
	require.NoError(t, err)
	defer func() {
		query := fmt.Sprintf("delete from _vt.vreplication where id = %d", qr.InsertID)
		_, err := playerEngine.Exec(query)
		require.NoError(t, err)
		expectDeleteQueries(t)
	}()

	expectDBClientQueries(t, qh.Expect(
		"/insert into _vt.vreplication",
		"/update _vt.vreplication set message='Picked source tablet.*",
		// Create the list of tables to copy and transition to Copying state.
		"begin",
		"/insert into _vt.copy_state",
		"/update _vt.vreplication set state='Copying'",
		"commit",
		// The first fast-forward has no starting point. So, it just saves the current position.
		"/update _vt.vreplication set pos=",
	).Then(qh.Eventually(
		"begin",
		"insert into dst1(id,val) values (1,'aaa'), (2,'bbb')",
		`/insert into _vt.copy_state \(lastpk, vrepl_id, table_name\) values \(_binary'fields:{name:"id" type:INT32 charset:63 flags:53251} rows:{lengths:1 values:"2"}'.*`,
		"commit",
	)).Then(qh.Immediately(
		// copy of dst1 is done: delete from copy_state.
		"/delete cs, pca from _vt.copy_state as cs left join _vt.post_copy_action as pca on cs.vrepl_id=pca.vrepl_id and cs.table_name=pca.table_name.*dst1",
		// All tables copied. Stop vreplication because we requested it.
		"/update _vt.vreplication set state='Stopped'",
	)))

	expectData(t, "dst1", [][]string{
		{"1", "aaa"},
		{"2", "bbb"},
	})
}

// TestPlayerCopyTablesGIPK tests the flow when the source table has a generated invisible primary key, for when
// the target table also has a gipk and also when the gipk column is visible, for example, in a sharded keyspace.
// The test also confirms that the copy_state has the gipk.
func TestPlayerCopyTablesGIPK(t *testing.T) {
	testVcopierTestCases(t, testPlayerCopyTablesGIPK, commonVcopierTestCases())
}

func testPlayerCopyTablesGIPK(t *testing.T) {
	if !env.HasCapability(testenv.ServerCapabilityGeneratedInvisiblePrimaryKey) {
		t.Skip("skipping test as server does not support generated invisible primary keys")
	}
	defer deleteTablet(addTablet(100))

	execStatements(t, []string{
		"SET @@session.sql_generate_invisible_primary_key=ON;",
		"create table src1(val varchar(128))",
		"insert into src1 values('aaa'), ('bbb')",
		"create table src2(val varchar(128))",
		"insert into src2 values('aaa'), ('bbb')",
		fmt.Sprintf("create table %s.dst1(val varchar(128))", vrepldb),
		"SET @@session.sql_generate_invisible_primary_key=OFF;",
		fmt.Sprintf("create table %s.dst2(my_row_id int, val varchar(128), primary key(my_row_id))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table src1",
		fmt.Sprintf("drop table %s.dst1", vrepldb),
		"drop table src2",
		fmt.Sprintf("drop table %s.dst2", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "dst1",
			Filter: "select * from src1",
		}, {
			Match:  "dst2",
			Filter: "select * from src2",
		}},
	}

	bls := &binlogdatapb.BinlogSource{
		Keyspace:      env.KeyspaceName,
		Shard:         env.ShardName,
		Filter:        filter,
		OnDdl:         binlogdatapb.OnDDLAction_IGNORE,
		StopAfterCopy: true,
	}
	query := binlogplayer.CreateVReplicationState("test", bls, "", binlogdatapb.VReplicationWorkflowState_Init, playerEngine.dbName, 0, 0)
	qr, err := playerEngine.Exec(query)
	require.NoError(t, err)
	defer func() {
		query := fmt.Sprintf("delete from _vt.vreplication where id = %d", qr.InsertID)
		_, err := playerEngine.Exec(query)
		require.NoError(t, err)
		expectDeleteQueries(t)
	}()

	expectDBClientQueries(t, qh.Expect(
		"/insert into _vt.vreplication",
		"/update _vt.vreplication set message='Picked source tablet.*",
		// Create the list of tables to copy and transition to Copying state.
		"begin",
		"/insert into _vt.copy_state",
		"/update _vt.vreplication set state='Copying'",
		"commit",
		// The first fast-forward has no starting point. So, it just saves the current position.
		"/update _vt.vreplication set pos=",
	).Then(qh.Eventually(
		"begin",
		"insert into dst1(my_row_id,val) values (1,'aaa'), (2,'bbb')",
		`/insert into _vt.copy_state \(lastpk, vrepl_id, table_name\) values \(_binary'fields:{name:"my_row_id" type:UINT64 charset:63 flags:49699} rows:{lengths:1 values:"2"}'.*`,
		"commit",
	)).Then(qh.Immediately(
		// copy of dst1 is done: delete from copy_state.
		"/delete cs, pca from _vt.copy_state as cs left join _vt.post_copy_action as pca on cs.vrepl_id=pca.vrepl_id and cs.table_name=pca.table_name.*dst1",
	)).Then(qh.Eventually(
		"begin",
		"/update _vt.vreplication set pos=",
		"commit",
		"begin",
		"insert into dst2(my_row_id,val) values (1,'aaa'), (2,'bbb')",
		`/insert into _vt.copy_state \(lastpk, vrepl_id, table_name\) values \(_binary'fields:{name:"my_row_id" type:UINT64 charset:63 flags:49699} rows:{lengths:1 values:"2"}'.*`,
		"commit",
	)).Then(qh.Immediately(
		// copy of dst2 is done: delete from copy_state.
		"/delete cs, pca from _vt.copy_state as cs left join _vt.post_copy_action as pca on cs.vrepl_id=pca.vrepl_id and cs.table_name=pca.table_name.*dst2",
		// All tables copied. Stop vreplication because we requested it.
		"/update _vt.vreplication set state='Stopped'",
	)))

	expectData(t, "dst1", [][]string{
		{"aaa"},
		{"bbb"},
	})
	expectData(t, "dst2", [][]string{
		{"1", "aaa"},
		{"2", "bbb"},
	})
}

func TestPlayerCopyTableCancel(t *testing.T) {
	testVcopierTestCases(t, testPlayerCopyTableCancel, commonVcopierTestCases())
}

func testPlayerCopyTableCancel(t *testing.T) {
	defer deleteTablet(addTablet(100))

	execStatements(t, []string{
		"create table src1(id int, val varchar(128), primary key(id))",
		"insert into src1 values(2, 'bbb'), (1, 'aaa')",
		fmt.Sprintf("create table %s.dst1(id int, val varchar(128), primary key(id))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table src1",
		fmt.Sprintf("drop table %s.dst1", vrepldb),
	})

	saveTimeout := vttablet.DefaultVReplicationConfig.CopyPhaseDuration
	vttablet.DefaultVReplicationConfig.CopyPhaseDuration = 1 * time.Millisecond
	defer func() { vttablet.DefaultVReplicationConfig.CopyPhaseDuration = saveTimeout }()

	// Set a hook to reset the copy timeout after first call.
	vstreamRowsHook = func(ctx context.Context) {
		<-ctx.Done()
		for _, ct := range playerEngine.controllers {
			ct.WorkflowConfig.CopyPhaseDuration = saveTimeout
		}
		vstreamRowsHook = nil
	}

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "dst1",
			Filter: "select * from src1",
		}},
	}

	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	query := binlogplayer.CreateVReplicationState("test", bls, "", binlogdatapb.VReplicationWorkflowState_Init, playerEngine.dbName, 0, 0)
	qr, err := playerEngine.Exec(query)
	require.NoError(t, err)
	defer func() {
		query := fmt.Sprintf("delete from _vt.vreplication where id = %d", qr.InsertID)
		_, err := playerEngine.Exec(query)
		require.NoError(t, err)
		expectDeleteQueries(t)
	}()

	// Make sure rows get copied in spite of the early context cancel.
	expectDBClientQueries(t, qh.Expect(
		"/insert into _vt.vreplication",
		"/update _vt.vreplication set message='Picked source tablet.*",
		// Create the list of tables to copy and transition to Copying state.
		"begin",
		"/insert into _vt.copy_state",
		"/update _vt.vreplication set state='Copying'",
		"commit",
		// The first copy will do nothing because we set the timeout to be too low.
		// The next copy should proceed as planned because we've made the timeout high again.
		// The first fast-forward has no starting point. So, it just saves the current position.
		"/update _vt.vreplication set pos=",
	).Then(qh.Eventually(
		"begin",
		"insert into dst1(id,val) values (1,'aaa'), (2,'bbb')",
		`/insert into _vt.copy_state \(lastpk, vrepl_id, table_name\) values \(_binary'fields:{name:"id" type:INT32 charset:63 flags:53251} rows:{lengths:1 values:"2"}'.*`,
		"commit",
	)).Then(qh.Immediately(
		// copy of dst1 is done: delete from copy_state.
		"/delete cs, pca from _vt.copy_state as cs left join _vt.post_copy_action as pca on cs.vrepl_id=pca.vrepl_id and cs.table_name=pca.table_name.*dst1",
		// All tables copied. Go into running state.
		"/update _vt.vreplication set state='Running'",
	)))

	expectData(t, "dst1", [][]string{
		{"1", "aaa"},
		{"2", "bbb"},
	})
}

func TestPlayerCopyTablesWithGeneratedColumn(t *testing.T) {
	testVcopierTestCases(t, testPlayerCopyTablesWithGeneratedColumn, commonVcopierTestCases())
}

func testPlayerCopyTablesWithGeneratedColumn(t *testing.T) {
	defer deleteTablet(addTablet(100))

	execStatements(t, []string{
		"create table src1(id int, val varchar(128), val2 varchar(128) as (concat(id, val)), val3 varchar(128) as (concat(val, id)), id2 int, primary key(id))",
		"insert into src1(id, val, id2) values(2, 'bbb', 20), (1, 'aaa', 10)",
		fmt.Sprintf("create table %s.dst1(id int, val varchar(128), val2 varchar(128) as (concat(id, val)), val3 varchar(128), id2 int, primary key(id))", vrepldb),
		"create table src2(id int, val varchar(128), val2 varchar(128) as (concat(id, val)), val3 varchar(128) as (concat(val, id)), id2 int, primary key(id))",
		"insert into src2(id, val, id2) values(2, 'bbb', 20), (1, 'aaa', 10)",
		fmt.Sprintf("create table %s.dst2(val3 varchar(128), val varchar(128), id2 int)", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table src1",
		fmt.Sprintf("drop table %s.dst1", vrepldb),
		"drop table src2",
		fmt.Sprintf("drop table %s.dst2", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "dst1",
			Filter: "select * from src1",
		}, {
			Match:  "dst2",
			Filter: "select val3, val, id2 from src2",
		}},
	}

	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	query := binlogplayer.CreateVReplicationState("test", bls, "", binlogdatapb.VReplicationWorkflowState_Init, playerEngine.dbName, 0, 0)
	qr, err := playerEngine.Exec(query)
	require.NoError(t, err)
	defer func() {
		query := fmt.Sprintf("delete from _vt.vreplication where id = %d", qr.InsertID)
		_, err := playerEngine.Exec(query)
		require.NoError(t, err)
		expectDeleteQueries(t)
	}()

	expectNontxQueries(t, qh.Expect(
		"/insert into _vt.vreplication",
		"/update _vt.vreplication set message=",
		"/insert into _vt.copy_state",
		"/update _vt.vreplication set state",
		// The first fast-forward has no starting point. So, it just saves the current position.
		"insert into dst1(id,val,val3,id2) values (1,'aaa','aaa1',10), (2,'bbb','bbb2',20)",
		`/insert into _vt.copy_state \(lastpk, vrepl_id, table_name\) values \(_binary'fields:{name:"id" type:INT32 charset:63 flags:53251} rows:{lengths:1 values:"2"}'.*`,
		// copy of dst1 is done: delete from copy_state.
		"/delete cs, pca from _vt.copy_state as cs left join _vt.post_copy_action as pca on cs.vrepl_id=pca.vrepl_id and cs.table_name=pca.table_name.*dst1",
		"insert into dst2(val3,val,id2) values ('aaa1','aaa',10), ('bbb2','bbb',20)",
		`/insert into _vt.copy_state \(lastpk, vrepl_id, table_name\) values \(_binary'fields:{name:"id" type:INT32 charset:63 flags:53251} rows:{lengths:1 values:"2"}'.*`,
		// copy of dst2 is done: delete from copy_state.
		"/delete cs, pca from _vt.copy_state as cs left join _vt.post_copy_action as pca on cs.vrepl_id=pca.vrepl_id and cs.table_name=pca.table_name.*dst2",
		"/update _vt.vreplication set state",
	), recvTimeout)

	expectData(t, "dst1", [][]string{
		{"1", "aaa", "1aaa", "aaa1", "10"},
		{"2", "bbb", "2bbb", "bbb2", "20"},
	})
	expectData(t, "dst2", [][]string{
		{"aaa1", "aaa", "10"},
		{"bbb2", "bbb", "20"},
	})
}

func TestCopyTablesWithInvalidDates(t *testing.T) {
	testVcopierTestCases(t, testCopyTablesWithInvalidDates, commonVcopierTestCases())
}

func testCopyTablesWithInvalidDates(t *testing.T) {
	defer deleteTablet(addTablet(100))

	conn, err := env.Mysqld.GetDbaConnection(t.Context())
	require.NoError(t, err)

	// default mysql flavor allows invalid dates: so disallow explicitly for this test
	if _, err := conn.ExecuteFetch("SET @@session.sql_mode=REPLACE(REPLACE(@@session.sql_mode, 'NO_ZERO_DATE', ''), 'NO_ZERO_IN_DATE', '')", 0, false); err != nil {
		fmt.Fprintf(os.Stderr, "%v", err)
	}
	defer func() {
		if _, err := conn.ExecuteFetch("SET @@session.sql_mode=REPLACE(@@session.sql_mode, ',NO_ZERO_DATE,NO_ZERO_IN_DATE','')", 0, false); err != nil {
			fmt.Fprintf(os.Stderr, "%v", err)
		}
	}()

	execConnStatements(t, conn, []string{
		"create table src1(id int, dt date, primary key(id))",
		fmt.Sprintf("create table %s.dst1(id int, dt date, primary key(id))", vrepldb),
		"insert into src1 values(1, '2020-01-12'), (2, '0000-00-00');",
	})

	defer execConnStatements(t, conn, []string{
		"drop table src1",
		fmt.Sprintf("drop table %s.dst1", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "dst1",
			Filter: "select * from src1",
		}},
	}

	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	query := binlogplayer.CreateVReplicationState("test", bls, "", binlogdatapb.VReplicationWorkflowState_Init, playerEngine.dbName, 0, 0)
	qr, err := playerEngine.Exec(query)
	require.NoError(t, err)

	expectDBClientQueries(t, qh.Expect(
		"/insert into _vt.vreplication",
		"/update _vt.vreplication set message='Picked source tablet.*",
		// Create the list of tables to copy and transition to Copying state.
		"begin",
		"/insert into _vt.copy_state",
		"/update _vt.vreplication set state='Copying'",
		"commit",
		// The first fast-forward has no starting point. So, it just saves the current position.
		"/update _vt.vreplication set pos=",
	).Then(qh.Eventually(
		"begin",
		"insert into dst1(id,dt) values (1,'2020-01-12'), (2,'0000-00-00')",
		`/insert into _vt.copy_state \(lastpk, vrepl_id, table_name\) values \(_binary'fields:{name:"id" type:INT32 charset:63 flags:53251} rows:{lengths:1 values:"2"}'.*`,
		"commit",
	)).Then(qh.Immediately(
		// copy of dst1 is done: delete from copy_state.
		"/delete cs, pca from _vt.copy_state as cs left join _vt.post_copy_action as pca on cs.vrepl_id=pca.vrepl_id and cs.table_name=pca.table_name.*dst1",
		// All tables copied. Final catch up followed by Running state.
		"/update _vt.vreplication set state='Running'",
	)))

	expectData(t, "dst1", [][]string{
		{"1", "2020-01-12"},
		{"2", "0000-00-00"},
	})

	query = fmt.Sprintf("delete from _vt.vreplication where id = %d", qr.InsertID)
	_, err = playerEngine.Exec(query)
	require.NoError(t, err)
	expectDBClientQueries(t, qh.Expect(
		"begin",
		"/delete from _vt.vreplication",
		"/delete from _vt.copy_state",
		"/delete from _vt.post_copy_action",
		"commit",
	))
}

func supportsInvisibleColumns() bool {
	if env.HasCapability(testenv.ServerCapabilityInvisibleColumn) {
		return true
	}
	log.Info(fmt.Sprintf("invisible columns not supported in %d.%d.%d", env.DBMajorVersion, env.DBMinorVersion, env.DBPatchVersion))
	return false
}

func TestCopyInvisibleColumns(t *testing.T) {
	testVcopierTestCases(t, testCopyInvisibleColumns, commonVcopierTestCases())
}

func testCopyInvisibleColumns(t *testing.T) {
	if !supportsInvisibleColumns() {
		t.Skip()
	}

	defer deleteTablet(addTablet(100))

	execStatements(t, []string{
		"create table src1(id int, id2 int, inv1 int invisible, inv2 int invisible, primary key(id, inv1))",
		"insert into src1(id, id2, inv1, inv2) values(2, 20, 200, 2000), (1, 10, 100, 1000)",
		fmt.Sprintf("create table %s.dst1(id int, id2 int, inv1 int invisible, inv2 int invisible, primary key(id, inv1))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table src1",
		fmt.Sprintf("drop table %s.dst1", vrepldb),
	})
	env.SchemaEngine.Reload(t.Context())

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "dst1",
			Filter: "select * from src1",
		}},
	}

	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	query := binlogplayer.CreateVReplicationState("test", bls, "", binlogdatapb.VReplicationWorkflowState_Init, playerEngine.dbName, 0, 0)
	qr, err := playerEngine.Exec(query)
	require.NoError(t, err)
	defer func() {
		query := fmt.Sprintf("delete from _vt.vreplication where id = %d", qr.InsertID)
		_, err := playerEngine.Exec(query)
		require.NoError(t, err)
		expectDeleteQueries(t)
	}()

	expectNontxQueries(t, qh.Expect(
		"/insert into _vt.vreplication",
		"/update _vt.vreplication set message=",
		"/insert into _vt.copy_state",
		"/update _vt.vreplication set state='Copying'",
		// The first fast-forward has no starting point. So, it just saves the current position.
		"insert into dst1(id,id2,inv1,inv2) values (1,10,100,1000), (2,20,200,2000)",
		`/insert into _vt.copy_state \(lastpk, vrepl_id, table_name\) values \(_binary'fields:{name:"id" type:INT32 charset:63 flags:53251} fields:{name:"inv1" type:INT32 charset:63 flags:53251} rows:{lengths:1 lengths:3 values:"2200"}'.*`,
		// copy of dst1 is done: delete from copy_state.
		"/delete cs, pca from _vt.copy_state as cs left join _vt.post_copy_action as pca on cs.vrepl_id=pca.vrepl_id and cs.table_name=pca.table_name.*dst1",
		"/update _vt.vreplication set state='Running'",
	), recvTimeout)

	expectData(t, "dst1", [][]string{
		{"1", "10"},
		{"2", "20"},
	})
	expectQueryResult(t, "select id,id2,inv1,inv2 from vrepl.dst1", [][]string{
		{"1", "10", "100", "1000"},
		{"2", "20", "200", "2000"},
	})
}

// TestPlayerCopyRetryClearsKeptError makes the copy phase fail with a
// retryable error until the test has seen three copy errors, then lets a retry
// copy the rows, and reads the committed stream row on a separate connection
// while the controller retries. The kept error must stay visible until a retry
// has copied rows, and that retry must clear it before the copy phase ends. In
// the regular copy, each retry's catch-up and fast-forward save a position
// before the copy fails again, and neither may clear it. The atomic case
// resumes an atomic copy that an earlier run started, as after a restart. The
// controller fails an atomic copy on any copy error only in the run that
// started it, the one whose in-memory state is Copying, so it retries the copy
// errors of a run that resumes one. In the "one packet" cases, every row
// arrives in the table's last packet, so the retry commits them only after its
// last packet arrives.
func TestPlayerCopyRetryClearsKeptError(t *testing.T) {
	t.Run("retry succeeds", func(t *testing.T) {
		testPlayerCopyRetryClearsKeptError(t, false, false)
	})
	t.Run("retry succeeds in one packet", func(t *testing.T) {
		testPlayerCopyRetryClearsKeptError(t, false, true)
	})
	t.Run("atomic retry succeeds", func(t *testing.T) {
		testPlayerCopyRetryClearsKeptError(t, true, false)
	})
	t.Run("atomic retry succeeds in one packet", func(t *testing.T) {
		testPlayerCopyRetryClearsKeptError(t, true, true)
	})
}

func testPlayerCopyRetryClearsKeptError(t *testing.T, atomicCopy, onePacket bool) {
	defer deleteTablet(addTablet(100))

	// Long enough for the poller to see each error before the next retry.
	savedRetryDelay := vttablet.DefaultVReplicationConfig.RetryDelay
	defer func() { vttablet.DefaultVReplicationConfig.RetryDelay = savedRetryDelay }()
	vttablet.DefaultVReplicationConfig.RetryDelay = 100 * time.Millisecond

	savedWaitRetryTime := waitRetryTime
	defer func() { waitRetryTime = savedWaitRetryTime }()
	waitRetryTime = 10 * time.Millisecond

	// One insert worker commits each packet's rows before the next packet
	// arrives, which the check for a clear in the middle of the copy relies on.
	savedWorkers := vttablet.DefaultVReplicationConfig.ParallelInsertWorkers
	defer func() { vttablet.DefaultVReplicationConfig.ParallelInsertWorkers = savedWorkers }()
	vttablet.DefaultVReplicationConfig.ParallelInsertWorkers = 1

	const triggerErr = "retryable copy failure"
	// Each row is larger than the vstreamer packet size, so each one is sent
	// in its own packet and the copy has more rows to stream after the first
	// ones are copied. Small rows all fit in one packet.
	rowSize := 2 * vttablet.VStreamerDefaultPacketSize
	if onePacket {
		rowSize = 10
	}
	execStatements(t, []string{
		"create table src(id int, val longblob, primary key(id))",
		fmt.Sprintf("insert into src values(1, repeat('a', %d)), (2, repeat('b', %d)), (3, repeat('c', %d))", rowSize, rowSize, rowSize),
		fmt.Sprintf("create table %s.dst(id int, val longblob, primary key(id))", vrepldb),
		// SIGNAL 45000 is not an unrecoverable error, so the controller retries.
		fmt.Sprintf("create trigger %s.dst_fail before insert on %s.dst for each row signal sqlstate '45000' set message_text='%s'", vrepldb, vrepldb, triggerErr),
	})
	defer execStatements(t, []string{
		"drop table src",
		fmt.Sprintf("drop table %s.dst", vrepldb),
	})

	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{
				Match:  "dst",
				Filter: "select * from src",
			}},
		},
		OnDdl: binlogdatapb.OnDDLAction_IGNORE,
	}

	// Samples of the committed stream row, read on a separate connection, by
	// a poller and right before each packet of rows reaches the copier, which
	// is after the retry's catch-up and fast-forward.
	type sample struct {
		at, state, message string
		rows               int64
	}
	var (
		mu      sync.Mutex
		samples []sample
		id      int64
	)
	takeSample := func() {
		mu.Lock()
		streamID := id
		mu.Unlock()
		if streamID == 0 {
			return
		}
		qr, err := env.Mysqld.FetchSuperQuery(context.Background(), fmt.Sprintf(
			"select now(6), state, ifnull(message, ''), (select count(*) from %s.dst) from _vt.vreplication where id=%d", vrepldb, streamID))
		if err != nil || len(qr.Rows) != 1 {
			return
		}
		rows, _ := qr.Rows[0][3].ToInt64()
		mu.Lock()
		defer mu.Unlock()
		samples = append(samples, sample{qr.Rows[0][0].ToString(), qr.Rows[0][1].ToString(), qr.Rows[0][2].ToString(), rows})
	}
	vstreamRowsSendHook = func(context.Context) { takeSample() }
	defer func() { vstreamRowsSendHook = nil }()
	stopPoller := make(chan struct{})
	var pollerDone sync.WaitGroup
	pollerDone.Go(func() {
		for {
			select {
			case <-stopPoller:
				return
			case <-time.After(5 * time.Millisecond):
				takeSample()
			}
		}
	})

	state := binlogdatapb.VReplicationWorkflowState_Init
	subType := binlogdatapb.VReplicationWorkflowSubType_None
	if atomicCopy {
		// An atomic copy streams every table in the source database.
		qr, err := env.Mysqld.FetchSuperQuery(t.Context(), fmt.Sprintf(
			"select table_name from information_schema.tables"+
				" where table_schema = '%s' and table_type = 'BASE TABLE'",
			env.KeyspaceName))
		require.NoError(t, err)
		require.Len(t, qr.Rows, 1, "tables in the source database: %v", qr.Rows)
		// The stream starts once its copy state is in place, below.
		state = binlogdatapb.VReplicationWorkflowState_Stopped
		subType = binlogdatapb.VReplicationWorkflowSubType_AtomicCopy
	}
	query := binlogplayer.CreateVReplicationState("test", bls, "", state,
		playerEngine.dbName, 0, subType)
	qr, err := playerEngine.Exec(query)
	require.NoError(t, err)
	if atomicCopy {
		// An atomic copy deletes a table's copy state by the source table's
		// name, which MoveTables keeps on the target.
		execStatements(t, []string{fmt.Sprintf(
			"insert into _vt.copy_state(vrepl_id, table_name) values (%d, 'src')", qr.InsertID)})
		_, err := playerEngine.Exec(fmt.Sprintf(
			"update _vt.vreplication set state='Copying' where id = %d", qr.InsertID))
		require.NoError(t, err)
	}
	mu.Lock()
	id = int64(qr.InsertID)
	mu.Unlock()
	defer func() {
		_, err := playerEngine.Exec(fmt.Sprintf("delete from _vt.vreplication where id = %d", qr.InsertID))
		require.NoError(t, err)
		// The stream may have been retrying, so skip to the deletes.
		timeout := time.After(recvTimeout)
		for {
			select {
			case got := <-globalDBQueries:
				if strings.HasPrefix(got, "delete from _vt.post_copy_action") {
					drainQuietDBQueries(t)
					return
				}
			case <-timeout:
				require.FailNow(t, "the stream was not deleted")
			}
		}
	}()

	// Drain the query log, which the stream would otherwise block on, count
	// the copy errors the stream writes, and see whether it clears the kept
	// error before the copy phase ends, when the stream switches to Running.
	clearQuery := fmt.Sprintf("update _vt.vreplication set message='' where id=%d", qr.InsertID)
	timeout := time.After(30 * time.Second)
	copyErrors := 0
	clearedBeforeRunning := false
	for done := false; !done; {
		var got string
		select {
		case got = <-globalDBQueries:
		case <-timeout:
			require.FailNow(t, "timed out", "copy errors: %d", copyErrors)
		}
		switch {
		case strings.HasPrefix(got, "update _vt.vreplication set message=") && strings.Contains(got, triggerErr):
			copyErrors++
			if copyErrors == 3 {
				execStatements(t, []string{fmt.Sprintf("drop trigger %s.dst_fail", vrepldb)})
			}
		case got == clearQuery:
			clearedBeforeRunning = true
		case strings.HasPrefix(got, "update _vt.vreplication set state='Running'"):
			done = true
		}
	}
	close(stopPoller)
	pollerDone.Wait()
	takeSample()

	mu.Lock()
	defer mu.Unlock()
	slices.SortStableFunc(samples, func(a, b sample) int { return strings.Compare(a.at, b.at) })
	errorSeen, clearedMidCopy := false, false
	for i, s := range samples {
		if strings.Contains(s.message, triggerErr) {
			errorSeen = true
			continue
		}
		if !errorSeen {
			continue
		}
		if s.rows == 0 {
			require.FailNow(t, "the kept error was cleared before the retry copied rows",
				"sample %d: state=%q message=%q rows=%d", i, s.state, s.message, s.rows)
		}
		if s.state == binlogdatapb.VReplicationWorkflowState_Copying.String() &&
			s.message == "" && s.rows < 3 {
			clearedMidCopy = true
		}
	}
	require.True(t, errorSeen, "the copy error was never visible")
	last := samples[len(samples)-1]
	// The retry clears the kept error once it has copied rows: with a packet
	// per row, before it has copied them all, as the sample taken before the
	// last packet shows. Either way, it clears it before the copy phase ends,
	// and the stream ends up Running with no message.
	if !onePacket {
		require.True(t, clearedMidCopy, "the retry did not clear the kept error while copying rows")
	}
	require.True(t, clearedBeforeRunning,
		"the retry did not clear the kept error before the copy phase ended")
	require.Equal(t, binlogdatapb.VReplicationWorkflowState_Running.String(), last.state)
	require.Empty(t, last.message)
	require.EqualValues(t, 3, last.rows)
}

// appThrottleChecker is a throttleChecker that denies, while deny is set, the
// checks of the apps whose name starts with app, and allows all others.
type appThrottleChecker struct {
	fakeThrottleChecker
	app throttlerapp.Name
}

func (f *appThrottleChecker) ThrottleCheckOKOrWaitAppName(ctx context.Context, appName throttlerapp.Name) (*throttle.CheckResult, bool) {
	if !strings.HasPrefix(appName.String(), f.app.String()) {
		return &throttle.CheckResult{
			ResponseCode: tabletmanagerdatapb.CheckThrottlerResponseCode_OK,
			AppName:      appName.String(),
		}, true
	}
	return f.fakeThrottleChecker.ThrottleCheckOKOrWaitAppName(ctx, appName)
}

// TestPlayerCopyRetryThrottledClearsKeptError makes the copy phase fail with
// a retryable error, then denies the vcopier's throttler checks. The retry's
// copy then waits on the throttler without copying rows, for as long as the
// throttling lasts, so it must clear the kept error once it is throttled:
// time_throttled and component_throttled explain why the stream does not
// progress.
func TestPlayerCopyRetryThrottledClearsKeptError(t *testing.T) {
	defer deleteTablet(addTablet(100))

	savedRetryDelay := vttablet.DefaultVReplicationConfig.RetryDelay
	defer func() { vttablet.DefaultVReplicationConfig.RetryDelay = savedRetryDelay }()
	vttablet.DefaultVReplicationConfig.RetryDelay = 100 * time.Millisecond

	savedWaitRetryTime := waitRetryTime
	defer func() { waitRetryTime = savedWaitRetryTime }()
	waitRetryTime = 10 * time.Millisecond

	setGlobalThrottledCount(t)
	throttler := &appThrottleChecker{app: throttlerapp.VCopierName}
	savedThrottlerClient := playerEngine.throttlerClient
	defer func() { playerEngine.throttlerClient = savedThrottlerClient }()
	playerEngine.throttlerClient = throttler

	const triggerErr = "retryable copy failure"
	execStatements(t, []string{
		"create table src(id int, val varbinary(128), primary key(id))",
		"insert into src values(1, 'a'), (2, 'b'), (3, 'c')",
		fmt.Sprintf("create table %s.dst(id int, val varbinary(128), primary key(id))", vrepldb),
		// SIGNAL 45000 is not an unrecoverable error, so the controller retries.
		fmt.Sprintf("create trigger %s.dst_fail before insert on %s.dst for each row signal sqlstate '45000' set message_text='%s'", vrepldb, vrepldb, triggerErr),
	})
	defer execStatements(t, []string{
		"drop table src",
		fmt.Sprintf("drop table %s.dst", vrepldb),
	})

	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{
				Match:  "dst",
				Filter: "select * from src",
			}},
		},
		OnDdl: binlogdatapb.OnDDLAction_IGNORE,
	}
	query := binlogplayer.CreateVReplicationState("test", bls, "", binlogdatapb.VReplicationWorkflowState_Init, playerEngine.dbName, 0, 0)
	qr, err := playerEngine.Exec(query)
	require.NoError(t, err)
	defer func() {
		_, err := playerEngine.Exec(fmt.Sprintf("delete from _vt.vreplication where id = %d", qr.InsertID))
		require.NoError(t, err)
		// The stream may have been retrying, so skip to the deletes.
		timeout := time.After(recvTimeout)
		for {
			select {
			case got := <-globalDBQueries:
				if strings.HasPrefix(got, "delete from _vt.post_copy_action") {
					drainQuietDBQueries(t)
					return
				}
			case <-timeout:
				require.FailNow(t, "the stream was not deleted")
			}
		}
	}()
	defer throttler.deny.Store(false)

	streamRow := func() (message, component string, rows int64) {
		qr, err := env.Mysqld.FetchSuperQuery(t.Context(), fmt.Sprintf(
			"select ifnull(message, ''), component_throttled, (select count(*) from %s.dst) from _vt.vreplication where id=%d", vrepldb, qr.InsertID))
		require.NoError(t, err)
		require.Len(t, qr.Rows, 1)
		rows, err = qr.Rows[0][2].ToInt64()
		require.NoError(t, err)
		return qr.Rows[0][0].ToString(), qr.Rows[0][1].ToString(), rows
	}

	// Drain the query log, which the stream would otherwise block on. Once
	// the copy has failed twice, so that the kept error has been through a
	// retry, deny the vcopier's checks: the next retry's catch-up and
	// fast-forward still run, and its copy then waits on the throttler.
	timeout := time.After(15 * time.Second)
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	copyErrors := 0
	for {
		select {
		case got := <-globalDBQueries:
			if strings.HasPrefix(got, "update _vt.vreplication set message=") && strings.Contains(got, triggerErr) {
				copyErrors++
				if copyErrors == 2 {
					message, _, _ := streamRow()
					require.Contains(t, message, triggerErr)
					throttler.deny.Store(true)
				}
			}
		case <-tick.C:
			if !throttler.deny.Load() {
				continue
			}
			message, component, rows := streamRow()
			require.Zero(t, rows)
			if component == throttlerapp.VCopierName.String() && message == "" {
				return
			}
		case <-timeout:
			message, component, rows := streamRow()
			require.FailNow(t, "the throttled retry did not clear the kept error",
				"copy errors: %d, message: %q, component_throttled: %q, rows: %d", copyErrors, message, component, rows)
		}
	}
}
