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
	"math"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nsf/jsondiff"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/binlog/binlogplayer"
	"vitess.io/vitess/go/vt/log/logtest"
	vttablet "vitess.io/vitess/go/vt/vttablet/common"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/throttlerapp"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/vstreamer/testenv"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	qh "vitess.io/vitess/go/vt/vttablet/tabletmanager/vreplication/queryhistory"
)

type (
	// fakeThrottleChecker is a throttleChecker whose verdict the test
	// controls: while deny is set every check is refused, as for a tablet
	// whose lag-gated throttler checks are being denied.
	fakeThrottleChecker struct {
		deny atomic.Bool
	}
)

func (f *fakeThrottleChecker) ThrottleCheckOKOrWaitAppName(_ context.Context, appName throttlerapp.Name) (*throttle.CheckResult, bool) {
	if f.deny.Load() {
		// Mimic the real client's denial pacing so the caller's check
		// loop does not spin hot, but pace faster than the real client:
		// the vplayer refreshes its denial timestamp once per check, and
		// a wide refresh-to-deadline margin keeps a paused CI runner
		// from letting the stall timer see a stale denial.
		time.Sleep(50 * time.Millisecond)
		return &throttle.CheckResult{
			ResponseCode: tabletmanagerdatapb.CheckThrottlerResponseCode_THRESHOLD_EXCEEDED,
			AppName:      appName.String(),
		}, false
	}
	return &throttle.CheckResult{
		ResponseCode: tabletmanagerdatapb.CheckThrottlerResponseCode_OK,
		AppName:      appName.String(),
	}, true
}

var testGTIDCounter atomic.Uint64

func uniqueTestGTID() string {
	now := uint64(time.Now().UnixNano())
	seq := testGTIDCounter.Add(1)
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x:%d",
		uint32(now>>32),
		uint16(now>>16),
		uint16(now),
		uint16(seq>>16),
		seq&0xffffffffffff,
		100+seq,
	)
}

// TestPlayerGeneratedInvisiblePrimaryKey confirms that the gipk column is replicated by vplayer, both for target
// tables that have a gipk column and those that make it visible.
func TestPlayerGeneratedInvisiblePrimaryKey(t *testing.T) {
	if !env.HasCapability(testenv.ServerCapabilityGeneratedInvisiblePrimaryKey) {
		t.Skip("skipping test as server does not support generated invisible primary keys")
	}
	defer deleteTablet(addTablet(100))

	execStatements(t, []string{
		"SET @@session.sql_generate_invisible_primary_key=ON;",
		"create table t1(val varchar(128))",
		fmt.Sprintf("create table %s.t1(val varchar(128))", vrepldb),
		"create table t2(val varchar(128))",
		"SET @@session.sql_generate_invisible_primary_key=OFF;",
		fmt.Sprintf("create table %s.t2(my_row_id int, val varchar(128), primary key(my_row_id))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table t1",
		fmt.Sprintf("drop table %s.t1", vrepldb),
		"drop table t2",
		fmt.Sprintf("drop table %s.t2", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "t1",
			Filter: "select * from t1",
		}, {
			Match:  "t2",
			Filter: "select * from t2",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	cancel, _ := startVReplication(t, bls, "")
	defer cancel()

	testcases := []struct {
		input       string
		output      string
		table       string
		data        [][]string
		query       string
		queryResult [][]string
	}{{
		input:  "insert into t1(val) values ('aaa')",
		output: "insert into t1(my_row_id,val) values (1,'aaa')",
		table:  "t1",
		data: [][]string{
			{"aaa"},
		},
		query: "select my_row_id, val from t1",
		queryResult: [][]string{
			{"1", "aaa"},
		},
	}, {
		input:  "insert into t2(val) values ('bbb')",
		output: "insert into t2(my_row_id,val) values (1,'bbb')",
		table:  "t2",
		data: [][]string{
			{"1", "bbb"},
		},
		query: "select my_row_id, val from t2",
		queryResult: [][]string{
			{"1", "bbb"},
		},
	}}

	for _, tcases := range testcases {
		execStatements(t, []string{tcases.input})
		output := qh.Expect(tcases.output)
		expectNontxQueries(t, output, recvTimeout)
		if tcases.table != "" {
			expectData(t, tcases.table, tcases.data)
		}
		if tcases.query != "" {
			expectQueryResult(t, tcases.query, tcases.queryResult)
		}
	}
}

func TestPlayerInvisibleColumns(t *testing.T) {
	if !supportsInvisibleColumns() {
		t.Skip()
	}
	defer deleteTablet(addTablet(100))

	execStatements(t, []string{
		"create table t1(id int, val varchar(20), id2 int invisible, pk2 int invisible, primary key(id, pk2))",
		fmt.Sprintf("create table %s.t1(id int, val varchar(20), id2 int invisible, pk2 int invisible, primary key(id, pk2))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table t1",
		fmt.Sprintf("drop table %s.t1", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "t1",
			Filter: "select * from t1",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	cancel, _ := startVReplication(t, bls, "")
	defer cancel()

	testcases := []struct {
		input       string
		output      string
		table       string
		data        [][]string
		query       string
		queryResult [][]string
	}{{
		input:  "insert into t1(id,val,id2,pk2) values (1,'aaa',10,100)",
		output: "insert into t1(id,val,id2,pk2) values (1,'aaa',10,100)",
		table:  "t1",
		data: [][]string{
			{"1", "aaa"},
		},
		query: "select id, val, id2, pk2 from t1",
		queryResult: [][]string{
			{"1", "aaa", "10", "100"},
		},
	}}

	for _, tcases := range testcases {
		execStatements(t, []string{tcases.input})
		output := qh.Expect(tcases.output)
		expectNontxQueries(t, output, recvTimeout)
		time.Sleep(1 * time.Second)
		if tcases.table != "" {
			expectData(t, tcases.table, tcases.data)
		}
		if tcases.query != "" {
			expectQueryResult(t, tcases.query, tcases.queryResult)
		}
	}
}

func TestHeartbeatFrequencyFlag(t *testing.T) {
	origVReplicationHeartbeatUpdateInterval := vttablet.DefaultVReplicationConfig.HeartbeatUpdateInterval
	defer func() {
		vttablet.DefaultVReplicationConfig.HeartbeatUpdateInterval = origVReplicationHeartbeatUpdateInterval
	}()

	stats := binlogplayer.NewStats()
	defer stats.Stop()
	vp := &vplayer{tablePlansMu: &sync.RWMutex{}, serialMu: &sync.Mutex{}, vr: &vreplicator{
		dbClient:       newVDBClient(realDBClientFactory(), stats, vttablet.DefaultVReplicationConfig.RelayLogMaxItems),
		stats:          stats,
		workflowConfig: vttablet.DefaultVReplicationConfig,
	}}

	type testcount struct {
		count      int
		mustUpdate bool
	}
	type testcase struct {
		name     string
		interval int
		counts   []testcount
	}
	testcases := []*testcase{
		{"default frequency", 1, []testcount{{count: 0, mustUpdate: false}, {1, true}}},
		{"custom frequency", 4, []testcount{{count: 0, mustUpdate: false}, {count: 3, mustUpdate: false}, {4, true}}},
		{"minumum frequency", 61, []testcount{{count: 59, mustUpdate: false}, {count: 60, mustUpdate: true}, {61, true}}},
	}
	for _, tcase := range testcases {
		t.Run(tcase.name, func(t *testing.T) {
			vttablet.DefaultVReplicationConfig.HeartbeatUpdateInterval = tcase.interval
			for _, tcount := range tcase.counts {
				vp.numAccumulatedHeartbeats = tcount.count
				require.Equal(t, tcount.mustUpdate, vp.mustUpdateHeartbeat())
			}
		})
	}
}

func TestVReplicationTimeUpdated(t *testing.T) {
	ctx := t.Context()
	defer deleteTablet(addTablet(100))
	execStatements(t, []string{
		"create table t1(id int, val varchar(128), primary key(id))",
		fmt.Sprintf("create table %s.t1(id int, val varchar(128), primary key(id))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table t1",
		fmt.Sprintf("drop table %s.t1", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match: "/.*",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	cancel, _ := startVReplication(t, bls, "")
	defer cancel()

	execStatements(t, []string{
		"insert into t1 values(1, 'aaa')",
	})

	getTimestamps := func() (int64, int64, int64) {
		qr, err := env.Mysqld.FetchSuperQuery(ctx, "select time_updated, transaction_timestamp, time_heartbeat from _vt.vreplication")
		require.NoError(t, err)
		require.NotNil(t, qr)
		require.Len(t, qr.Rows, 1)
		row := qr.Named().Row()
		timeUpdated, err := row.ToInt64("time_updated")
		require.NoError(t, err)
		transactionTimestamp, err := row.ToInt64("transaction_timestamp")
		require.NoError(t, err)
		timeHeartbeat, err := row.ToInt64("time_heartbeat")
		require.NoError(t, err)
		return timeUpdated, transactionTimestamp, timeHeartbeat
	}
	expectNontxQueries(t, qh.Expect("insert into t1(id,val) values (1,'aaa')"), recvTimeout)
	time.Sleep(1 * time.Second)
	timeUpdated1, transactionTimestamp1, timeHeartbeat1 := getTimestamps()
	time.Sleep(2 * time.Second)
	timeUpdated2, _, timeHeartbeat2 := getTimestamps()
	require.Greater(t, timeUpdated2, timeUpdated1, "time_updated not updated")
	require.Greater(t, timeUpdated2, transactionTimestamp1, "transaction_timestamp should not be < time_updated")
	require.Greater(t, timeHeartbeat2, timeHeartbeat1, "time_heartbeat not updated")
}

func TestCharPK(t *testing.T) {
	defer deleteTablet(addTablet(100))

	execStatements(t, []string{
		"create table t1(id int, val binary(2), primary key(val))",
		fmt.Sprintf("create table %s.t1(id int, val binary(2), primary key(val))", vrepldb),
		"create table t2(id int, val char(2), primary key(val))",
		fmt.Sprintf("create table %s.t2(id int, val char(2), primary key(val))", vrepldb),
		"create table t3(id int, val varbinary(2), primary key(val))",
		fmt.Sprintf("create table %s.t3(id int, val varbinary(2), primary key(val))", vrepldb),
		"create table t4(id int, val varchar(2), primary key(val))",
		fmt.Sprintf("create table %s.t4(id int, val varchar(2), primary key(val))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table t1",
		fmt.Sprintf("drop table %s.t1", vrepldb),
		"drop table t2",
		fmt.Sprintf("drop table %s.t2", vrepldb),
		"drop table t3",
		fmt.Sprintf("drop table %s.t3", vrepldb),
		"drop table t4",
		fmt.Sprintf("drop table %s.t4", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "t1",
			Filter: "select * from t1",
		}, {
			Match:  "t2",
			Filter: "select * from t2",
		}, {
			Match:  "t3",
			Filter: "select * from t3",
		}, {
			Match:  "t4",
			Filter: "select * from t4",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	cancel, _ := startVReplication(t, bls, "")
	defer cancel()

	testcases := []struct {
		input  string
		output string
		table  string
		data   [][]string
	}{{ // binary(2)
		input:  "insert into t1 values(1, 'a')",
		output: "insert into t1(id,val) values (1,_binary'a\\0')",
		table:  "t1",
		data: [][]string{
			{"1", "a\000"},
		},
	}, {
		input:  "update t1 set id = 2 where val = 'a\000'",
		output: "update t1 set id=2 where val=_binary'a\\0'",
		table:  "t1",
		data: [][]string{
			{"2", "a\000"},
		},
	}, { // char(2)
		input:  "insert into t2 values(1, 'a')",
		output: "insert into t2(id,val) values (1,'a')",
		table:  "t2",
		data: [][]string{
			{"1", "a"},
		},
	}, {
		input:  "update t2 set id = 2 where val = 'a'",
		output: "update t2 set id=2 where val='a'",
		table:  "t2",
		data: [][]string{
			{"2", "a"},
		},
	}, { // varbinary(2)
		input:  "insert into t3 values(1, 'a')",
		output: "insert into t3(id,val) values (1,_binary'a')",
		table:  "t3",
		data: [][]string{
			{"1", "a"},
		},
	}, {
		input:  "update t3 set id = 2 where val = 'a'",
		output: "update t3 set id=2 where val=_binary'a'",
		table:  "t3",
		data: [][]string{
			{"2", "a"},
		},
	}, { // varchar(2)
		input:  "insert into t4 values(1, 'a')",
		output: "insert into t4(id,val) values (1,'a')",
		table:  "t4",
		data: [][]string{
			{"1", "a"},
		},
	}, {
		input:  "update t4 set id = 2 where val = 'a'",
		output: "update t4 set id=2 where val='a'",
		table:  "t4",
		data: [][]string{
			{"2", "a"},
		},
	}}

	for _, tcases := range testcases {
		execStatements(t, []string{tcases.input})
		output := qh.Expect(
			"begin",
			tcases.output,
			"/update _vt.vreplication set pos",
			"commit",
		)
		expectDBClientQueries(t, output)
		if tcases.table != "" {
			expectData(t, tcases.table, tcases.data)
		}
	}
}

func TestRollup(t *testing.T) {
	defer deleteTablet(addTablet(100))

	execStatements(t, []string{
		"create table t1(id int, val varchar(20), primary key(id))",
		fmt.Sprintf("create table %s.t1(rollupname varchar(20), kount int, primary key(rollupname))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table t1",
		fmt.Sprintf("drop table %s.t1", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "t1",
			Filter: "select 'total' as rollupname, count(*) as kount from t1 group by rollupname",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	cancel, _ := startVReplication(t, bls, "")
	defer cancel()

	testcases := []struct {
		input  string
		output string
		table  string
		data   [][]string
	}{{
		// Start with all nulls
		input:  "insert into t1 values(1, 'a')",
		output: "insert into t1(rollupname,kount) values ('total',1) on duplicate key update kount=kount+1",
		table:  "t1",
		data: [][]string{
			{"total", "1"},
		},
	}}

	for _, tcases := range testcases {
		execStatements(t, []string{tcases.input})
		output := qh.Expect(
			"begin",
			tcases.output,
			"/update _vt.vreplication set pos",
			"commit",
		)
		expectDBClientQueries(t, output)
		if tcases.table != "" {
			expectData(t, tcases.table, tcases.data)
		}
	}
}

func TestPlayerSavepoint(t *testing.T) {
	defer deleteTablet(addTablet(100))
	execStatements(t, []string{
		"create table t1(id int, primary key(id))",
		fmt.Sprintf("create table %s.t1(id int, primary key(id))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table t1",
		fmt.Sprintf("drop table %s.t1", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match: "/.*",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	cancel, _ := startVReplication(t, bls, "")
	// Issue a dummy change to ensure vreplication is initialized. Otherwise there
	// is a race between the DDLs and the schema loader of vstreamer.
	// Root cause seems to be with MySQL where t1 shows up in information_schema before
	// the actual table is created.
	execStatements(t, []string{"insert into t1 values(1)"})
	expectDBClientQueries(t, qh.Expect(
		"begin",
		"insert into t1(id) values (1)",
		"/update _vt.vreplication set pos=",
		"commit",
	))

	execStatements(t, []string{
		"begin",
		"savepoint vrepl_a",
		"insert into t1(id) values (2)",
		"savepoint vrepl_b",
		"insert into t1(id) values (3)",
		"release savepoint vrepl_b",
		"savepoint vrepl_a",
		"insert into t1(id) values (42)",
		"rollback work to savepoint vrepl_a",
		"commit",
	})
	expectDBClientQueries(t, qh.Expect(
		"begin",
		"/insert into t1.*2.*",
		"/insert into t1.*3.*",
		"/update _vt.vreplication set pos=",
		"commit",
	))
	cancel()
}

// TestPlayerForeignKeyCheck tests that we can insert a row into a child table without the corresponding foreign key
// if the foreign_key_checks is not set.
func TestPlayerForeignKeyCheck(t *testing.T) {
	doNotLogDBQueries = true
	defer func() { doNotLogDBQueries = false }()

	defer deleteTablet(addTablet(100))
	execStatements(t, []string{
		"create table parent(id int, name varchar(128), primary key(id))",
		fmt.Sprintf("create table %s.parent(id int, name varchar(128), primary key(id))", vrepldb),
		"create table child(id int, parent_id int, name varchar(128), primary key(id), foreign key(parent_id) references parent(id) on delete cascade)",
		fmt.Sprintf("create table %s.child(id int, parent_id int, name varchar(128), primary key(id), foreign key(parent_id) references parent(id) on delete cascade)", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table child",
		fmt.Sprintf("drop table %s.child", vrepldb),
		"drop table parent",
		fmt.Sprintf("drop table %s.parent", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match: "/.*",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	cancel, _ := startVReplication(t, bls, "")

	testSetForeignKeyQueries = true
	defer func() {
		testSetForeignKeyQueries = false
	}()

	execStatements(t, []string{
		"insert into parent values(1, 'parent1')",
		"insert into child values(1, 1, 'child1')",
		"set foreign_key_checks=0",
		"insert into child values(2, 100, 'child100')",
	})
	expectData(t, "parent", [][]string{
		{"1", "parent1"},
	})
	expectData(t, "child", [][]string{
		{"1", "1", "child1"},
		{"2", "100", "child100"},
	})
	cancel()
}

// TestPlayerTargetTriggers checks that the parallel applier leaves the same
// rows as the serial one when a table on the target has a trigger that writes
// to another table. The trigger deletes the children of a deleted parent, and
// is only on the target, so the source's row events never mention those
// deletes. The child table has no trigger of its own: its transactions must
// still keep their order with the parent's. Another trigger numbers the rows
// of a table with a counter in a user variable, so it needs every transaction
// to run in the same session.
func TestPlayerTargetTriggers(t *testing.T) {
	doNotLogDBQueries = true
	t.Cleanup(func() { doNotLogDBQueries = false })
	defer deleteTablet(addTablet(100))

	config := vttablet.DefaultVReplicationConfig
	savedWorkers, savedMaxItems := config.ParallelReplicationWorkers, config.RelayLogMaxItems
	t.Cleanup(func() {
		config.ParallelReplicationWorkers, config.RelayLogMaxItems = savedWorkers, savedMaxItems
	})
	// Small fetches end a batch every few transactions, so that many deletes
	// of a parent are in the batch after the one that inserts its child.
	config.RelayLogMaxItems = 20

	// Each round inserts a child, deletes the parent of the child inserted
	// lag rounds before, and inserts another child of that deleted parent. In
	// the source's order the delete takes the first child but not the second.
	// It also inserts a row for the target to number.
	const parents, lag = 400, 5
	parentRows := make([]string, 0, parents)
	for id := 1; id <= parents; id++ {
		parentRows = append(parentRows, fmt.Sprintf("(%d)", id))
	}
	statements := make([]string, 0, 4*parents)
	var want, wantCounter [][]string
	for id := 1; id <= parents; id++ {
		statements = append(statements,
			fmt.Sprintf("insert into trigger_child values (%d, %d)", id, id),
			fmt.Sprintf("insert into trigger_counter values (%d, 0)", id))
		wantCounter = append(wantCounter, []string{strconv.Itoa(id), strconv.Itoa(id)})
		if id <= lag {
			continue
		}
		statements = append(statements,
			fmt.Sprintf("delete from trigger_parent where id = %d", id-lag),
			fmt.Sprintf("insert into trigger_child values (%d, %d)", parents+id, id-lag))
	}
	for id := parents - lag + 1; id <= parents; id++ {
		want = append(want, []string{strconv.Itoa(id), strconv.Itoa(id)})
	}
	for id := lag + 1; id <= parents; id++ {
		want = append(want, []string{strconv.Itoa(parents + id), strconv.Itoa(id - lag)})
	}

	for _, workers := range []int{1, 8} {
		t.Run(fmt.Sprintf("workers=%d", workers), func(t *testing.T) {
			config.ParallelReplicationWorkers = workers
			t.Cleanup(func() {
				execStatements(t, []string{
					"drop table if exists trigger_parent, trigger_child, trigger_counter",
					fmt.Sprintf("drop table if exists %s.trigger_parent, %s.trigger_child, %s.trigger_counter", vrepldb, vrepldb, vrepldb),
				})
			})
			for _, prefix := range []string{"", vrepldb + "."} {
				execStatements(t, []string{
					"create table " + prefix + "trigger_parent(id int, primary key(id))",
					"create table " + prefix + "trigger_child(id int, parent_id int, primary key(id), key(parent_id))",
					"create table " + prefix + "trigger_counter(id int, seq int, primary key(id))",
					"insert into " + prefix + "trigger_parent values " + strings.Join(parentRows, ", "),
				})
			}
			execStatements(t, []string{
				fmt.Sprintf("create trigger %s.trigger_parent_ad after delete on %s.trigger_parent "+
					"for each row delete from %s.trigger_child where parent_id = old.id", vrepldb, vrepldb, vrepldb),
				fmt.Sprintf("create trigger %s.trigger_parent_bi before insert on %s.trigger_parent "+
					"for each row set new.id = new.id", vrepldb, vrepldb),
				fmt.Sprintf("create trigger %s.trigger_counter_bi before insert on %s.trigger_counter "+
					"for each row set new.seq = (@trigger_seq := ifnull(@trigger_seq, 0) + 1)", vrepldb, vrepldb),
			})
			logs := logtest.Capture(t, slog.LevelInfo)

			// Start the stream behind the source, so that it has a backlog.
			startPos := primaryPosition(t)
			execStatements(t, statements)
			endPos := primaryPosition(t)
			cancel, id := startVReplication(t, &binlogdatapb.BinlogSource{
				Keyspace: env.KeyspaceName,
				Shard:    env.ShardName,
				Filter:   &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: "/trigger_.*"}}},
			}, startPos)
			defer cancel()

			require.EventuallyWithT(t, func(c *assert.CollectT) {
				qr, err := playerEngine.Exec(fmt.Sprintf("select pos from _vt.vreplication where id=%d", id))
				require.NoError(c, err)
				require.Len(c, qr.Rows, 1)
				got, err := binlogplayer.DecodePosition(qr.Rows[0][0].ToString())
				require.NoError(c, err)
				target, err := binlogplayer.DecodePosition(endPos)
				require.NoError(c, err)
				assert.True(c, got.AtLeast(target))
			}, 60*time.Second, 20*time.Millisecond)

			for table, want := range map[string][][]string{"trigger_child": want, "trigger_counter": wantCounter} {
				qr, err := env.Mysqld.FetchSuperQuery(t.Context(), fmt.Sprintf("select * from %s.%s order by id", vrepldb, table))
				require.NoError(t, err)
				got := make([][]string, 0, len(qr.Rows))
				for _, row := range qr.Rows {
					got = append(got, []string{row[0].ToString(), row[1].ToString()})
				}
				assert.Equal(t, want, got, table)
			}

			// The applier serialized only the tables that have a trigger, and
			// didn't fall back to the serial one.
			reasons := map[any]any{}
			for _, record := range logs.Records(t) {
				if record["msg"] == "Parallel apply: transactions on this table will serialize" {
					reasons[record["table"]] = record["reason"]
				}
			}
			wantReasons := map[any]any{}
			if workers > 1 {
				wantReasons["trigger_parent"] = writesetReasonTriggers + "trigger_parent_ad, trigger_parent_bi"
				wantReasons["trigger_counter"] = writesetReasonTriggers + "trigger_counter_bi"
			}
			assert.Equal(t, wantReasons, reasons)
			globalStats.mu.Lock()
			defer globalStats.mu.Unlock()
			assert.Zero(t, globalStats.controllers[int32(id)].blpStats.ErrorCounts.Counts()["ParallelApplyFallback"])
		})
	}
}

// TestPlayerTargetTriggerAddedOutsideStream checks that the parallel applier
// notices a trigger that is added on the target while the stream runs, and
// then runs the transactions that fire it one at a time, in one session. The
// trigger numbers the rows with a counter in a user variable.
func TestPlayerTargetTriggerAddedOutsideStream(t *testing.T) {
	doNotLogDBQueries = true
	t.Cleanup(func() { doNotLogDBQueries = false })
	defer deleteTablet(addTablet(100))

	config := vttablet.DefaultVReplicationConfig
	savedWorkers, savedInterval := config.ParallelReplicationWorkers, triggerRefreshInterval
	t.Cleanup(func() {
		config.ParallelReplicationWorkers, triggerRefreshInterval = savedWorkers, savedInterval
	})
	config.ParallelReplicationWorkers = 4
	triggerRefreshInterval = 10 * time.Millisecond

	t.Cleanup(func() {
		execStatements(t, []string{
			"drop table if exists trigger_added",
			fmt.Sprintf("drop table if exists %s.trigger_added", vrepldb),
		})
	})
	for _, prefix := range []string{"", vrepldb + "."} {
		execStatements(t, []string{"create table " + prefix + "trigger_added(id int, seq int, primary key(id))"})
	}
	cancel, _ := startVReplication(t, &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: "trigger_added"}}},
	}, "")
	defer cancel()
	execStatements(t, []string{"insert into trigger_added values (0, 0)"})
	expectData(t, "trigger_added", [][]string{{"0", "0"}})

	logs := logtest.Capture(t, slog.LevelInfo)
	execStatements(t, []string{
		fmt.Sprintf("create trigger %s.trigger_added_bi before insert on %s.trigger_added "+
			"for each row set new.seq = (@trigger_added_seq := ifnull(@trigger_added_seq, 0) + 1)", vrepldb, vrepldb),
	})
	record := logs.Wait(t, "Parallel apply: transactions on this table will serialize")
	assert.Equal(t, "trigger_added", record["table"])
	assert.Equal(t, writesetReasonTriggers+"trigger_added_bi", record["reason"])

	const rows = 50
	statements := make([]string, 0, rows)
	want := [][]string{{"0", "0"}}
	for id := 1; id <= rows; id++ {
		statements = append(statements, fmt.Sprintf("insert into trigger_added values (%d, 0)", id))
		want = append(want, []string{strconv.Itoa(id), strconv.Itoa(id)})
	}
	execStatements(t, statements)
	expectData(t, "trigger_added", want)
}

// TestPlayerTargetAutoIncrement checks that the parallel applier inserts the
// rows of a table in the source's order when only the target has the table's
// AUTO_INCREMENT column, as the serial one does. Otherwise a row can get a lower
// number than one that has already committed. The other table's AUTO_INCREMENT
// column comes from the source, so its rows can still be inserted in parallel.
func TestPlayerTargetAutoIncrement(t *testing.T) {
	doNotLogDBQueries = true
	t.Cleanup(func() { doNotLogDBQueries = false })
	defer deleteTablet(addTablet(100))

	config := vttablet.DefaultVReplicationConfig
	savedWorkers := config.ParallelReplicationWorkers
	t.Cleanup(func() { config.ParallelReplicationWorkers = savedWorkers })
	config.ParallelReplicationWorkers = 4

	t.Cleanup(func() {
		execStatements(t, []string{
			"drop table if exists auto_target, auto_source",
			fmt.Sprintf("drop table if exists %s.auto_target, %s.auto_source", vrepldb, vrepldb),
		})
	})
	execStatements(t, []string{
		"create table auto_target(id int, primary key(id))",
		fmt.Sprintf("create table %s.auto_target(id int, seq bigint auto_increment, "+
			"primary key(id), key(seq))", vrepldb),
		"create table auto_source(id int auto_increment, primary key(id))",
		fmt.Sprintf("create table %s.auto_source(id int auto_increment, primary key(id))", vrepldb),
	})
	logs := logtest.Capture(t, slog.LevelInfo)

	// Start the stream behind the source, so that the workers have a backlog.
	const rows = 1500
	statements := make([]string, 0, rows+2)
	statements = append(statements, "insert into auto_source values (1)")
	for id := 1; id <= rows; id++ {
		statements = append(statements, fmt.Sprintf("insert into auto_target values (%d)", id))
	}
	statements = append(statements, "insert into auto_source values (2)")
	startPos := primaryPosition(t)
	execStatements(t, statements)
	cancel, _ := startVReplication(t, &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: "/auto_.*"}}},
	}, startPos)
	defer cancel()

	// The second row of auto_source commits last.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		qr, err := env.Mysqld.FetchSuperQuery(t.Context(),
			fmt.Sprintf("select id from %s.auto_source", vrepldb))
		require.NoError(c, err)
		assert.Len(c, qr.Rows, 2)
	}, 60*time.Second, 20*time.Millisecond)
	qr, err := env.Mysqld.FetchSuperQuery(t.Context(),
		fmt.Sprintf("select seq from %s.auto_target order by id", vrepldb))
	require.NoError(t, err)
	// There can be gaps: MySQL doesn't use the number of a row that was rolled
	// back again.
	numbers := make([]int64, 0, len(qr.Rows))
	for _, row := range qr.Rows {
		number, err := row[0].ToInt64()
		require.NoError(t, err)
		numbers = append(numbers, number)
	}
	assert.Len(t, numbers, rows)
	assert.IsIncreasing(t, numbers)

	reasons := map[any]any{}
	for _, record := range logs.Records(t) {
		if record["msg"] == "Parallel apply: transactions on this table will serialize" {
			reasons[record["table"]] = record["reason"]
		}
	}
	assert.Equal(t, map[any]any{"auto_target": writesetReasonAutoIncrement}, reasons)
}

// TestPlayerParallelApplyAfterColumnDDL checks that the parallel applier compares
// the streamed columns with the target's columns as they are after a DDL. If it
// kept the ones from the start of the stream, it would run the transactions of a
// table alone although both sides have the same column types again, or run them in
// parallel although only the target's collation has changed. If the parser rejects
// the target's new definition, the applier doesn't know the table's keys, so it
// must run the table's transactions alone and not fail.
func TestPlayerParallelApplyAfterColumnDDL(t *testing.T) {
	doNotLogDBQueries = true
	t.Cleanup(func() { doNotLogDBQueries = false })
	defer deleteTablet(addTablet(100))

	config := vttablet.DefaultVReplicationConfig
	savedWorkers := config.ParallelReplicationWorkers
	t.Cleanup(func() { config.ParallelReplicationWorkers = savedWorkers })
	config.ParallelReplicationWorkers = 4

	const createTable = "(id int, email varchar(64) collate utf8mb4_bin, primary key(id), " +
		"unique key uk_email(email)) default charset=utf8mb4 collate="
	changeCollation := "modify email varchar(64) collate utf8mb4_general_ci"
	testCases := []struct {
		name  string
		onDDL binlogdatapb.OnDDLAction
		// targetFirst is an ALTER that something else runs on the target before
		// the source runs alter.
		targetFirst string
		alter       string
		// wantReason matches why the table's transactions must run alone, or is "".
		wantReason string
	}{{
		name:  "key type changed on both sides",
		onDDL: binlogdatapb.OnDDLAction_EXEC,
		alter: "modify id bigint not null",
	}, {
		name:  "unique key collation changed on both sides",
		onDDL: binlogdatapb.OnDDLAction_EXEC_IGNORE,
		alter: changeCollation,
	}, {
		name:        "unique key collation changed on the target first",
		onDDL:       binlogdatapb.OnDDLAction_IGNORE,
		targetFirst: changeCollation,
		alter:       changeCollation,
	}, {
		// The column takes each table's default collation, which is a new one
		// only on the target.
		name:       "unique key collation changed on the target only",
		onDDL:      binlogdatapb.OnDDLAction_EXEC,
		alter:      "modify email varchar(64)",
		wantReason: writesetReasonUniqueKeyCollation,
	}, {
		// MySQL accepts STORAGE DISK for InnoDB tables, but the parser doesn't.
		// The target has the new key already, so the stream's ALTER fails there.
		name:  "target definition can't be parsed",
		onDDL: binlogdatapb.OnDDLAction_EXEC_IGNORE,
		targetFirst: "modify email varchar(64) collate utf8mb4_bin storage disk, " +
			"add unique key uk_email_id(email, id)",
		alter:      "add unique key uk_email_id(email, id)",
		wantReason: writesetReasonUnparsedDefinition + `syntax error at position \d+ near 'STORAGE'`,
	}}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Cleanup(func() {
				execStatements(t, []string{
					"drop table if exists column_ddl",
					fmt.Sprintf("drop table if exists %s.column_ddl", vrepldb),
				})
			})
			execStatements(t, []string{
				"create table column_ddl" + createTable + "utf8mb4_bin",
				fmt.Sprintf("create table %s.column_ddl", vrepldb) + createTable + "utf8mb4_general_ci",
			})
			// The mock doesn't see the DDLs that the stream runs, so let the
			// stream read the real information_schema.
			deleteMockTable(vrepldb, "column_ddl")
			cancel, id := startVReplication(t, &binlogdatapb.BinlogSource{
				Keyspace: env.KeyspaceName,
				Shard:    env.ShardName,
				Filter:   &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: "column_ddl"}}},
				OnDdl:    tc.onDDL,
			}, "")
			defer cancel()
			var want [][]string
			// insertRow waits for the row, so that each one is in its own fetch.
			insertRow := func() {
				id := strconv.Itoa(len(want) + 1)
				execStatements(t, []string{
					fmt.Sprintf("insert into column_ddl values (%s, 'email%s')", id, id),
				})
				want = append(want, []string{id, "email" + id})
				expectData(t, "column_ddl", want)
			}
			insertRow()

			logs := logtest.Capture(t, slog.LevelInfo)
			if tc.targetFirst != "" {
				_, err := env.Mysqld.FetchSuperQuery(t.Context(),
					fmt.Sprintf("alter table %s.column_ddl %s", vrepldb, tc.targetFirst))
				require.NoError(t, err)
			}
			execStatements(t, []string{"alter table column_ddl " + tc.alter})
			// The first row comes with a FIELD event. FLUSH TABLES gives the
			// table a new id without a DDL, so the second one comes with a FIELD
			// event that hasn't changed. The table's plan is logged at the start
			// of the next fetch.
			insertRow()
			insertRow()
			execStatements(t, []string{"flush tables column_ddl"})
			insertRow()
			insertRow()
			// The rows also arrive if the stream fails and then goes on after the DDL.
			globalStats.mu.Lock()
			errorCounts := globalStats.controllers[int32(id)].blpStats.ErrorCounts.Counts()
			globalStats.mu.Unlock()
			assert.Empty(t, errorCounts)

			reasons := []any{}
			for _, record := range logs.Records(t) {
				if record["msg"] == "Parallel apply: transactions on this table will serialize" {
					reasons = append(reasons, record["reason"])
				}
			}
			if tc.wantReason == "" {
				assert.Empty(t, reasons)
				return
			}
			require.Len(t, reasons, 1)
			assert.Regexp(t, "^"+tc.wantReason+"$", reasons[0])
		})
	}
}

// TestPlayerFieldEventWithoutRows checks that the parallel applier doesn't
// replace a table's plan while an earlier transaction still applies rows with
// it. When a source DDL that the target ignores is followed by a transaction
// whose only row for the table is filtered out, vstreamer still sends the
// table's FIELD event, with the new column order. A row lock on the target
// holds the update from before the DDL until it was rolled back for a lock
// wait timeout, which gives another worker a second to apply that FIELD event
// before the update is applied again.
func TestPlayerFieldEventWithoutRows(t *testing.T) {
	doNotLogDBQueries = true
	t.Cleanup(func() { doNotLogDBQueries = false })
	defer deleteTablet(addTablet(100))

	config := vttablet.DefaultVReplicationConfig
	savedWorkers := config.ParallelReplicationWorkers
	t.Cleanup(func() { config.ParallelReplicationWorkers = savedWorkers })
	config.ParallelReplicationWorkers = 4

	t.Cleanup(func() {
		execStatements(t, []string{
			"drop table if exists field_moved, field_other",
			fmt.Sprintf("drop table if exists %s.field_moved, %s.field_other", vrepldb, vrepldb),
		})
	})
	for _, prefix := range []string{"", vrepldb + "."} {
		execStatements(t, []string{
			"create table " + prefix + "field_moved(id int, a int, b int, primary key(id))",
			"create table " + prefix + "field_other(id int, primary key(id))",
			"insert into " + prefix + "field_moved values (1, 1, 2), (2, 1, 2)",
		})
	}
	cancel, id := startVReplication(t, &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter: &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{
			{Match: "field_moved", Filter: "select * from field_moved where id < 1000"},
			{Match: "field_other"},
		}},
		OnDdl: binlogdatapb.OnDDLAction_IGNORE,
	}, "")
	defer cancel()

	// Give each table a plan first, so that the later FIELD event replaces one.
	execStatements(t, []string{
		"insert into field_other values (1)",
		"update field_moved set a = 5 where id = 1",
	})
	expectData(t, "field_moved", [][]string{{"1", "5", "2"}, {"2", "1", "2"}})

	locker, err := env.Mysqld.GetDbaConnection(t.Context())
	require.NoError(t, err)
	// Release the lock before the stream stops, or its stop has to wait.
	defer locker.Close()
	for _, query := range []string{
		"begin",
		fmt.Sprintf("select id from %s.field_moved where id = 2 for update", vrepldb),
	} {
		_, err := locker.ExecuteFetch(query, 1, false)
		require.NoError(t, err)
	}
	execStatements(t, []string{
		"update field_moved set a = 10, b = 20",
		"alter table field_moved modify column b int after id",
		"begin",
		"insert into field_other values (2)",
		"insert into field_moved(id, a, b) values (1000, 1, 2)",
		"commit",
	})
	require.Eventually(t, func() bool {
		globalStats.mu.Lock()
		defer globalStats.mu.Unlock()
		ct := globalStats.controllers[int32(id)]
		return ct != nil && ct.blpStats.ErrorCounts.Counts()["CommitOrderDeadlock"] > 0
	}, 30*time.Second, 10*time.Millisecond, "the update must wait for the lock")
	locker.Close()

	expectData(t, "field_other", [][]string{{"1"}, {"2"}})
	expectData(t, "field_moved", [][]string{{"1", "10", "20"}, {"2", "10", "20"}})
}

// TestPlayerRestartWaitsForInterruptedCommit checks that a restarted stream
// doesn't read its position while a commit of its previous run can still land:
// it would then apply that transaction again, and count its rows twice in an
// aggregation. An open transaction stands in for the commit, as one that waits
// for a semi-sync acknowledgement holds the same locks.
func TestPlayerRestartWaitsForInterruptedCommit(t *testing.T) {
	doNotLogDBQueries = true
	t.Cleanup(func() { doNotLogDBQueries = false })
	defer deleteTablet(addTablet(100))

	config := vttablet.DefaultVReplicationConfig
	savedWorkers := config.ParallelReplicationWorkers
	t.Cleanup(func() { config.ParallelReplicationWorkers = savedWorkers })
	config.ParallelReplicationWorkers = 4
	savedRetryDelay := config.RetryDelay
	t.Cleanup(func() { config.RetryDelay = savedRetryDelay })
	config.RetryDelay = time.Millisecond

	execStatements(t, []string{
		"create table restart_src(id int, k int, v int, primary key(id))",
		fmt.Sprintf("create table %s.restart_sum(k int, v bigint, primary key(k))", vrepldb),
	})
	t.Cleanup(func() {
		execStatements(t, []string{
			"drop table restart_src",
			fmt.Sprintf("drop table %s.restart_sum", vrepldb),
		})
	})
	cancel, id := startVReplication(t, &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter: &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{
			Match:  "restart_sum",
			Filter: "select k, sum(v) as v from restart_src group by k",
		}}},
	}, "")
	defer cancel()
	execStatements(t, []string{"insert into restart_src values (1, 1, 5)"})
	expectData(t, "restart_sum", [][]string{{"1", "5"}})

	playerEngine.Close()
	reopen := sync.OnceFunc(func() { playerEngine.Open(context.WithoutCancel(t.Context())) })
	defer reopen()

	execStatements(t, []string{"insert into restart_src values (2, 1, 10)"})
	interrupted, err := env.Mysqld.GetDbaConnection(t.Context())
	require.NoError(t, err)
	defer interrupted.Close()
	for _, query := range []string{
		"begin",
		fmt.Sprintf("update %s.restart_sum set v = v + 10 where k = 1", vrepldb),
		fmt.Sprintf("update _vt.vreplication set pos = '%s' where id = %d", primaryPosition(t), id),
	} {
		_, err := interrupted.ExecuteFetch(query, 1, false)
		require.NoError(t, err)
	}

	reopen()
	// Keep the commit from landing until a lock wait has timed out and ended a
	// run, and the next run waits for the lock: either before it reads the
	// position or, had it read it without waiting, to set its state.
	require.Eventually(t, func() bool {
		globalStats.mu.Lock()
		defer globalStats.mu.Unlock()
		ct := globalStats.controllers[int32(id)]
		return ct != nil && ct.blpStats.ErrorCounts.Counts()["Stream Error"] > 0
	}, 30*time.Second, 10*time.Millisecond, "the lock wait must time out")
	require.Eventually(t, func() bool {
		qr, err := env.Mysqld.FetchSuperQuery(t.Context(),
			"select count(*) from information_schema.processlist where id != connection_id() and "+
				"(info like 'select pos from%for update' or info like 'update _vt.vreplication set state=%')")
		return assert.NoError(t, err) && qr.Rows[0][0].ToString() == "1"
	}, 30*time.Second, 10*time.Millisecond, "the stream must wait for the interrupted commit")
	_, err = interrupted.ExecuteFetch("commit", 1, false)
	require.NoError(t, err)

	execStatements(t, []string{"insert into restart_src values (3, 1, 100)"})
	expectData(t, "restart_sum", [][]string{{"1", "115"}})
}

// TestPlayerStatementModeWithFilterAndErrorHandling confirms that we get the
// expected error when using a filter with statement mode. It also tests the
// general vplayer applyEvent error and log message handling.
func TestPlayerStatementModeWithFilterAndErrorHandling(t *testing.T) {
	defer deleteTablet(addTablet(100))

	// We want to check for the expected log message.
	logs := logtest.Capture(t, slog.LevelInfo)

	execStatements(t, []string{
		"create table src1(id int, val varbinary(128), primary key(id))",
	})
	defer execStatements(t, []string{
		"drop table src1",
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
	cancel, _ := startVReplication(t, bls, "")
	defer cancel()

	gtid := uniqueTestGTID()
	input := []string{
		"set @@session.binlog_format='STATEMENT'",
		fmt.Sprintf("set @@session.gtid_next='%s'", gtid),
		"insert into src1 values(1, 'aaa')",
		"set @@session.gtid_next='AUTOMATIC'",
		"set @@session.binlog_format='ROW'",
	}

	expectedMsg := fmt.Sprintf("[Ee]rror applying event while processing position .*%s.* filter rules are not supported for SBR.*", gtid)

	// It does not work when filter is enabled
	output := qh.Expect(
		"rollback",
		"/update _vt.vreplication set message='"+expectedMsg,
	)

	execStatements(t, input)
	expectDBClientQueries(t, output)

	record := logs.Wait(t, "Error applying event")
	assert.Equal(t, "ERROR", record["level"])
	assert.NotContains(t, record, "table")
	assert.Contains(t, record["processing_position"], gtid)
	assert.Contains(t, record["error"], "filter rules are not supported for SBR")
}

func TestPlayerStatementMode(t *testing.T) {
	defer deleteTablet(addTablet(100))

	execStatements(t, []string{
		"create table src1(id int, val varbinary(128), primary key(id))",
		fmt.Sprintf("create table %s.src1(id int, val varbinary(128), primary key(id))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table src1",
		fmt.Sprintf("drop table %s.src1", vrepldb),
	})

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
	cancel, _ := startVReplication(t, bls, "")
	defer cancel()

	input := []string{
		"set @@session.binlog_format='STATEMENT'",
		"insert into src1 values(1, 'aaa')",
		"set @@session.binlog_format='ROW'",
	}

	output := qh.Expect(
		"begin",
		"insert into src1 values(1, 'aaa')",
		"/update _vt.vreplication set pos=",
		"commit",
	)

	execStatements(t, input)
	expectDBClientQueries(t, output)
}

func TestPlayerFilters(t *testing.T) {
	defer deleteTablet(addTablet(100))

	execStatements(t, []string{
		"create table src1(id int, val varbinary(128), primary key(id))",
		fmt.Sprintf("create table %s.dst1(id int, val varbinary(128), primary key(id))", vrepldb),
		"create table src2(id int, val1 int, val2 int, primary key(id))",
		fmt.Sprintf("create table %s.dst2(id int, val1 int, sval2 int, rcount int, primary key(id))", vrepldb),
		"create table src3(id int, val varbinary(128), primary key(id))",
		fmt.Sprintf("create table %s.dst3(id int, val varbinary(128), primary key(id))", vrepldb),
		"create table yes(id int, val varbinary(128), primary key(id))",
		fmt.Sprintf("create table %s.yes(id int, val varbinary(128), primary key(id))", vrepldb),
		"create table no(id int, val varbinary(128), primary key(id))",
		"create table nopk(id int, val varbinary(128))",
		fmt.Sprintf("create table %s.nopk(id int, val varbinary(128))", vrepldb),
		"create table src4(id1 int, id2 int, val varbinary(128), primary key(id1))",
		fmt.Sprintf("create table %s.dst4(id1 int, val varbinary(128), primary key(id1))", vrepldb),
		"create table src5(id1 int, id2 int, val varbinary(128), primary key(id1))",
		fmt.Sprintf("create table %s.dst5(id1 int, val varbinary(128), primary key(id1))", vrepldb),
		"create table src_charset(id1 int, val varchar(128) character set utf8mb4 collate utf8mb4_bin, primary key(id1))",
		fmt.Sprintf("create table %s.dst_charset(id1 int, val varchar(128) character set utf8mb4 collate utf8mb4_bin, val2 varchar(128) character set utf8mb4 collate utf8mb4_bin, primary key(id1))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table src1",
		fmt.Sprintf("drop table %s.dst1", vrepldb),
		"drop table src2",
		fmt.Sprintf("drop table %s.dst2", vrepldb),
		"drop table src3",
		fmt.Sprintf("drop table %s.dst3", vrepldb),
		"drop table yes",
		fmt.Sprintf("drop table %s.yes", vrepldb),
		"drop table no",
		"drop table nopk",
		fmt.Sprintf("drop table %s.nopk", vrepldb),
		"drop table src4",
		fmt.Sprintf("drop table %s.dst4", vrepldb),
		"drop table src5",
		fmt.Sprintf("drop table %s.dst5", vrepldb),
		"drop table src_charset",
		fmt.Sprintf("drop table %s.dst_charset", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "dst1",
			Filter: "select * from src1",
		}, {
			Match:  "dst2",
			Filter: "select id, val1, sum(val2) as sval2, count(*) as rcount from src2 group by id",
		}, {
			Match:  "dst3",
			Filter: "select id, val from src3 group by id, val",
		}, {
			Match: "/yes",
		}, {
			Match: "/nopk",
		}, {
			Match:  "dst4",
			Filter: "select id1, val from src4 where id2 = 100",
		}, {
			Match:  "dst5",
			Filter: "select id1, val from src5 where val = 'abc'",
		}, {
			Match:  "dst_charset",
			Filter: "select id1, concat(substr(CONVERT(val USING utf8mb4) COLLATE utf8mb4_bin,1,1),'abcxyz') val, concat(substr(CONVERT(val USING utf8mb4) COLLATE utf8mb4_bin,1,1),'abcxyz') val2 from src_charset",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}

	cancel, _ := startVReplication(t, bls, "")
	defer cancel()

	testcases := []struct {
		input  string
		output qh.ExpectationSequence
		table  string
		data   [][]string
	}{{
		// insert with insertNormal
		input: "insert into src1 values(1, 'aaa')",
		output: qh.Expect(
			"begin",
			"insert into dst1(id,val) values (1,_binary'aaa')",
			"/update _vt.vreplication set pos=",
			"commit",
		),
		table: "dst1",
		data: [][]string{
			{"1", "aaa"},
		},
	}, {
		// update with insertNormal
		input: "update src1 set val='bbb'",
		output: qh.Expect(
			"begin",
			"update dst1 set val=_binary'bbb' where id=1",
			"/update _vt.vreplication set pos=",
			"commit",
		),
		table: "dst1",
		data: [][]string{
			{"1", "bbb"},
		},
	}, {
		// delete with insertNormal
		input: "delete from src1 where id=1",
		output: qh.Expect(
			"begin",
			"delete from dst1 where id=1",
			"/update _vt.vreplication set pos=",
			"commit",
		),
		table: "dst1",
		data:  [][]string{},
	}, {
		// insert with insertOnDup
		input: "insert into src2 values(1, 2, 3)",
		output: qh.Expect(
			"begin",
			"insert into dst2(id,val1,sval2,rcount) values (1,2,ifnull(3, 0),1) on duplicate key update val1=values(val1), sval2=sval2+ifnull(values(sval2), 0), rcount=rcount+1",
			"/update _vt.vreplication set pos=",
			"commit",
		),
		table: "dst2",
		data: [][]string{
			{"1", "2", "3", "1"},
		},
	}, {
		// update with insertOnDup
		input: "update src2 set val1=5, val2=1 where id=1",
		output: qh.Expect(
			"begin",
			"update dst2 set val1=5, sval2=sval2-ifnull(3, 0)+ifnull(1, 0), rcount=rcount where id=1",
			"/update _vt.vreplication set pos=",
			"commit",
		),
		table: "dst2",
		data: [][]string{
			{"1", "5", "1", "1"},
		},
	}, {
		// delete with insertOnDup
		input: "delete from src2 where id=1",
		output: qh.Expect(
			"begin",
			"update dst2 set val1=null, sval2=sval2-ifnull(1, 0), rcount=rcount-1 where id=1",
			"/update _vt.vreplication set pos=",
			"commit",
		),
		table: "dst2",
		data: [][]string{
			{"1", "", "0", "0"},
		},
	}, {
		// insert with insertIgnore
		input: "insert into src3 values(1, 'aaa')",
		output: qh.Expect(
			"begin",
			"insert ignore into dst3(id,val) values (1,_binary'aaa')",
			"/update _vt.vreplication set pos=",
			"commit",
		),
		table: "dst3",
		data: [][]string{
			{"1", "aaa"},
		},
	}, {
		// update with insertIgnore
		input: "update src3 set val='bbb'",
		output: qh.Expect(
			"begin",
			"insert ignore into dst3(id,val) values (1,_binary'bbb')",
			"/update _vt.vreplication set pos=",
			"commit",
		),
		table: "dst3",
		data: [][]string{
			{"1", "aaa"},
		},
	}, {
		// delete with insertIgnore
		input: "delete from src3 where id=1",
		output: qh.Expect(
			"begin",
			"/update _vt.vreplication set pos=",
			"commit",
		),
		table: "dst3",
		data: [][]string{
			{"1", "aaa"},
		},
	}, {
		// insert: regular expression filter
		input: "insert into yes values(1, 'aaa')",
		output: qh.Expect(
			"begin",
			"insert into yes(id,val) values (1,_binary'aaa')",
			"/update _vt.vreplication set pos=",
			"commit",
		),
		table: "yes",
		data: [][]string{
			{"1", "aaa"},
		},
	}, {
		// update: regular expression filter
		input: "update yes set val='bbb'",
		output: qh.Expect(
			"begin",
			"update yes set val=_binary'bbb' where id=1",
			"/update _vt.vreplication set pos=",
			"commit",
		),
		table: "yes",
		data: [][]string{
			{"1", "bbb"},
		},
	}, {
		// table should not match a rule
		input:  "insert into no values(1, 'aaa')",
		output: qh.ExpectNone(),
	}, {
		// nopk: insert
		input: "insert into nopk values(1, 'aaa')",
		output: qh.Expect(
			"begin",
			"insert into nopk(id,val) values (1,_binary'aaa')",
			"/update _vt.vreplication set pos=",
			"commit",
		),
		table: "nopk",
		data: [][]string{
			{"1", "aaa"},
		},
	}, {
		// nopk: update
		input: "update nopk set val='bbb' where id=1",
		output: qh.Expect(
			"begin",
			"delete from nopk where id=1 and val=_binary'aaa'",
			"insert into nopk(id,val) values (1,_binary'bbb')",
			"/update _vt.vreplication set pos=",
			"commit",
		),
		table: "nopk",
		data: [][]string{
			{"1", "bbb"},
		},
	}, {
		// nopk: delete
		input: "delete from nopk where id=1",
		output: qh.Expect(
			"begin",
			"delete from nopk where id=1 and val=_binary'bbb'",
			"/update _vt.vreplication set pos=",
			"commit",
		),
		table: "nopk",
		data:  [][]string{},
	}, {
		// filter by int
		input: "insert into src4 values (1,100,'aaa'),(2,200,'bbb'),(3,100,'ccc')",
		output: qh.Expect(
			"begin",
			"insert into dst4(id1,val) values (1,_binary'aaa'), (3,_binary'ccc')",
			"/update _vt.vreplication set pos=",
			"commit",
		),
		table: "dst4",
		data:  [][]string{{"1", "aaa"}, {"3", "ccc"}},
	}, {
		// filter by int
		input: "insert into src5 values (1,100,'abc'),(2,200,'xyz'),(3,100,'xyz'),(4,300,'abc'),(5,200,'xyz')",
		output: qh.Expect(
			"begin",
			"insert into dst5(id1,val) values (1,_binary'abc'), (4,_binary'abc')",
			"/update _vt.vreplication set pos=",
			"commit",
		),
		table: "dst5",
		data:  [][]string{{"1", "abc"}, {"4", "abc"}},
	}, {
		// test collation + filter
		input: "insert into src_charset values (1,'木元')",
		output: qh.Expect(
			"begin",
			"insert into dst_charset(id1,val,val2) values (1,concat(substr(convert(_binary'木元' using utf8mb4) collate utf8mb4_bin, 1, 1), 'abcxyz'),concat(substr(convert(_binary'木元' using utf8mb4) collate utf8mb4_bin, 1, 1), 'abcxyz'))",
			"/update _vt.vreplication set pos=",
			"commit",
		),
		table: "dst_charset",
		data:  [][]string{{"1", "木abcxyz", "木abcxyz"}},
	}}

	for _, tcase := range testcases {
		t.Run(tcase.input, func(t *testing.T) {
			execStatements(t, []string{tcase.input})
			expectDBClientQueries(t, tcase.output)
			if tcase.table != "" {
				expectData(t, tcase.table, tcase.data)
			}
		})
	}
}

func TestPlayerKeywordNames(t *testing.T) {
	defer deleteTablet(addTablet(100))

	execStatements(t, []string{
		"create table `begin`(`primary` int, `column` varchar(128), primary key(`primary`))",
		fmt.Sprintf("create table %s.`begin`(`primary` int, `column` varchar(128), primary key(`primary`))", vrepldb),
		"create table `rollback`(`primary` int, `column` varchar(128), primary key(`primary`))",
		fmt.Sprintf("create table %s.`rollback`(`primary` int, `column` varchar(128), primary key(`primary`))", vrepldb),
		"create table `commit`(`primary` int, `column` varchar(128), primary key(`primary`))",
		fmt.Sprintf("create table %s.`commit`(`primary` int, `column` varchar(128), primary key(`primary`))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table `begin`",
		fmt.Sprintf("drop table %s.`begin`", vrepldb),
		"drop table `rollback`",
		fmt.Sprintf("drop table %s.`rollback`", vrepldb),
		"drop table `commit`",
		fmt.Sprintf("drop table %s.`commit`", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "begin",
			Filter: "select * from `begin`",
		}, {
			Match:  "rollback",
			Filter: "select `primary`, `column` from `rollback`",
		}, {
			Match:  "commit",
			Filter: "select `primary`+1 as `primary`, concat(`column`, 'a') as `column` from `commit`",
		}},
	}

	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}

	cancel, _ := startVReplication(t, bls, "")
	defer cancel()

	testcases := []struct {
		input  string
		output qh.ExpectationSequence
		table  string
		data   [][]string
	}{{
		input: "insert into `begin` values(1, 'aaa')",
		output: qh.Expect(
			"begin",
			"insert into `begin`(`primary`,`column`) values (1,'aaa')",
			"/update _vt.vreplication set pos=",
			"commit",
		),
		table: "begin",
		data: [][]string{
			{"1", "aaa"},
		},
	}, {
		input: "update `begin` set `column`='bbb'",
		output: qh.Expect(
			"begin",
			"update `begin` set `column`='bbb' where `primary`=1",
			"/update _vt.vreplication set pos=",
			"commit",
		),
		table: "begin",
		data: [][]string{
			{"1", "bbb"},
		},
	}, {
		input: "delete from `begin` where `primary`=1",
		output: qh.Expect(
			"begin",
			"delete from `begin` where `primary`=1",
			"/update _vt.vreplication set pos=",
			"commit",
		),
		table: "begin",
		data:  [][]string{},
	}, {
		input: "insert into `rollback` values(1, 'aaa')",
		output: qh.Expect(
			"begin",
			"insert into `rollback`(`primary`,`column`) values (1,'aaa')",
			"/update _vt.vreplication set pos=",
			"commit",
		),
		table: "rollback",
		data: [][]string{
			{"1", "aaa"},
		},
	}, {
		input: "update `rollback` set `column`='bbb'",
		output: qh.Expect(
			"begin",
			"update `rollback` set `column`='bbb' where `primary`=1",
			"/update _vt.vreplication set pos=",
			"commit",
		),
		table: "rollback",
		data: [][]string{
			{"1", "bbb"},
		},
	}, {
		input: "delete from `rollback` where `primary`=1",
		output: qh.Expect(
			"begin",
			"delete from `rollback` where `primary`=1",
			"/update _vt.vreplication set pos=",
			"commit",
		),
		table: "rollback",
		data:  [][]string{},
	}, {
		input: "insert into `commit` values(1, 'aaa')",
		output: qh.Expect(
			"begin",
			"insert into `commit`(`primary`,`column`) values (1 + 1,concat('aaa', 'a'))",
			"/update _vt.vreplication set pos=",
			"commit",
		),
		table: "commit",
		data: [][]string{
			{"2", "aaaa"},
		},
	}, {
		input: "update `commit` set `column`='bbb' where `primary`=1",
		output: qh.Expect(
			"begin",
			"update `commit` set `column`=concat('bbb', 'a') where `primary`=(1 + 1)",
			"/update _vt.vreplication set pos=",
			"commit",
		),
		table: "commit",
		data: [][]string{
			{"2", "bbba"},
		},
	}, {
		input: "update `commit` set `primary`=2 where `primary`=1",
		output: qh.Expect(
			"begin",
			"delete from `commit` where `primary`=(1 + 1)",
			"insert into `commit`(`primary`,`column`) values (2 + 1,concat('bbb', 'a'))",
			"/update _vt.vreplication set pos=",
			"commit",
		),
		table: "commit",
		data: [][]string{
			{"3", "bbba"},
		},
	}, {
		input: "delete from `commit` where `primary`=2",
		output: qh.Expect(
			"begin",
			"delete from `commit` where `primary`=(2 + 1)",
			"/update _vt.vreplication set pos=",
			"commit",
		),
		table: "commit",
		data:  [][]string{},
	}}

	for _, tcases := range testcases {
		execStatements(t, []string{tcases.input})
		expectDBClientQueries(t, tcases.output)
		if tcases.table != "" {
			expectData(t, tcases.table, tcases.data)
		}
	}
}

var shardedVSchema = `{
  "sharded": true,
  "vindexes": {
    "hash": {
      "type": "hash"
    }
  },
  "tables": {
    "src1": {
      "column_vindexes": [
        {
          "column": "id",
          "name": "hash"
        }
      ]
    }
  }
}`

func TestPlayerKeyspaceID(t *testing.T) {
	defer deleteTablet(addTablet(100))

	execStatements(t, []string{
		"create table src1(id int, val varbinary(128), primary key(id))",
		fmt.Sprintf("create table %s.dst1(id int, val varbinary(128), primary key(id))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table src1",
		fmt.Sprintf("drop table %s.dst1", vrepldb),
	})

	err := env.SetVSchema(shardedVSchema)
	require.NoError(t, err)
	defer env.SetVSchema("{}")

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "dst1",
			Filter: "select id, keyspace_id() as val from src1",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	cancel, _ := startVReplication(t, bls, "")
	defer cancel()

	testcases := []struct {
		input  string
		output qh.ExpectationSequence
		table  string
		data   [][]string
	}{{
		// insert with insertNormal
		input: "insert into src1 values(1, 'aaa')",
		output: qh.Expect(
			"begin",
			"insert into dst1(id,val) values (1,_binary'\x16k@\xb4J\xbaK\xd6')",
			"/update _vt.vreplication set pos=",
			"commit",
		),
		table: "dst1",
		data: [][]string{
			{"1", "\x16k@\xb4J\xbaK\xd6"},
		},
	}}

	for _, tcases := range testcases {
		execStatements(t, []string{tcases.input})
		expectDBClientQueries(t, tcases.output)
		if tcases.table != "" {
			expectData(t, tcases.table, tcases.data)
		}
	}
}

func TestUnicode(t *testing.T) {
	defer deleteTablet(addTablet(100))

	execStatements(t, []string{
		"create table src1(id int, val varchar(128) COLLATE utf8_unicode_ci, primary key(id))",
		fmt.Sprintf("create table %s.dst1(id int, val varchar(128) COLLATE utf8_unicode_ci, primary key(id)) DEFAULT CHARSET=utf8 COLLATE=utf8_unicode_ci", vrepldb),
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
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	cancel, _ := startVReplication(t, bls, "")
	defer cancel()

	testcases := []struct {
		input  string
		output qh.ExpectationSequence
		table  string
		data   [][]string
	}{{
		// insert with insertNormal
		input: "insert into src1 values(1, '👍')",
		output: qh.Expect(
			"begin",
			// We should expect the "Mojibaked" version.
			"insert into dst1(id,val) values (1,'ðŸ‘\u008d')",
			"/update _vt.vreplication set pos=",
			"commit",
		),
		table: "dst1",
		data: [][]string{
			{"1", "👍"},
		},
	}}

	// We need a latin1 connection.
	conn, err := env.Mysqld.GetDbaConnection(t.Context())
	require.NoError(t, err)
	defer conn.Close()

	_, err = conn.ExecuteFetch("set names latin1", 10000, false)
	require.NoError(t, err)

	for _, tcases := range testcases {
		_, err := conn.ExecuteFetch(tcases.input, 10000, false)
		require.NoError(t, err)
		expectDBClientQueries(t, tcases.output)
		if tcases.table != "" {
			customExpectData(t, tcases.table, tcases.data, func(ctx context.Context, query string) (*sqltypes.Result, error) {
				return conn.ExecuteFetch(query, 10000, true)
			})
		}
	}
}

func TestPlayerUpdates(t *testing.T) {
	defer deleteTablet(addTablet(100))

	execStatements(t, []string{
		"create table t1(id int, grouped int, ungrouped int, summed int, primary key(id))",
		fmt.Sprintf("create table %s.t1(id int, grouped int, ungrouped int, summed int, rcount int, primary key(id))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table t1",
		fmt.Sprintf("drop table %s.t1", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "t1",
			Filter: "select id, grouped, ungrouped, sum(summed) as summed, count(*) as rcount from t1 group by id, grouped",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	cancel, _ := startVReplication(t, bls, "")
	defer cancel()

	testcases := []struct {
		input  string
		output string
		table  string
		data   [][]string
	}{{
		// Start with all nulls
		input:  "insert into t1 values(1, null, null, null)",
		output: "insert into t1(id,grouped,ungrouped,summed,rcount) values (1,null,null,ifnull(null, 0),1) on duplicate key update ungrouped=values(ungrouped), summed=summed+ifnull(values(summed), 0), rcount=rcount+1",
		table:  "t1",
		data: [][]string{
			{"1", "", "", "0", "1"},
		},
	}, {
		// null to null values
		input:  "update t1 set grouped=1 where id=1",
		output: "update t1 set ungrouped=null, summed=summed-ifnull(null, 0)+ifnull(null, 0), rcount=rcount where id=1",
		table:  "t1",
		data: [][]string{
			{"1", "", "", "0", "1"},
		},
	}, {
		// null to non-null values
		input:  "update t1 set ungrouped=1, summed=1 where id=1",
		output: "update t1 set ungrouped=1, summed=summed-ifnull(null, 0)+ifnull(1, 0), rcount=rcount where id=1",
		table:  "t1",
		data: [][]string{
			{"1", "", "1", "1", "1"},
		},
	}, {
		// non-null to non-null values
		input:  "update t1 set ungrouped=2, summed=2 where id=1",
		output: "update t1 set ungrouped=2, summed=summed-ifnull(1, 0)+ifnull(2, 0), rcount=rcount where id=1",
		table:  "t1",
		data: [][]string{
			{"1", "", "2", "2", "1"},
		},
	}, {
		// non-null to null values
		input:  "update t1 set ungrouped=null, summed=null where id=1",
		output: "update t1 set ungrouped=null, summed=summed-ifnull(2, 0)+ifnull(null, 0), rcount=rcount where id=1",
		table:  "t1",
		data: [][]string{
			{"1", "", "", "0", "1"},
		},
	}, {
		// insert non-null values
		input:  "insert into t1 values(2, 2, 3, 4)",
		output: "insert into t1(id,grouped,ungrouped,summed,rcount) values (2,2,3,ifnull(4, 0),1) on duplicate key update ungrouped=values(ungrouped), summed=summed+ifnull(values(summed), 0), rcount=rcount+1",
		table:  "t1",
		data: [][]string{
			{"1", "", "", "0", "1"},
			{"2", "2", "3", "4", "1"},
		},
	}, {
		// delete non-null values
		input:  "delete from t1 where id=2",
		output: "update t1 set ungrouped=null, summed=summed-ifnull(4, 0), rcount=rcount-1 where id=2",
		table:  "t1",
		data: [][]string{
			{"1", "", "", "0", "1"},
			{"2", "2", "", "0", "0"},
		},
	}}

	for _, tcases := range testcases {
		execStatements(t, []string{tcases.input})
		output := qh.Expect(
			"begin",
			tcases.output,
			"/update _vt.vreplication set pos=",
			"commit",
		)
		if tcases.output == "" {
			output = qh.Expect(
				"begin",
				"/update _vt.vreplication set pos=",
				"commit",
			)
		}
		expectDBClientQueries(t, output)
		if tcases.table != "" {
			expectData(t, tcases.table, tcases.data)
		}
	}
	validateQueryCountStat(t, "replicate", 7)
}

func TestPlayerRowMove(t *testing.T) {
	defer deleteTablet(addTablet(100))

	execStatements(t, []string{
		"create table src(id int, val1 int, val2 int, primary key(id))",
		fmt.Sprintf("create table %s.dst(val1 int, sval2 int, rcount int, primary key(val1))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table src",
		fmt.Sprintf("drop table %s.dst", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "dst",
			Filter: "select val1, sum(val2) as sval2, count(*) as rcount from src group by val1",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	cancel, _ := startVReplication(t, bls, "")
	defer cancel()

	execStatements(t, []string{
		"insert into src values(1, 1, 1), (2, 2, 2), (3, 2, 3)",
	})
	expectDBClientQueries(t, qh.Expect(
		"begin",
		"insert into dst(val1,sval2,rcount) values (1,ifnull(1, 0),1), (2,ifnull(2, 0),1), (2,ifnull(3, 0),1) on duplicate key update sval2=sval2+ifnull(values(sval2), 0), rcount=rcount+1",
		"/update _vt.vreplication set pos=",
		"commit",
	))
	expectData(t, "dst", [][]string{
		{"1", "1", "1"},
		{"2", "5", "2"},
	})
	validateQueryCountStat(t, "replicate", 1)

	execStatements(t, []string{
		"update src set val1=1, val2=4 where id=3",
	})
	expectDBClientQueries(t, qh.Expect(
		"begin",
		"update dst set sval2=sval2-ifnull(3, 0), rcount=rcount-1 where val1=2",
		"insert into dst(val1,sval2,rcount) values (1,ifnull(4, 0),1) on duplicate key update sval2=sval2+ifnull(values(sval2), 0), rcount=rcount+1",
		"/update _vt.vreplication set pos=",
		"commit",
	))
	expectData(t, "dst", [][]string{
		{"1", "5", "2"},
		{"2", "2", "1"},
	})
	validateQueryCountStat(t, "replicate", 3)
}

// TestPlayerPartialImages tests the behavior of the vplayer when modifying
// a table with BLOB and JSON columns, including when modifying the Primary
// Key for a row, when we have partial binlog images, meaning that
// binlog-row-image=NOBLOB and/or binlog-row-value-options=PARTIAL_JSON.
func TestPlayerPartialImages(t *testing.T) {
	if !runPartialJSONTest {
		t.Skip("Skipping test as binlog_row_value_options=PARTIAL_JSON is not enabled")
	}

	defer deleteTablet(addTablet(100))
	execStatements(t, []string{
		"create table src (id int, jd json, bd blob, primary key(id))",
		fmt.Sprintf("create table %s.dst (id int, jd json, bd blob, primary key(id))", vrepldb),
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
	cancel, _ := startVReplication(t, bls, "")
	defer cancel()

	type testCase struct {
		input  string
		output []string
		data   [][]string
		error  string
	}

	var testCases []testCase

	if vttablet.DefaultVReplicationConfig.ExperimentalFlags&vttablet.VReplicationExperimentalFlagVPlayerBatching == 0 {
		testCases = append(testCases, testCase{
			input: "insert into src (id, jd, bd) values (1,'{\"key1\": \"val1\"}','blob data'), (2,'{\"key2\": \"val2\"}','blob data2'), (3,'{\"key3\": \"val3\"}','blob data3')",
			output: []string{
				"insert into dst(id,jd,bd) values (1,JSON_OBJECT(_utf8mb4'key1', _utf8mb4'val1'),_binary'blob data')",
				"insert into dst(id,jd,bd) values (2,JSON_OBJECT(_utf8mb4'key2', _utf8mb4'val2'),_binary'blob data2')",
				"insert into dst(id,jd,bd) values (3,JSON_OBJECT(_utf8mb4'key3', _utf8mb4'val3'),_binary'blob data3')",
			},
			data: [][]string{
				{"1", "{\"key1\": \"val1\"}", "blob data"},
				{"2", "{\"key2\": \"val2\"}", "blob data2"},
				{"3", "{\"key3\": \"val3\"}", "blob data3"},
			},
		})
	} else {
		testCases = append(testCases, testCase{
			input: "insert into src (id, jd, bd) values (1,'{\"key1\": \"val1\"}','blob data'), (2,'{\"key2\": \"val2\"}','blob data2'), (3,'{\"key3\": \"val3\"}','blob data3')",
			output: []string{
				"insert into dst(id,jd,bd) values (1,JSON_OBJECT(_utf8mb4'key1', _utf8mb4'val1'),_binary'blob data'), (2,JSON_OBJECT(_utf8mb4'key2', _utf8mb4'val2'),_binary'blob data2'), (3,JSON_OBJECT(_utf8mb4'key3', _utf8mb4'val3'),_binary'blob data3')",
			},
			data: [][]string{
				{"1", "{\"key1\": \"val1\"}", "blob data"},
				{"2", "{\"key2\": \"val2\"}", "blob data2"},
				{"3", "{\"key3\": \"val3\"}", "blob data3"},
			},
		})
	}
	if runNoBlobTest {
		testCases = append(testCases, testCase{
			input: `update src set jd=JSON_SET(jd, '$.color', 'red') where id = 1`,
			output: []string{
				"update dst set jd=JSON_INSERT(`jd`, _utf8mb4'$.color', CAST(JSON_QUOTE(_utf8mb4'red') as JSON)) where id=1",
			},
			data: [][]string{
				{"1", "{\"key1\": \"val1\", \"color\": \"red\"}", "blob data"},
				{"2", "{\"key2\": \"val2\"}", "blob data2"},
				{"3", "{\"key3\": \"val3\"}", "blob data3"},
			},
		})
	} else {
		testCases = append(testCases, testCase{
			input: `update src set jd=JSON_SET(jd, '$.color', 'red') where id = 1`,
			output: []string{
				"update dst set jd=JSON_INSERT(`jd`, _utf8mb4'$.color', CAST(JSON_QUOTE(_utf8mb4'red') as JSON)), bd=_binary'blob data' where id=1",
			},
			data: [][]string{
				{"1", "{\"key1\": \"val1\", \"color\": \"red\"}", "blob data"},
				{"2", "{\"key2\": \"val2\"}", "blob data2"},
				{"3", "{\"key3\": \"val3\"}", "blob data3"},
			},
		})
	}
	testCases = append(testCases, []testCase{
		{
			input: `update src set bd = 'new blob data' where id = 2`,
			output: []string{
				"update dst set bd=_binary'new blob data' where id=2",
			},
			data: [][]string{
				{"1", "{\"key1\": \"val1\", \"color\": \"red\"}", "blob data"},
				{"2", "{\"key2\": \"val2\"}", "new blob data"},
				{"3", "{\"key3\": \"val3\"}", "blob data3"},
			},
		},
		{
			input: `update src set id = id+10, bd = 'newest blob data' where id = 2`,
			output: []string{
				"delete from dst where id=2",
				"insert into dst(id,jd,bd) values (12,JSON_OBJECT(_utf8mb4'key2', _utf8mb4'val2'),_binary'newest blob data')",
			},
			data: [][]string{
				{"1", "{\"key1\": \"val1\", \"color\": \"red\"}", "blob data"},
				{"3", "{\"key3\": \"val3\"}", "blob data3"},
				{"12", "{\"key2\": \"val2\"}", "newest blob data"},
			},
		},
	}...)
	if runNoBlobTest {
		testCases = append(testCases, []testCase{
			{
				input: `update src set jd=JSON_SET(jd, '$.years', 5) where id = 1`,
				output: []string{
					"update dst set jd=JSON_INSERT(`jd`, _utf8mb4'$.years', CAST(5 as JSON)) where id=1",
				},
				data: [][]string{
					{"1", "{\"key1\": \"val1\", \"color\": \"red\", \"years\": 5}", "blob data"},
					{"3", "{\"key3\": \"val3\"}", "blob data3"},
					{"12", "{\"key2\": \"val2\"}", "newest blob data"},
				},
			},
			{
				input: `update src set jd=JSON_SET(jd, '$.hobbies', JSON_ARRAY('skiing', 'video games', 'hiking')) where id = 1`,
				output: []string{
					"update dst set jd=JSON_INSERT(`jd`, _utf8mb4'$.hobbies', JSON_ARRAY(_utf8mb4'skiing', _utf8mb4'video games', _utf8mb4'hiking')) where id=1",
				},
				data: [][]string{
					{"1", "{\"key1\": \"val1\", \"color\": \"red\", \"years\": 5, \"hobbies\": [\"skiing\", \"video games\", \"hiking\"]}", "blob data"},
					{"3", "{\"key3\": \"val3\"}", "blob data3"},
					{"12", "{\"key2\": \"val2\"}", "newest blob data"},
				},
			},
			{
				input: `update src set jd=JSON_SET(jd, '$.misc', '{"address":"1012 S Park", "town":"Hastings", "state":"MI"}') where id = 12`,
				output: []string{
					"update dst set jd=JSON_INSERT(`jd`, _utf8mb4'$.misc', CAST(JSON_QUOTE(_utf8mb4'{\"address\":\"1012 S Park\", \"town\":\"Hastings\", \"state\":\"MI\"}') as JSON)) where id=12",
				},
				data: [][]string{
					{"1", "{\"key1\": \"val1\", \"color\": \"red\", \"years\": 5, \"hobbies\": [\"skiing\", \"video games\", \"hiking\"]}", "blob data"},
					{"3", "{\"key3\": \"val3\"}", "blob data3"},
					{"12", "{\"key2\": \"val2\", \"misc\": \"{\\\"address\\\":\\\"1012 S Park\\\", \\\"town\\\":\\\"Hastings\\\", \\\"state\\\":\\\"MI\\\"}\"}", "newest blob data"},
				},
			},
			{
				input: `update src set jd=JSON_SET(jd, '$.current', true) where id = 12`,
				output: []string{
					"update dst set jd=JSON_INSERT(`jd`, _utf8mb4'$.current', CAST(_utf8mb4'true' as JSON)) where id=12",
				},
				data: [][]string{
					{"1", "{\"key1\": \"val1\", \"color\": \"red\", \"years\": 5, \"hobbies\": [\"skiing\", \"video games\", \"hiking\"]}", "blob data"},
					{"3", "{\"key3\": \"val3\"}", "blob data3"},
					{"12", "{\"key2\": \"val2\", \"misc\": \"{\\\"address\\\":\\\"1012 S Park\\\", \\\"town\\\":\\\"Hastings\\\", \\\"state\\\":\\\"MI\\\"}\", \"current\": true}", "newest blob data"},
				},
			},
			{
				input: `update src set jd=JSON_SET(jd, '$.idontknow', null, '$.idontknoweither', 'null') where id = 3`,
				output: []string{
					"update dst set jd=JSON_INSERT(JSON_INSERT(`jd`, _utf8mb4'$.idontknow', CAST(_utf8mb4'null' as JSON)), _utf8mb4'$.idontknoweither', CAST(JSON_QUOTE(_utf8mb4'null') as JSON)) where id=3",
				},
				data: [][]string{
					{"1", "{\"key1\": \"val1\", \"color\": \"red\", \"years\": 5, \"hobbies\": [\"skiing\", \"video games\", \"hiking\"]}", "blob data"},
					{"3", "{\"key3\": \"val3\", \"idontknow\": null, \"idontknoweither\": \"null\"}", "blob data3"},
					{"12", "{\"key2\": \"val2\", \"misc\": \"{\\\"address\\\":\\\"1012 S Park\\\", \\\"town\\\":\\\"Hastings\\\", \\\"state\\\":\\\"MI\\\"}\", \"current\": true}", "newest blob data"},
				},
			},
			{
				input: `update src set id = id+10 where id = 3`,
				error: "binary log event missing a needed value for dst.bd due to not using binlog-row-image=FULL",
			},
		}...)
	} else {
		testCases = append(testCases, []testCase{
			{
				input: `update src set jd=JSON_SET(jd, '$.years', 5) where id = 1`,
				output: []string{
					"update dst set jd=JSON_INSERT(`jd`, _utf8mb4'$.years', CAST(5 as JSON)), bd=_binary'blob data' where id=1",
				},
				data: [][]string{
					{"1", "{\"key1\": \"val1\", \"color\": \"red\", \"years\": 5}", "blob data"},
					{"3", "{\"key3\": \"val3\"}", "blob data3"},
					{"12", "{\"key2\": \"val2\"}", "newest blob data"},
				},
			},
			{
				input: `update src set jd=JSON_SET(jd, '$.hobbies', JSON_ARRAY('skiing', 'video games', 'hiking')) where id = 1`,
				output: []string{
					"update dst set jd=JSON_INSERT(`jd`, _utf8mb4'$.hobbies', JSON_ARRAY(_utf8mb4'skiing', _utf8mb4'video games', _utf8mb4'hiking')), bd=_binary'blob data' where id=1",
				},
				data: [][]string{
					{"1", "{\"key1\": \"val1\", \"color\": \"red\", \"years\": 5, \"hobbies\": [\"skiing\", \"video games\", \"hiking\"]}", "blob data"},
					{"3", "{\"key3\": \"val3\"}", "blob data3"},
					{"12", "{\"key2\": \"val2\"}", "newest blob data"},
				},
			},
			{
				input: `update src set jd=JSON_SET(jd, '$.misc', '{"address":"1012 S Park", "town":"Hastings", "state":"MI"}') where id = 12`,
				output: []string{
					"update dst set jd=JSON_INSERT(`jd`, _utf8mb4'$.misc', CAST(JSON_QUOTE(_utf8mb4'{\"address\":\"1012 S Park\", \"town\":\"Hastings\", \"state\":\"MI\"}') as JSON)), bd=_binary'newest blob data' where id=12",
				},
				data: [][]string{
					{"1", "{\"key1\": \"val1\", \"color\": \"red\", \"years\": 5, \"hobbies\": [\"skiing\", \"video games\", \"hiking\"]}", "blob data"},
					{"3", "{\"key3\": \"val3\"}", "blob data3"},
					{"12", "{\"key2\": \"val2\", \"misc\": \"{\\\"address\\\":\\\"1012 S Park\\\", \\\"town\\\":\\\"Hastings\\\", \\\"state\\\":\\\"MI\\\"}\"}", "newest blob data"},
				},
			},
			{
				input: `update src set jd=JSON_SET(jd, '$.current', true) where id = 12`,
				output: []string{
					"update dst set jd=JSON_INSERT(`jd`, _utf8mb4'$.current', CAST(_utf8mb4'true' as JSON)), bd=_binary'newest blob data' where id=12",
				},
				data: [][]string{
					{"1", "{\"key1\": \"val1\", \"color\": \"red\", \"years\": 5, \"hobbies\": [\"skiing\", \"video games\", \"hiking\"]}", "blob data"},
					{"3", "{\"key3\": \"val3\"}", "blob data3"},
					{"12", "{\"key2\": \"val2\", \"misc\": \"{\\\"address\\\":\\\"1012 S Park\\\", \\\"town\\\":\\\"Hastings\\\", \\\"state\\\":\\\"MI\\\"}\", \"current\": true}", "newest blob data"},
				},
			},
			{
				input: `update src set jd=JSON_SET(jd, '$.idontknow', null, '$.idontknoweither', 'null') where id = 3`,
				output: []string{
					"update dst set jd=JSON_INSERT(JSON_INSERT(`jd`, _utf8mb4'$.idontknow', CAST(_utf8mb4'null' as JSON)), _utf8mb4'$.idontknoweither', CAST(JSON_QUOTE(_utf8mb4'null') as JSON)), bd=_binary'blob data3' where id=3",
				},
				data: [][]string{
					{"1", "{\"key1\": \"val1\", \"color\": \"red\", \"years\": 5, \"hobbies\": [\"skiing\", \"video games\", \"hiking\"]}", "blob data"},
					{"3", "{\"key3\": \"val3\", \"idontknow\": null, \"idontknoweither\": \"null\"}", "blob data3"},
					{"12", "{\"key2\": \"val2\", \"misc\": \"{\\\"address\\\":\\\"1012 S Park\\\", \\\"town\\\":\\\"Hastings\\\", \\\"state\\\":\\\"MI\\\"}\", \"current\": true}", "newest blob data"},
				},
			},
			{
				input: `update src set id = id+10 where id = 3`,
				output: []string{
					"delete from dst where id=3",
					"insert into dst(id,jd,bd) values (13,JSON_OBJECT(_utf8mb4'idontknow', null, _utf8mb4'idontknoweither', _utf8mb4'null', _utf8mb4'key3', _utf8mb4'val3'),_binary'blob data3')",
				},
				data: [][]string{
					{"1", "{\"key1\": \"val1\", \"color\": \"red\", \"years\": 5, \"hobbies\": [\"skiing\", \"video games\", \"hiking\"]}", "blob data"},
					{"12", "{\"key2\": \"val2\", \"misc\": \"{\\\"address\\\":\\\"1012 S Park\\\", \\\"town\\\":\\\"Hastings\\\", \\\"state\\\":\\\"MI\\\"}\", \"current\": true}", "newest blob data"},
					{"13", "{\"key3\": \"val3\", \"idontknow\": null, \"idontknoweither\": \"null\"}", "blob data3"},
				},
			},
		}...)
	}

	for _, tc := range testCases {
		t.Run(tc.input, func(t *testing.T) {
			execStatements(t, []string{tc.input})
			var want qh.ExpectationSequencer
			if tc.error != "" {
				if vttablet.DefaultVReplicationConfig.ExperimentalFlags&vttablet.VReplicationExperimentalFlagVPlayerBatching == 0 {
					want = qh.Expect(
						"begin",
						"delete from dst where id=3",
						"rollback",
					).Then(qh.Immediately(
						fmt.Sprintf("/update _vt.vreplication set message=.*%s.*", tc.error),
					))
				} else {
					want = qh.Expect(
						"rollback",
					).Then(qh.Immediately(
						fmt.Sprintf("/update _vt.vreplication set message=.*%s.*", tc.error),
					))
				}
				expectDBClientQueries(t, want)
			} else {
				want = qh.Expect(
					"begin",
					tc.output...,
				).Then(qh.Immediately(
					"/update _vt.vreplication set pos=",
					"commit",
				))
				expectDBClientQueries(t, want)
				expectData(t, "dst", tc.data)
			}
		})
	}
}

// TestPlayerPartialImagesWithTargetOnlyExpressions confirms that partial row
// images are applied correctly when the target table has more columns than the
// source table, sourced from expressions that use no streamed column, e.g. a
// Materialize filter that adds constants. The vstreamer's AfterDataColumns
// bitmap describes the streamed columns, and the vplayer maps it onto its
// target column expressions when generating the partial queries. With the
// legacy source-ordered bitmap the generator ran out of columns and failed with
// "unable to create partial update query". The source JSON column is not part
// of the filter, but a partial JSON update to it still marks the row event as
// partial.
func TestPlayerPartialImagesWithTargetOnlyExpressions(t *testing.T) {
	if !runPartialJSONTest {
		t.Skip("Skipping test as binlog_row_value_options=PARTIAL_JSON is not enabled")
	}

	defer deleteTablet(addTablet(100))
	execStatements(t, []string{
		"create table src (id int, val varbinary(128), jd json, primary key(id))",
		fmt.Sprintf("create table %s.dst (id int, val varbinary(128), c int, d int, primary key(id))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table src",
		fmt.Sprintf("drop table %s.dst", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "dst",
			Filter: "select id, val, 1 as c, 1 as d from src",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	cancel, _ := startVReplication(t, bls, "")
	defer cancel()

	testCases := []struct {
		input  string
		output []string
		data   [][]string
	}{
		{
			input: `insert into src (id, val, jd) values (1, 'aaa', '{"key1": "val1"}')`,
			output: []string{
				"insert into dst(id,val,c,d) values (1,_binary'aaa',1,1)",
			},
			data: [][]string{
				{"1", "aaa", "1", "1"},
			},
		},
		{
			// The partially updated JSON column is not streamed, but the row event is
			// still a partial one; the constant target columns must still be set.
			input: `update src set jd=JSON_SET(jd, '$.color', 'red') where id = 1`,
			output: []string{
				"update dst set val=_binary'aaa', c=1, d=1 where id=1",
			},
			data: [][]string{
				{"1", "aaa", "1", "1"},
			},
		},
		{
			input: `update src set val = 'bbb' where id = 1`,
			output: []string{
				"update dst set val=_binary'bbb', c=1, d=1 where id=1",
			},
			data: [][]string{
				{"1", "bbb", "1", "1"},
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.input, func(t *testing.T) {
			execStatements(t, []string{tc.input})
			want := qh.Expect(
				"begin",
				tc.output...,
			).Then(qh.Immediately(
				"/update _vt.vreplication set pos=",
				"commit",
			))
			expectDBClientQueries(t, want)
			expectData(t, "dst", tc.data)
		})
	}
}

func TestPlayerTypes(t *testing.T) {
	defer deleteTablet(addTablet(100))
	execStatements(t, []string{
		"create table vitess_ints(tiny tinyint, tinyu tinyint unsigned, small smallint, smallu smallint unsigned, medium mediumint, mediumu mediumint unsigned, normal int, normalu int unsigned, big bigint, bigu bigint unsigned, y year, primary key(tiny))",
		fmt.Sprintf("create table %s.vitess_ints(tiny tinyint, tinyu tinyint unsigned, small smallint, smallu smallint unsigned, medium mediumint, mediumu mediumint unsigned, normal int, normalu int unsigned, big bigint, bigu bigint unsigned, y year, primary key(tiny))", vrepldb),
		"create table vitess_fracts(id int, deci decimal(5,2), num numeric(5,2), f float, d double, primary key(id))",
		fmt.Sprintf("create table %s.vitess_fracts(id int, deci decimal(5,2), num numeric(5,2), f float, d double, primary key(id))", vrepldb),
		"create table vitess_strings(vb varbinary(16), c char(16), vc varchar(16), b binary(5), tb tinyblob, bl blob, ttx tinytext, tx text, en enum('a','b'), s set('a','b','c','d','e','f','g','h','i','j','k','l','m','n','o','p','q','r','s','t','u','v','w','x','y','z'), primary key(vb))",
		fmt.Sprintf("create table %s.vitess_strings(vb varbinary(16), c char(16), vc varchar(16), b binary(5), tb tinyblob, bl blob, ttx tinytext, tx text, en enum('a','b'), s set('a','b','c','d','e','f','g','h','i','j','k','l','m','n','o','p','q','r','s','t','u','v','w','x','y','z'), primary key(vb))", vrepldb),
		"create table vitess_misc(id int, b bit(8), d date, dt datetime, t time, g geometry, primary key(id))",
		fmt.Sprintf("create table %s.vitess_misc(id int, b bit(8), d date, dt datetime, t time, g geometry, primary key(id))", vrepldb),
		"create table vitess_null(id int, val varbinary(128), primary key(id))",
		fmt.Sprintf("create table %s.vitess_null(id int, val varbinary(128), primary key(id))", vrepldb),
		"create table src1(id int, val varbinary(128), primary key(id))",
		fmt.Sprintf("create table %s.src1(id int, val varbinary(128), primary key(id))", vrepldb),
		"create table binary_pk(b binary(4), val varbinary(4), primary key(b))",
		fmt.Sprintf("create table %s.binary_pk(b binary(4), val varbinary(4), primary key(b))", vrepldb),
		"create table vitess_decimal(id int, d1 decimal(8,0) default null, d2 decimal(8,0) default null, d3 decimal(8,0) default null, d4 decimal(8, 1), d5 decimal(8, 1), d6 decimal(8, 1), primary key(id))",
		fmt.Sprintf("create table %s.vitess_decimal(id int, d1 decimal(8,0) default null, d2 decimal(8,0) default null, d3 decimal(8,0) default null, d4 decimal(8, 1), d5 decimal(8, 1), d6 decimal(8, 1), primary key(id))", vrepldb),
		"create table vitess_json(id int auto_increment, val1 json, val2 json, val3 json, val4 json, val5 json, primary key(id))",
		fmt.Sprintf("create table %s.vitess_json(id int, val1 json, val2 json, val3 json, val4 json, val5 json, primary key(id))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table vitess_ints",
		fmt.Sprintf("drop table %s.vitess_ints", vrepldb),
		"drop table vitess_fracts",
		fmt.Sprintf("drop table %s.vitess_fracts", vrepldb),
		"drop table vitess_strings",
		fmt.Sprintf("drop table %s.vitess_strings", vrepldb),
		"drop table vitess_misc",
		fmt.Sprintf("drop table %s.vitess_misc", vrepldb),
		"drop table vitess_null",
		fmt.Sprintf("drop table %s.vitess_null", vrepldb),
		"drop table src1",
		fmt.Sprintf("drop table %s.src1", vrepldb),
		"drop table binary_pk",
		fmt.Sprintf("drop table %s.binary_pk", vrepldb),
		"drop table vitess_decimal",
		fmt.Sprintf("drop table %s.vitess_decimal", vrepldb),
		"drop table vitess_json",
		fmt.Sprintf("drop table %s.vitess_json", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match: "/.*",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	cancel, _ := startVReplication(t, bls, "")
	defer cancel()

	type testcase struct {
		input  string
		output string
		table  string
		data   [][]string
	}

	testcases := []testcase{{
		input:  "insert into vitess_ints values(-128, 255, -32768, 65535, -8388608, 16777215, -2147483648, 4294967295, -9223372036854775808, 18446744073709551615, 2012)",
		output: "insert into vitess_ints(tiny,tinyu,small,smallu,medium,mediumu,normal,normalu,big,bigu,y) values (-128,255,-32768,65535,-8388608,16777215,-2147483648,4294967295,-9223372036854775808,18446744073709551615,2012)",
		table:  "vitess_ints",
		data: [][]string{
			{"-128", "255", "-32768", "65535", "-8388608", "16777215", "-2147483648", "4294967295", "-9223372036854775808", "18446744073709551615", "2012"},
		},
	}, {
		input:  "insert into vitess_fracts values(1, 1.99, 2.99, 3.99, 4.99)",
		output: "insert into vitess_fracts(id,deci,num,f,d) values (1,1.99,2.99,3.99E+00,4.99E+00)",
		table:  "vitess_fracts",
		data: [][]string{
			{"1", "1.99", "2.99", "3.99", "4.99"},
		},
	}, {
		input:  "insert into vitess_strings values('a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'a', 'a,b,f,l,q,s,v,z')",
		output: "insert into vitess_strings(vb,c,vc,b,tb,bl,ttx,tx,en,s) values (_binary'a','b','c',_binary'd\\0\\0\\0\\0',_binary'e',_binary'f','g','h','a','a,b,f,l,q,s,v,z')",
		table:  "vitess_strings",
		data: [][]string{
			{"a", "b", "c", "d\000\000\000\000", "e", "f", "g", "h", "a", "a,b,f,l,q,s,v,z"},
		},
	}, {
		input:  "insert into vitess_misc values(1, '\x01', '2012-01-01', '2012-01-01 15:45:45', '15:45:45', point(1, 2))",
		output: "insert into vitess_misc(id,b,d,dt,t,g) values (1,b'00000001','2012-01-01','2012-01-01 15:45:45','15:45:45','\\0\\0\\0\\0\x01\x01\\0\\0\\0\\0\\0\\0\\0\\0\\0\xf0?\\0\\0\\0\\0\\0\\0\\0@')",
		table:  "vitess_misc",
		data: [][]string{
			{"1", "\x01", "2012-01-01", "2012-01-01 15:45:45", "15:45:45", "\x00\x00\x00\x00\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\xf0?\x00\x00\x00\x00\x00\x00\x00@"},
		},
	}, {
		input:  "insert into vitess_null values(1, null)",
		output: "insert into vitess_null(id,val) values (1,null)",
		table:  "vitess_null",
		data: [][]string{
			{"1", ""},
		},
	}, {
		input:  "insert into binary_pk values('a', 'aaa')",
		output: "insert into binary_pk(b,val) values (_binary'a\\0\\0\\0',_binary'aaa')",
		table:  "binary_pk",
		data: [][]string{
			{"a\000\000\000", "aaa"},
		},
	}, {
		input:  "insert into vitess_decimal values(1, 0, 1, null, 0, 1.1, 1)",
		output: "insert into vitess_decimal(id,d1,d2,d3,d4,d5,d6) values (1,0,1,null,0.0,1.1,1.0)",
		table:  "vitess_decimal",
		data: [][]string{
			{"1", "0", "1", "", "0.0", "1.1", "1.0"},
		},
	}, {
		// Binary pk is a special case: https://github.com/vitessio/vitess/issues/3984
		input:  "update binary_pk set val='bbb' where b='a\\0\\0\\0'",
		output: "update binary_pk set val=_binary'bbb' where b=_binary'a\\0\\0\\0'",
		table:  "binary_pk",
		data: [][]string{
			{"a\000\000\000", "bbb"},
		},
	}, {
		input:  "insert into vitess_json(val1,val2,val3,val4,val5) values (null,'{}','123','{\"a\":[42,100]}','{\"foo\": \"bar\"}')",
		output: "insert into vitess_json(id,val1,val2,val3,val4,val5) values (1,null,JSON_OBJECT(),CAST(123 as JSON),JSON_OBJECT(_utf8mb4'a', JSON_ARRAY(42, 100)),JSON_OBJECT(_utf8mb4'foo', _utf8mb4'bar'))",
		table:  "vitess_json",
		data: [][]string{
			{"1", "", "{}", "123", `{"a": [42, 100]}`, `{"foo": "bar"}`},
		},
	}, {
		input:  "insert into vitess_json(val1,val2,val3,val4,val5) values ('null', '{\"name\":null}','123','{\"a\":[42,100]}','{\"foo\": \"bar\"}')",
		output: "insert into vitess_json(id,val1,val2,val3,val4,val5) values (2,CAST(_utf8mb4'null' as JSON),JSON_OBJECT(_utf8mb4'name', null),CAST(123 as JSON),JSON_OBJECT(_utf8mb4'a', JSON_ARRAY(42, 100)),JSON_OBJECT(_utf8mb4'foo', _utf8mb4'bar'))",
		table:  "vitess_json",
		data: [][]string{
			{"1", "", "{}", "123", `{"a": [42, 100]}`, `{"foo": "bar"}`},
			{"2", "null", `{"name": null}`, "123", `{"a": [42, 100]}`, `{"foo": "bar"}`},
		},
	}}
	if runPartialJSONTest {
		// With partial JSON values we don't replicate the JSON columns that aren't
		// actually updated.
		testcases = append(testcases, testcase{
			input:  "update vitess_json set val1 = '{\"bar\": \"foo\"}', val4 = '{\"a\": [98, 123]}', val5 = convert(x'7b7d' using utf8mb4) where id=1",
			output: "update vitess_json set val1=JSON_OBJECT(_utf8mb4'bar', _utf8mb4'foo'), val4=JSON_OBJECT(_utf8mb4'a', JSON_ARRAY(98, 123)), val5=JSON_OBJECT() where id=1",
			table:  "vitess_json",
			data: [][]string{
				{"1", `{"bar": "foo"}`, "{}", "123", `{"a": [98, 123]}`, `{}`},
				{"2", "null", `{"name": null}`, "123", `{"a": [42, 100]}`, `{"foo": "bar"}`},
			},
		})
	} else {
		testcases = append(testcases, testcase{
			input:  "update vitess_json set val1 = '{\"bar\": \"foo\"}', val4 = '{\"a\": [98, 123]}', val5 = convert(x'7b7d' using utf8mb4) where id=1",
			output: "update vitess_json set val1=JSON_OBJECT(_utf8mb4'bar', _utf8mb4'foo'), val2=JSON_OBJECT(), val3=CAST(123 as JSON), val4=JSON_OBJECT(_utf8mb4'a', JSON_ARRAY(98, 123)), val5=JSON_OBJECT() where id=1",
			table:  "vitess_json",
			data: [][]string{
				{"1", `{"bar": "foo"}`, "{}", "123", `{"a": [98, 123]}`, `{}`},
				{"2", "null", `{"name": null}`, "123", `{"a": [42, 100]}`, `{"foo": "bar"}`},
			},
		})
	}

	for _, tcases := range testcases {
		execStatements(t, []string{tcases.input})
		want := qh.Expect(
			"begin",
			tcases.output,
			"/update _vt.vreplication set pos=",
			"commit",
		)
		expectDBClientQueries(t, want)
		if tcases.table != "" {
			expectData(t, tcases.table, tcases.data)
		}
	}
}

func TestPlayerDDL(t *testing.T) {
	defer deleteTablet(addTablet(100))
	execStatements(t, []string{
		"create table t1(id int, primary key(id))",
		fmt.Sprintf("create table %s.t1(id int, primary key(id))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table t1",
		fmt.Sprintf("drop table %s.t1", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match: "/.*",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	cancel, _ := startVReplication(t, bls, "")
	// Issue a dummy change to ensure vreplication is initialized. Otherwise there
	// is a race between the DDLs and the schema loader of vstreamer.
	// Root cause seems to be with MySQL where t1 shows up in information_schema before
	// the actual table is created.
	execStatements(t, []string{"insert into t1 values(1)"})
	expectDBClientQueries(t, qh.Expect(
		"begin",
		"insert into t1(id) values (1)",
		"/update _vt.vreplication set pos=",
		"commit",
	))

	execStatements(t, []string{"alter table t1 add column val varchar(128)"})
	execStatements(t, []string{"alter table t1 drop column val"})
	expectDBClientQueries(t, qh.Expect(
		"/update _vt.vreplication set pos=",
		"/update _vt.vreplication set pos=",
	))
	cancel()
	bls = &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_STOP,
	}
	cancel, id := startVReplication(t, bls, "")
	pos0 := primaryPositionParsed(t)
	execStatements(t, []string{"alter table t1 add column val varchar(128)"})
	pos1 := primaryPositionParsed(t)
	// The stop position must be the GTID of the first DDL, which lies between
	// the positions observed before and after the ALTER.
	expectDBClientQueries(t, qh.Expect("begin").
		Then(qh.PosBetween(pos0, pos1)).
		Then(qh.Immediately(
			"/update _vt.vreplication set state='Stopped'",
			"commit",
		)))
	pos2b := primaryPositionParsed(t)
	execStatements(t, []string{"alter table t1 drop column val"})
	pos2 := primaryPositionParsed(t)
	// Restart vreplication
	_, err := playerEngine.Exec(fmt.Sprintf(`update _vt.vreplication set state = 'Running', message='' where id=%d`, id))
	require.NoError(t, err)
	// It should stop at the next DDL
	expectDBClientQueries(t, qh.Expect(
		"/update.*'Running'",
		// Second update is from vreplicator.
		"/update _vt.vreplication set message='Picked source tablet.*",
		"/update.*'Running'",
		"begin",
	).
		Then(qh.PosBetween(pos2b, pos2)).
		Then(qh.Immediately(
			"/update _vt.vreplication set state='Stopped'",
			"commit",
		)))
	cancel()
	bls = &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_EXEC,
	}
	execStatements(t, []string{fmt.Sprintf("alter table %s.t1 add column val2 varchar(128)", vrepldb)})
	cancel, _ = startVReplication(t, bls, "")
	execStatements(t, []string{"alter table t1 add column val1 varchar(128)"})
	expectDBClientQueries(t, qh.Expect(
		"alter table t1 add column val1 varchar(128)",
		"/update _vt.vreplication set pos=",
		// The apply of the DDL on target generates an "other" event.
		"/update _vt.vreplication set pos=",
	))
	execStatements(t, []string{"alter table t1 add column val2 varchar(128)"})
	expectDBClientQueries(t, qh.Expect(
		"alter table t1 add column val2 varchar(128)",
		"/update _vt.vreplication set message='error applying event: Duplicate",
		"/update _vt.vreplication set state='Error', message=left\\('terminal error: unrecoverable: error applying event: Duplicate",
	))
	cancel()

	execStatements(t, []string{
		"alter table t1 drop column val1",
		"alter table t1 drop column val2",
		fmt.Sprintf("alter table %s.t1 drop column val1", vrepldb),
	})

	bls = &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_EXEC_IGNORE,
	}
	execStatements(t, []string{fmt.Sprintf("create table %s.t2(id int, primary key(id))", vrepldb)})
	defer execStatements(t, []string{fmt.Sprintf("drop table %s.t2", vrepldb)})

	cancel, _ = startVReplication(t, bls, "")
	execStatements(t, []string{"alter table t1 add column val1 varchar(128)"})
	expectDBClientQueries(t, qh.Expect(
		"alter table t1 add column val1 varchar(128)",
		"/update _vt.vreplication set pos=",
		// The apply of the DDL on target generates an "other" event.
		"/update _vt.vreplication set pos=",
	))
	execStatements(t, []string{"alter table t1 add column val2 varchar(128)"})
	expectDBClientQueries(t, qh.Expect(
		"alter table t1 add column val2 varchar(128)",
		"/update _vt.vreplication set pos=",
	))
	cancel()
}

func TestGTIDCompress(t *testing.T) {
	ctx := t.Context()
	defer deleteTablet(addTablet(100))
	err := env.Mysqld.ExecuteSuperQuery(ctx, "insert into _vt.vreplication (id, workflow, source, pos, max_tps, max_replication_lag, time_updated, transaction_timestamp, state,db_name, options) values (1, '', '', '', 0,0,0,0,'Stopped','', '{}')")
	require.NoError(t, err)

	type testCase struct {
		name, gtid string
		compress   bool
	}

	testCases := []testCase{
		{"cleartext1", "MySQL56/14b68925-696a-11ea-aee7-fec597a91f5e:1-308092", false},
		{"cleartext2", "MySQL56/14b68925-696a-11ea-aee7-fec597a91f5e:1-308092,320a5e98-6965-11ea-b949-eeafd34ae6e4:1-3,81cbdbf8-6969-11ea-aeb1-a6143b021f67:1-524891956,c9a0f301-6965-11ea-ba9d-02c229065569:1-3,cb698dac-6969-11ea-ac38-16e5d0ac5c3a:1-524441991,e39fca4d-6960-11ea-b4c2-1e895fd49fa0:1-3", false},
		{"compress1", "MySQL56/14b68925-696a-11ea-aee7-fec597a91f5e:1-308092", true},
		{"compress2", "MySQL56/14b68925-696a-11ea-aee7-fec597a91f5e:1-308092,320a5e98-6965-11ea-b949-eeafd34ae6e4:1-3,81cbdbf8-6969-11ea-aeb1-a6143b021f67:1-524891956,c9a0f301-6965-11ea-ba9d-02c229065569:1-3,cb698dac-6969-11ea-ac38-16e5d0ac5c3a:1-524441991,e39fca4d-6960-11ea-b4c2-1e895fd49fa0:1-3", true},
		{"nil-compress", "", true},
		{"nil-clear", "", false},
	}
	for _, tCase := range testCases {
		t.Run(tCase.name, func(t *testing.T) {
			strGTID := fmt.Sprintf("'%s'", tCase.gtid)
			if tCase.compress {
				strGTID = fmt.Sprintf("compress(%s)", strGTID)
			}
			err := env.Mysqld.ExecuteSuperQuery(ctx, fmt.Sprintf("update _vt.vreplication set pos=%s where id = 1", strGTID))
			require.NoError(t, err)
			qr, err := env.Mysqld.FetchSuperQuery(ctx, "select pos from _vt.vreplication where id = 1")
			require.NoError(t, err)
			require.NotNil(t, qr)
			require.Len(t, qr.Rows, 1)
			gotGTID := qr.Rows[0][0].ToString()
			pos, err := replication.DecodePosition(gotGTID)
			if tCase.compress {
				require.True(t, pos.IsZero())
				pos, err = binlogplayer.DecodePosition(gotGTID)
				require.NoError(t, err)
				require.NotNil(t, pos)
				tpos, err := replication.DecodePosition(tCase.gtid)
				require.NoError(t, err)
				require.Equal(t, tpos.String(), pos.String())
			} else {
				require.NoError(t, err)
				require.NotNil(t, pos)
				require.Equal(t, tCase.gtid, gotGTID)
			}
		})
	}
}

func TestPlayerStopPos(t *testing.T) {
	defer deleteTablet(addTablet(100))
	vttablet.DefaultVReplicationConfig.StoreCompressedGTID = true
	defer func() {
		vttablet.DefaultVReplicationConfig.StoreCompressedGTID = false
	}()
	execStatements(t, []string{
		"create table yes(id int, val varchar(128), primary key(id))",
		fmt.Sprintf("create table %s.yes(id int, val varchar(128), primary key(id))", vrepldb),
		"create table no(id int, val varchar(128), primary key(id))",
	})
	defer execStatements(t, []string{
		"drop table yes",
		fmt.Sprintf("drop table %s.yes", vrepldb),
		"drop table no",
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match: "/yes",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	startPos := primaryPosition(t)
	query := binlogplayer.CreateVReplicationState("test", bls, startPos, binlogdatapb.VReplicationWorkflowState_Stopped, vrepldb, 0, 0)
	qr, err := playerEngine.Exec(query)
	require.NoError(t, err)
	id := int32(qr.InsertID)
	for q := range globalDBQueries {
		if strings.HasPrefix(q, "insert into _vt.vreplication") {
			break
		}
	}

	// Test normal stop.
	execStatements(t, []string{
		"insert into yes values(1, 'aaa')",
	})
	stopPos := primaryPosition(t)
	query = binlogplayer.StartVReplicationUntil(id, stopPos)
	_, err = playerEngine.Exec(query)
	require.NoError(t, err)
	expectDBClientQueries(t, qh.Expect(
		"/update.*'Running'",
		// Second update is from vreplicator.
		"/update _vt.vreplication set message='Picked source tablet.*",
		"/update.*'Running'",
		"begin",
		"insert into yes(id,val) values (1,'aaa')",
		fmt.Sprintf("/update.*compress.*'%s'", stopPos),
		"/update.*'Stopped'",
		"commit",
	))

	// Test stopping at empty transaction.
	execStatements(t, []string{
		"insert into no values(2, 'aaa')",
		"insert into no values(3, 'aaa')",
	})
	stopPos = primaryPosition(t)
	execStatements(t, []string{
		"insert into no values(4, 'aaa')",
	})
	query = binlogplayer.StartVReplicationUntil(id, stopPos)
	_, err = playerEngine.Exec(query)
	require.NoError(t, err)
	expectDBClientQueries(t, qh.Expect(
		"/update.*'Running'",
		// Second update is from vreplicator.
		"/update _vt.vreplication set message='Picked source tablet.*",
		"/update.*'Running'",
		"begin",
		// Since 'no' generates empty transactions that are skipped by
		// vplayer, a commit is done only for the stop position event.
		fmt.Sprintf("/update.*'%s'", stopPos),
		"/update.*'Stopped'",
		"commit",
	))

	// Test stopping when position is already reached.
	query = binlogplayer.StartVReplicationUntil(id, stopPos)
	_, err = playerEngine.Exec(query)
	require.NoError(t, err)
	expectDBClientQueries(t, qh.Expect(
		"/update.*'Running'",
		// Second update is from vreplicator.
		"/update _vt.vreplication set message='Picked source tablet.*",
		"/update.*'Running'",
		"/update.*'Stopped'.*already reached",
	))
}

func TestPlayerStopAtOther(t *testing.T) {
	t.Skip("This test was written to verify a bug fix, but is extremely flaky. Only a manual test is possible")

	defer deleteTablet(addTablet(100))

	execStatements(t, []string{
		"create table t1(id int, val varbinary(128), primary key(id))",
		fmt.Sprintf("create table %s.t1(id int, val varbinary(128), primary key(id))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table t1",
		fmt.Sprintf("drop table %s.t1", vrepldb),
	})

	// Insert a source row.
	execStatements(t, []string{
		"insert into t1 values(1, 'aaa')",
	})
	startPos := primaryPosition(t)
	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match: "/.*",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	query := binlogplayer.CreateVReplicationState("test", bls, startPos, binlogdatapb.VReplicationWorkflowState_Stopped, vrepldb, 0, 0)
	qr, err := playerEngine.Exec(query)
	require.NoError(t, err)
	id := int32(qr.InsertID)
	for q := range globalDBQueries {
		if strings.HasPrefix(q, "insert into _vt.vreplication") {
			break
		}
	}
	defer func() {
		_, err := playerEngine.Exec(fmt.Sprintf("delete from _vt.vreplication where id = %d", id))
		require.NoError(t, err)
		expectDeleteQueries(t)
	}()

	vconn := &realDBClient{nolog: true}
	err = vconn.Connect()
	require.NoError(t, err)
	defer vconn.Close()

	// Insert the same row on the target and lock it.
	_, err = vconn.ExecuteFetch("insert into t1 values(1, 'aaa')", 1)
	require.NoError(t, err)
	_, err = vconn.ExecuteFetch("begin", 1)
	require.NoError(t, err)
	_, err = vconn.ExecuteFetch("update t1 set val='bbb' where id=1", 1)
	require.NoError(t, err)

	// Start a VReplication where the first transaction updates the locked row.
	// It will cause the apply to wait, which will cause the other two events
	// to accumulate. The stop position will be on the grant.
	// We're testing the behavior where an OTHER transaction is part of a batch,
	// we have to commit its stop position correctly.
	execStatements(t, []string{
		"update t1 set val='ccc' where id=1",
		"insert into t1 values(2, 'ddd')",
		"grant select on *.* to 'vt_app'@'127.0.0.1'",
	})
	stopPos := primaryPosition(t)
	query = binlogplayer.StartVReplicationUntil(id, stopPos)
	_, err = playerEngine.Exec(query)
	require.NoError(t, err)

	// Wait for the begin. The update will be blocked.
	expectDBClientQueries(t, qh.Expect(
		"/update.*'Running'",
		// Second update is from vreplicator.
		"/update.*'Running'",
		"begin",
	))

	// Give time for the other two transactions to reach the relay log.
	time.Sleep(100 * time.Millisecond)
	_, _ = vconn.ExecuteFetch("rollback", 1)

	// This is approximately the expected sequence of updates.
	expectDBClientQueries(t, qh.Expect(
		"update t1 set val='ccc' where id=1",
		"/update _vt.vreplication set pos=",
		"commit",
		"begin",
		"insert into t1(id,val) values (2,'ddd')",
		"/update _vt.vreplication set pos=",
		"commit",
		fmt.Sprintf("/update _vt.vreplication set pos='%s'", stopPos),
		"/update.*'Stopped'",
	))
}

func TestPlayerIdleUpdate(t *testing.T) {
	defer deleteTablet(addTablet(100))

	savedIdleTimeout := idleTimeout
	defer func() { idleTimeout = savedIdleTimeout }()
	idleTimeout = 100 * time.Millisecond

	execStatements(t, []string{
		"create table t1(id int, val varchar(128), primary key(id))",
		fmt.Sprintf("create table %s.t1(id int, val varchar(128), primary key(id))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table t1",
		fmt.Sprintf("drop table %s.t1", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match: "/.*",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	cancel, _ := startVReplication(t, bls, "")
	defer cancel()

	execStatements(t, []string{
		"insert into t1 values(1, 'aaa')",
	})
	start := time.Now()
	expectDBClientQueries(t, qh.Expect(
		"begin",
		"insert into t1(id,val) values (1,'aaa')",
		"/update _vt.vreplication set pos=",
		"commit",
	),
		"/update _vt.vreplication set pos=",
	)
	// The above write will generate a new binlog event, and
	// that event will loopback into player as an empty event.
	// But it must not get saved until idleTimeout has passed.
	// The exact positions are hard to verify because of this
	// loopback mechanism.
	expectDBClientQueries(t, qh.Expect(
		"/update _vt.vreplication set pos=",
	))
	duration := time.Since(start)
	assert.GreaterOrEqualf(t, duration, idleTimeout, "duration: %v, must be at least %v", duration, idleTimeout)
}

func TestPlayerSplitTransaction(t *testing.T) {
	defer deleteTablet(addTablet(100))
	setFlag("vstream_packet_size", "10")
	defer setFlag("vstream_packet_size", "10000")

	execStatements(t, []string{
		"create table t1(id int, val varchar(128), primary key(id))",
		fmt.Sprintf("create table %s.t1(id int, val varchar(128), primary key(id))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table t1",
		fmt.Sprintf("drop table %s.t1", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match: "/.*",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	cancel, _ := startVReplication(t, bls, "")
	defer cancel()

	execStatements(t, []string{
		"begin",
		"insert into t1 values(1, '123456')",
		"insert into t1 values(2, '789012')",
		"commit",
	})
	// Because the packet size is 10, this is received as two events,
	// but still combined as one transaction.
	expectDBClientQueries(t, qh.Expect(
		"begin",
		"insert into t1(id,val) values (1,'123456')",
		"insert into t1(id,val) values (2,'789012')",
		"/update _vt.vreplication set pos=",
		"commit",
	))
}

func TestPlayerLockErrors(t *testing.T) {
	defer deleteTablet(addTablet(100))

	// The immediate retry behavior does not apply when doing
	// VPlayer Batching.
	origExperimentalFlags := vttablet.DefaultVReplicationConfig.ExperimentalFlags
	vttablet.DefaultVReplicationConfig.ExperimentalFlags = 0
	defer func() {
		vttablet.DefaultVReplicationConfig.ExperimentalFlags = origExperimentalFlags
	}()

	execStatements(t, []string{
		"create table t1(id int, val varchar(128), primary key(id))",
		fmt.Sprintf("create table %s.t1(id int, val varchar(128), primary key(id))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table t1",
		fmt.Sprintf("drop table %s.t1", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match: "/.*",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	cancel, _ := startVReplication(t, bls, "")
	defer cancel()

	execStatements(t, []string{
		"begin",
		"insert into t1 values(1, 'aaa')",
		"insert into t1 values(2, 'bbb')",
		"commit",
	})
	expectDBClientQueries(t, qh.Expect(
		"begin",
		"insert into t1(id,val) values (1,'aaa')",
		"insert into t1(id,val) values (2,'bbb')",
		"/update _vt.vreplication set pos=",
		"commit",
	))

	vconn := &realDBClient{nolog: true}
	err := vconn.Connect()
	require.NoError(t, err)
	defer vconn.Close()

	// Start a transaction and lock the second row.
	_, err = vconn.ExecuteFetch("begin", 1)
	require.NoError(t, err)
	_, err = vconn.ExecuteFetch("update t1 set val='bbb' where id=2", 1)
	require.NoError(t, err)

	execStatements(t, []string{
		"begin",
		"update t1 set val='ccc' where id=1",
		"update t1 set val='ccc' where id=2",
		"commit",
	})
	// The innodb lock wait timeout is set to 1s.
	expectDBClientQueries(t, qh.Expect(
		"begin",
		"update t1 set val='ccc' where id=1",
		"update t1 set val='ccc' where id=2",
		"rollback",
	))

	// Release the lock, and watch the retry go through.
	_, _ = vconn.ExecuteFetch("rollback", 1)
	expectDBClientQueries(t, qh.Expect(
		"begin",
		"update t1 set val='ccc' where id=1",
		"update t1 set val='ccc' where id=2",
		"/update _vt.vreplication set pos=",
		"commit",
	))
}

func TestPlayerCancelOnLock(t *testing.T) {
	defer deleteTablet(addTablet(100))

	// The immediate retry behavior does not apply when doing
	// VPlayer Batching.
	origExperimentalFlags := vttablet.DefaultVReplicationConfig.ExperimentalFlags
	vttablet.DefaultVReplicationConfig.ExperimentalFlags = 0
	defer func() {
		vttablet.DefaultVReplicationConfig.ExperimentalFlags = origExperimentalFlags
	}()

	execStatements(t, []string{
		"create table t1(id int, val varchar(128), primary key(id))",
		fmt.Sprintf("create table %s.t1(id int, val varchar(128), primary key(id))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table t1",
		fmt.Sprintf("drop table %s.t1", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match: "/.*",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	cancel, _ := startVReplication(t, bls, "")
	defer cancel()

	execStatements(t, []string{
		"begin",
		"insert into t1 values(1, 'aaa')",
		"commit",
	})
	expectDBClientQueries(t, qh.Expect(
		"begin",
		"insert into t1(id,val) values (1,'aaa')",
		"/update _vt.vreplication set pos=",
		"commit",
	))

	vconn := &realDBClient{nolog: true}
	err := vconn.Connect()
	require.NoError(t, err)
	defer vconn.Close()

	// Start a transaction and lock the row.
	_, err = vconn.ExecuteFetch("begin", 1)
	require.NoError(t, err)
	_, err = vconn.ExecuteFetch("update t1 set val='bbb' where id=1", 1)
	require.NoError(t, err)

	execStatements(t, []string{
		"begin",
		"update t1 set val='ccc' where id=1",
		"commit",
	})
	// The innodb lock wait timeout is set to 1s.
	expectDBClientQueries(t, qh.Expect(
		"begin",
		"update t1 set val='ccc' where id=1",
		"rollback",
	))

	// VReplication should not get stuck if you cancel now.
	done := make(chan bool)
	go func() {
		cancel()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		assert.Fail(t, "cancel is hung")
	}
}

func TestPlayerTransactions(t *testing.T) {
	defer deleteTablet(addTablet(100))

	execStatements(t, []string{
		"create table t1(id int, val varchar(128), primary key(id))",
		fmt.Sprintf("create table %s.t1(id int, val varchar(128), primary key(id))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table t1",
		fmt.Sprintf("drop table %s.t1", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match: "/.*",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_EXEC,
	}
	cancel, _ := startVReplication(t, bls, "")
	defer cancel()

	execStatements(t, []string{
		"insert into t1 values(1, 'aaa')",
	})
	expectDBClientQueries(t, qh.Expect(
		"begin",
		"insert into t1(id,val) values (1,'aaa')",
		"/update _vt.vreplication set pos=",
		"commit",
	))

	vconn := &realDBClient{nolog: true}
	err := vconn.Connect()
	require.NoError(t, err)
	defer vconn.Close()

	// Start a transaction and lock the row.
	_, err = vconn.ExecuteFetch("begin", 1)
	require.NoError(t, err)
	_, err = vconn.ExecuteFetch("update t1 set val='bbb' where id=1", 1)
	require.NoError(t, err)

	// create one transaction
	execStatements(t, []string{
		"update t1 set val='ccc' where id=1",
	})
	// Wait for the begin. The update will be blocked.
	expectDBClientQueries(t, qh.Expect(
		"begin",
	))

	// Create two more transactions. They will go and wait in the relayLog.
	execStatements(t, []string{
		"insert into t1 values(2, 'aaa')",
		"insert into t1 values(3, 'aaa')",
		"alter table t1 add column val2 varbinary(128)",
		"alter table t1 drop column val2",
	})

	// Release the lock.
	_, _ = vconn.ExecuteFetch("rollback", 1)
	// First transaction will complete. The other two
	// transactions must be batched into one. But the
	// DDLs should be on their own.
	expectDBClientQueries(t, qh.Expect(
		"update t1 set val='ccc' where id=1",
		"/update _vt.vreplication set pos=",
		"commit",
		"begin",
		"insert into t1(id,val) values (2,'aaa')",
		"insert into t1(id,val) values (3,'aaa')",
		"/update _vt.vreplication set pos=",
		"commit",
		"alter table t1 add column val2 varbinary(128)",
		"/update _vt.vreplication set pos=",
		"alter table t1 drop column val2",
		"/update _vt.vreplication set pos=",
		// The apply of the DDLs on target generates two "other" event.
		"/update _vt.vreplication set pos=",
		"/update _vt.vreplication set pos=",
	))
}

func TestPlayerRelayLogMaxSize(t *testing.T) {
	defer deleteTablet(addTablet(100))

	for i := range 2 {
		// First iteration checks max size, second checks max items
		func() {
			switch i {
			case 0:
				savedSize := vttablet.DefaultVReplicationConfig.RelayLogMaxSize
				defer func() { vttablet.DefaultVReplicationConfig.RelayLogMaxSize = savedSize }()
				vttablet.DefaultVReplicationConfig.RelayLogMaxSize = 10
			case 1:
				savedLen := vttablet.DefaultVReplicationConfig.RelayLogMaxItems
				defer func() { vttablet.DefaultVReplicationConfig.RelayLogMaxItems = savedLen }()
				vttablet.DefaultVReplicationConfig.RelayLogMaxItems = 2
			}

			execStatements(t, []string{
				"create table t1(id int, val varchar(128), primary key(id))",
				fmt.Sprintf("create table %s.t1(id int, val varchar(128), primary key(id))", vrepldb),
			})
			defer execStatements(t, []string{
				"drop table t1",
				fmt.Sprintf("drop table %s.t1", vrepldb),
			})

			filter := &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{
					Match: "/.*",
				}},
			}
			bls := &binlogdatapb.BinlogSource{
				Keyspace: env.KeyspaceName,
				Shard:    env.ShardName,
				Filter:   filter,
				OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
			}
			cancel, _ := startVReplication(t, bls, "")
			defer cancel()

			execStatements(t, []string{
				"insert into t1 values(1, '123456')",
			})
			expectDBClientQueries(t, qh.Expect(
				"begin",
				"insert into t1(id,val) values (1,'123456')",
				"/update _vt.vreplication set pos=",
				"commit",
			))

			vconn := &realDBClient{nolog: true}
			err := vconn.Connect()
			require.NoError(t, err)
			defer vconn.Close()

			// Start a transaction and lock the row.
			_, err = vconn.ExecuteFetch("begin", 1)
			require.NoError(t, err)
			_, err = vconn.ExecuteFetch("update t1 set val='bbb' where id=1", 1)
			require.NoError(t, err)

			// create one transaction
			execStatements(t, []string{
				"update t1 set val='ccc' where id=1",
			})
			// Wait for the begin. The update will be blocked.
			expectDBClientQueries(t, qh.Expect(
				"begin",
			))

			// Create two more transactions. They will go and wait in the relayLog.
			execStatements(t, []string{
				"insert into t1 values(2, '789012')",
				"insert into t1 values(3, '345678')",
				"insert into t1 values(4, '901234')",
			})

			// Release the lock.
			_, _ = vconn.ExecuteFetch("rollback", 1)
			// First transaction will complete. The other two
			// transactions must be batched into one. The last transaction
			// will wait to be sent to the relay until the player fetches
			// them.
			expectDBClientQueries(t, qh.Expect(
				"update t1 set val='ccc' where id=1",
				"/update _vt.vreplication set pos=",
				"commit",
				"begin",
				"insert into t1(id,val) values (2,'789012')",
				"insert into t1(id,val) values (3,'345678')",
				"/update _vt.vreplication set pos=",
				"commit",
				"begin",
				"insert into t1(id,val) values (4,'901234')",
				"/update _vt.vreplication set pos=",
				"commit",
			))
		}()
	}
}

func TestRestartOnVStreamEnd(t *testing.T) {
	defer deleteTablet(addTablet(100))

	savedDelay := vttablet.DefaultVReplicationConfig.RetryDelay
	defer func() { vttablet.DefaultVReplicationConfig.RetryDelay = savedDelay }()
	vttablet.DefaultVReplicationConfig.RetryDelay = 1 * time.Millisecond

	execStatements(t, []string{
		"create table t1(id int, val varchar(128), primary key(id))",
		fmt.Sprintf("create table %s.t1(id int, val varchar(128), primary key(id))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table t1",
		fmt.Sprintf("drop table %s.t1", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match: "/.*",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	cancel, _ := startVReplication(t, bls, "")
	defer cancel()

	execStatements(t, []string{
		"insert into t1 values(1, 'aaa')",
	})
	expectDBClientQueries(t, qh.Expect(
		"begin",
		"insert into t1(id,val) values (1,'aaa')",
		"/update _vt.vreplication set pos=",
		"commit",
	))

	streamerEngine.Close()
	expectDBClientQueries(t, qh.Expect(
		"/update _vt.vreplication set message='vstream ended'",
	))
	streamerEngine.Open()
	execStatements(t, []string{
		"insert into t1 values(2, 'aaa')",
	})
	expectDBClientQueries(t, qh.Expect(
		"/update _vt.vreplication set message='Picked source tablet.*",
		"/update _vt.vreplication set state='Running'",
		"begin",
		"insert into t1(id,val) values (2,'aaa')",
		"/update _vt.vreplication set pos=",
		"commit",
	))
}

func TestTimestamp(t *testing.T) {
	defer deleteTablet(addTablet(100))

	execStatements(t, []string{
		"create table t1(id int, ts timestamp, dt datetime)",
		fmt.Sprintf("create table %s.t1(id int, ts timestamp, dt datetime)", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table t1",
		fmt.Sprintf("drop table %s.t1", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match: "/.*",
		}},
	}

	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	cancel, _ := startVReplication(t, bls, "")
	defer cancel()

	qr, err := env.Mysqld.FetchSuperQuery(t.Context(), "select now()")
	require.NoError(t, err)
	want := qr.Rows[0][0].ToString()
	t.Logf("want: %s", want)

	execStatements(t, []string{
		fmt.Sprintf("insert into t1 values(1, '%s', '%s')", want, want),
	})
	expectDBClientQueries(t, qh.Expect(
		"begin",
		// The insert value for ts will be in UTC.
		// We'll check the row instead.
		"/insert into t1",
		"/update _vt.vreplication set pos=",
		"commit",
	))

	expectData(t, "t1", [][]string{{"1", want, want}})
}

// TestPlayerJSONDocs validates more complex and 'large' json docs. It only validates that the data on target matches that on source.
// TestPlayerTypes, above, also verifies the sql queries applied on the target.
func TestPlayerJSONDocs(t *testing.T) {
	defer deleteTablet(addTablet(100))

	execStatements(t, []string{
		"create table vitess_json(id int auto_increment, val json, primary key(id))",
		fmt.Sprintf("create table %s.vitess_json(id int, val json, primary key(id))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table vitess_json",
		fmt.Sprintf("drop table %s.vitess_json", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match: "/.*",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	cancel, _ := startVReplication(t, bls, "")
	defer cancel()
	type testcase struct {
		name  string
		input string
		data  [][]string
	}
	var testcases []testcase
	id := 0
	addTestCase := func(name, val string) {
		id++
		testcases = append(testcases, testcase{
			name:  name,
			input: fmt.Sprintf("insert into vitess_json(val) values (%s)", encodeString(val)),
			data: [][]string{
				{strconv.Itoa(id), val},
			},
		})
	}
	addTestCase("singleDoc", jsonSingleDoc)
	addTestCase("multipleDocs", jsonMultipleDocs)
	longString := strings.Repeat("aa", math.MaxInt16)

	largeObject := fmt.Sprintf(singleLargeObjectTemplate, longString)
	addTestCase("singleLargeObject", largeObject)

	largeArray := fmt.Sprintf(`[1, 1234567890, "a", true, %s]`, largeObject)
	_ = largeArray
	addTestCase("singleLargeArray", largeArray)

	// the json doc is repeated multiple times to hit the 64K threshold: 140 is got by trial and error
	addTestCase("largeArrayDoc", repeatJSON(jsonSingleDoc, 140, largeJSONArrayCollection))
	addTestCase("largeObjectDoc", repeatJSON(jsonSingleDoc, 140, largeJSONObjectCollection))
	id = 0
	for _, tcase := range testcases {
		t.Run(tcase.name, func(t *testing.T) {
			id++
			execStatements(t, []string{tcase.input})
			want := qh.Expect(
				"begin",
				"/insert into vitess_json",
				"/update _vt.vreplication set pos=",
				"commit",
			)
			expectDBClientQueries(t, want)
			expectJSON(t, "vitess_json", tcase.data, id, env.Mysqld.FetchSuperQuery)
		})
	}
}

// TestPlayerJSONTwoColumns tests for two json columns in a table
func TestPlayerJSONTwoColumns(t *testing.T) {
	defer deleteTablet(addTablet(100))
	execStatements(t, []string{
		"create table vitess_json2(id int auto_increment, val json, val2 json, primary key(id))",
		fmt.Sprintf("create table %s.vitess_json2(id int, val json, val2 json, primary key(id))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table vitess_json2",
		fmt.Sprintf("drop table %s.vitess_json2", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match: "/.*",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	cancel, _ := startVReplication(t, bls, "")
	defer cancel()
	type testcase struct {
		name  string
		input string
		data  [][]string
	}
	var testcases []testcase
	id := 0
	addTestCase := func(name, val, val2 string) {
		id++
		testcases = append(testcases, testcase{
			name:  name,
			input: fmt.Sprintf("insert into vitess_json2(val, val2) values (%s, %s)", encodeString(val), encodeString(val2)),
			data: [][]string{
				{strconv.Itoa(id), val, val2},
			},
		})
	}
	longString := strings.Repeat("aa", math.MaxInt16)
	largeObject := fmt.Sprintf(singleLargeObjectTemplate, longString)
	addTestCase("twoCols", jsonSingleDoc, largeObject)
	id = 0
	for _, tcase := range testcases {
		t.Run(tcase.name, func(t *testing.T) {
			id++
			execStatements(t, []string{tcase.input})
			want := qh.Expect(
				"begin",
				"/insert into vitess_json2",
				"/update _vt.vreplication set pos=",
				"commit",
			)
			expectDBClientQueries(t, want)
			expectJSON(t, "vitess_json2", tcase.data, id, env.Mysqld.FetchSuperQuery)
		})
	}
}

// TestPlayerJSONDocsStreamSQL verifies that JSON values round-trip correctly through MySQL when
// using the streaming JSON_OBJECT/JSON_ARRAY SQL encoding path.
func TestPlayerJSONDocsStreamSQL(t *testing.T) {
	defer deleteTablet(addTablet(100))

	execStatements(t, []string{
		"create table vitess_json(id int auto_increment, val json, primary key(id))",
		fmt.Sprintf("create table %s.vitess_json(id int, val json, primary key(id))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table vitess_json",
		fmt.Sprintf("drop table %s.vitess_json", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match: "/.*",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	cancel, _ := startVReplication(t, bls, "")
	defer cancel()

	type testcase struct {
		name  string
		input string
		data  [][]string
	}
	var testcases []testcase
	id := 0
	addTestCase := func(name, val string) {
		id++
		testcases = append(testcases, testcase{
			name:  name,
			input: fmt.Sprintf("insert into vitess_json(val) values (%s)", encodeString(val)),
			data: [][]string{
				{strconv.Itoa(id), val},
			},
		})
	}
	addTestCase("singleDoc", jsonSingleDoc)
	addTestCase("multipleDocs", jsonMultipleDocs)
	longString := strings.Repeat("aa", math.MaxInt16)
	largeObject := fmt.Sprintf(singleLargeObjectTemplate, longString)
	addTestCase("singleLargeObject", largeObject)
	largeArray := fmt.Sprintf(`[1, 1234567890, "a", true, %s]`, largeObject)
	addTestCase("singleLargeArray", largeArray)
	addTestCase("largeArrayDoc", repeatJSON(jsonSingleDoc, 140, largeJSONArrayCollection))
	addTestCase("largeObjectDoc", repeatJSON(jsonSingleDoc, 140, largeJSONObjectCollection))
	// Edge cases identified in code review for type-fidelity between CAST and JSON_OBJECT paths.
	addTestCase("booleans", `{"flag": true, "off": false}`)
	addTestCase("largeInteger", `{"keywordSourceId": 930701976723823}`)
	addTestCase("decimal", `{"val": 1.5}`)
	addTestCase("emptyObject", `{}`)
	addTestCase("emptyArray", `[]`)
	addTestCase("jsonNull", `null`)
	id = 0
	for _, tcase := range testcases {
		t.Run(tcase.name, func(t *testing.T) {
			id++
			execStatements(t, []string{tcase.input})
			want := qh.Expect(
				"begin",
				"/insert into vitess_json",
				"/update _vt.vreplication set pos=",
				"commit",
			)
			expectDBClientQueries(t, want)
			expectJSON(t, "vitess_json", tcase.data, id, env.Mysqld.FetchSuperQuery)
		})
	}
}

func TestVReplicationLogs(t *testing.T) {
	defer deleteTablet(addTablet(100))
	dbClient := playerEngine.dbClientFactoryDba()
	err := dbClient.Connect()
	require.NoError(t, err)
	defer dbClient.Close()
	vdbc := newVDBClient(dbClient, binlogplayer.NewStats(), vttablet.DefaultVReplicationConfig.RelayLogMaxItems)
	query := "select vrepl_id, state, message, count from _vt.vreplication_log order by id desc limit 1"

	expected := []string{
		"[[INT32(1) VARBINARY(\"Running\") TEXT(\"message1\") INT64(1)]]",
		"[[INT32(1) VARBINARY(\"Running\") TEXT(\"message1\") INT64(2)]]",
	}

	for _, want := range expected {
		t.Run("", func(t *testing.T) {
			insertLog(vdbc, LogMessage, 1, binlogdatapb.VReplicationWorkflowState_Running.String(), "message1")
			qr, err := env.Mysqld.FetchSuperQuery(t.Context(), query)
			require.NoError(t, err)
			require.Equal(t, want, fmt.Sprintf("%v", qr.Rows))
		})
	}
}

func TestGeneratedColumns(t *testing.T) {
	defer deleteTablet(addTablet(100))

	execStatements(t, []string{
		"create table t1(id int, val varchar(6), val2 varchar(6) as (concat(id, val)), val3 varchar(6) as (concat(val, id)), id2 int, primary key(id))",
		fmt.Sprintf("create table %s.t1(id int, val varchar(6), val2 varchar(6) as (concat(id, val)), val3 varchar(6), id2 int, primary key(id))", vrepldb),
		"create table t2(id int, val varchar(128), val2 varchar(128) as (concat(id, val)) stored, val3 varchar(128) as (concat(val, id)), id2 int, primary key(id))",
		fmt.Sprintf("create table %s.t2(id int, val3 varchar(128), val varchar(128), id2 int, primary key(id))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table t1",
		fmt.Sprintf("drop table %s.t1", vrepldb),
		"drop table t2",
		fmt.Sprintf("drop table %s.t2", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "t1",
			Filter: "select * from t1",
		}, {
			Match:  "t2",
			Filter: "select id, val3, val, id2 from t2",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	cancel, _ := startVReplication(t, bls, "")
	defer cancel()

	testcases := []struct {
		input  string
		output string
		table  string
		data   [][]string
	}{{
		input:  "insert into t1(id, val, id2) values (1, 'aaa', 10)",
		output: "insert into t1(id,val,val3,id2) values (1,'aaa','aaa1',10)",
		table:  "t1",
		data: [][]string{
			{"1", "aaa", "1aaa", "aaa1", "10"},
		},
	}, {
		input:  "update t1 set val = 'bbb', id2 = 11 where id = 1",
		output: "update t1 set val='bbb', val3='bbb1', id2=11 where id=1",
		table:  "t1",
		data: [][]string{
			{"1", "bbb", "1bbb", "bbb1", "11"},
		},
	}, {
		input:  "insert into t2(id, val, id2) values (1, 'aaa', 10)",
		output: "insert into t2(id,val3,val,id2) values (1,'aaa1','aaa',10)",
		table:  "t2",
		data: [][]string{
			{"1", "aaa1", "aaa", "10"},
		},
	}, {
		input:  "update t2 set val = 'bbb', id2 = 11 where id = 1",
		output: "update t2 set val3='bbb1', val='bbb', id2=11 where id=1",
		table:  "t2",
		data: [][]string{
			{"1", "bbb1", "bbb", "11"},
		},
	}}
	for _, tcases := range testcases {
		execStatements(t, []string{tcases.input})
		output := qh.Expect(tcases.output)
		expectNontxQueries(t, output, recvTimeout)
		if tcases.table != "" {
			expectData(t, tcases.table, tcases.data)
		}
	}
}

func TestPlayerInvalidDates(t *testing.T) {
	defer deleteTablet(addTablet(100))

	execStatements(t, []string{
		"create table src1(id int, dt date, primary key(id))",
		fmt.Sprintf("create table %s.dst1(id int, dt date, primary key(id))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table src1",
		fmt.Sprintf("drop table %s.dst1", vrepldb),
	})
	pos := primaryPosition(t)
	execStatements(t, []string{"set sql_mode=''", "insert into src1 values(1, '0000-00-00')", "set sql_mode='STRICT_TRANS_TABLES'"})

	// default mysql flavor allows invalid dates: so disallow explicitly for this test
	if err := env.Mysqld.ExecuteSuperQuery(t.Context(), "SET @@global.sql_mode=REPLACE(REPLACE(@@session.sql_mode, 'NO_ZERO_DATE', ''), 'NO_ZERO_IN_DATE', '')"); err != nil {
		fmt.Fprintf(os.Stderr, "%v", err)
	}
	defer func() {
		if err := env.Mysqld.ExecuteSuperQuery(t.Context(), "SET @@global.sql_mode=REPLACE(@@global.sql_mode, ',NO_ZERO_DATE,NO_ZERO_IN_DATE','')"); err != nil {
			fmt.Fprintf(os.Stderr, "%v", err)
		}
	}()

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
	cancel, _ := startVReplication(t, bls, pos)
	defer cancel()
	testcases := []struct {
		input  string
		output string
		table  string
		data   [][]string
	}{{
		input:  "select 1 from dual",
		output: "insert into dst1(id,dt) values (1,'0000-00-00')",
		table:  "dst1",
		data: [][]string{
			{"1", "0000-00-00"},
		},
	}, {
		input:  "insert into src1 values (2, '2020-01-01')",
		output: "insert into dst1(id,dt) values (2,'2020-01-01')",
		table:  "dst1",
		data: [][]string{
			{"1", "0000-00-00"},
			{"2", "2020-01-01"},
		},
	}}

	for _, tcases := range testcases {
		execStatements(t, []string{tcases.input})
		output := qh.Expect(tcases.output)
		expectNontxQueries(t, output, recvTimeout)

		if tcases.table != "" {
			expectData(t, tcases.table, tcases.data)
		}
	}
}

// TestPlayerNoBlob sets up a new environment with mysql running with binlog_row_image as noblob. It creates DMLs for
// tables with blob and text columns and executes DMLs with different combinations of columns with and without
// blob/text columns. It confirms that we handle the partial images sent by vstreamer and generates the correct
// dmls on the target.
func TestPlayerNoBlob(t *testing.T) {
	if !runNoBlobTest {
		t.Skip()
	}
	oldVreplicationExperimentalFlags := vttablet.DefaultVReplicationConfig.ExperimentalFlags
	vttablet.DefaultVReplicationConfig.ExperimentalFlags = vttablet.VReplicationExperimentalFlagAllowNoBlobBinlogRowImage
	defer func() {
		vttablet.DefaultVReplicationConfig.ExperimentalFlags = oldVreplicationExperimentalFlags
	}()

	defer deleteTablet(addTablet(100))
	execStatements(t, []string{
		"create table t1(id int, val1 varchar(20), blb1 text, id2 int, blb2 longtext, val2 varchar(10), primary key(id))",
		fmt.Sprintf("create table %s.t1(id int, val1 varchar(20), blb1 text, id2 int, blb2 longtext, val2 varchar(10), primary key(id))", vrepldb),
		"create table t2(id int, val1 varchar(20), txt1 text, id2 int, val2 varchar(10), unique key(id, val1))",
		fmt.Sprintf("create table %s.t2(id int, val1 varchar(20), txt1 text, id2 int, val2 varchar(10), primary key(id, val1))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table t1",
		fmt.Sprintf("drop table %s.t1", vrepldb),
		"drop table t2",
		fmt.Sprintf("drop table %s.t2", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "t1",
			Filter: "select * from t1",
		}, {
			Match:  "t2",
			Filter: "select * from t2",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	cancel, vrId := startVReplication(t, bls, "")
	defer cancel()

	testcases := []struct {
		input  string
		output string
		table  string
		data   [][]string
	}{{ // 1. PartialQueryTemplate-Insert=1, PartialQueryCount-Insert=1 (blb1,blb2 are not inserted)
		input:  "insert into t1(id,val1,blb1,id2,val2) values (1,'aaa','blb1',10,'AAA')",
		output: "insert into t1(id,val1,blb1,id2,val2) values (1,'aaa','blb1',10,'AAA')",
		table:  "t1",
		data: [][]string{
			{"1", "aaa", "blb1", "10", "", "AAA"},
		},
	}, { // 2. PartialQueryTemplate-Update=1, PartialQueryCount-Update=1 (blb1 is not updated)
		input:  "update t1 set blb2 = 'blb22' where id = 1",
		output: "update t1 set val1='aaa', id2=10, blb2='blb22', val2='AAA' where id=1",
		table:  "t1",
		data: [][]string{
			{"1", "aaa", "blb1", "10", "blb22", "AAA"},
		},
	}, { // 3. PartialQueryTemplate-Update=2, PartialQueryCount-Update=2 (blb1 and blb2 are not updated)
		input:  "update t1 set val1 = 'bbb' where id = 1",
		output: "update t1 set val1='bbb', id2=10, val2='AAA' where id=1",
		table:  "t1",
		data: [][]string{
			{"1", "bbb", "blb1", "10", "blb22", "AAA"},
		},
	}, { // 4. PartialQueryTemplate-Update=2, PartialQueryCount-Update=3 (blb1 and blb2 are not updated, same #3)
		input:  "update t1 set val2 = 'CCC', id2=99 where id = 1",
		output: "update t1 set val1='bbb', id2=99, val2='CCC' where id=1",
		table:  "t1",
		data: [][]string{
			{"1", "bbb", "blb1", "99", "blb22", "CCC"},
		},
	}, { // 5. PartialQueryTemplate-Update=2, PartialQueryCount-Update=4 (blb1 is not updated, same as #1)
		input:  "update t1 set blb2 = 'blb21' where id = 1",
		output: "update t1 set val1='bbb', id2=99, blb2='blb21', val2='CCC' where id=1",

		table: "t1",
		data: [][]string{
			{"1", "bbb", "blb1", "99", "blb21", "CCC"},
		},
	}, { // 6. Not a partial update
		input:  "update t1 set blb2 = 'blb222', blb1 = 'blb11' where id = 1",
		output: "update t1 set val1='bbb', blb1='blb11', id2=99, blb2='blb222', val2='CCC' where id=1",
		table:  "t1",
		data: [][]string{
			{"1", "bbb", "blb11", "99", "blb222", "CCC"},
		},
	}, { // 7. PartialQueryTemplate-Insert=2, PartialQueryCount-Insert=2 (txt1 is not inserted)
		input:  "insert into t2(id,val1,id2,val2) values (1,'aaa',10,'AAA')",
		output: "insert into t2(id,val1,id2,val2) values (1,'aaa',10,'AAA')",
		table:  "t2",
		data: [][]string{
			{"1", "aaa", "", "10", "AAA"},
		},
	}, { // 7. PartialQueryTemplate-Insert=2, PartialQueryCount-Insert=3 (txt1 is not inserted, same as #7)
		input:  "insert into t2(id,val1,id2,val2) values (1,'bbb',20,'BBB')",
		output: "insert into t2(id,val1,id2,val2) values (1,'bbb',20,'BBB')",
		table:  "t2",
		data: [][]string{
			{"1", "aaa", "", "10", "AAA"},
			{"1", "bbb", "", "20", "BBB"},
		},
	}, { // 8. Not a partial update, all columns are present
		input:  "update t2 set txt1 = 'txt1' where id = 1 and val1 = 'aaa'",
		output: "update t2 set txt1='txt1', id2=10, val2='AAA' where id=1 and val1='aaa'",
		table:  "t2",
		data: [][]string{
			{"1", "aaa", "txt1", "10", "AAA"},
			{"1", "bbb", "", "20", "BBB"},
		},
	}, { // 9. Not a partial update, all columns are present, same as #8
		input:  "update t2 set val2 = 'DDD', txt1 = 'txt2' where id = 1 and val1 = 'bbb'",
		output: "update t2 set txt1='txt2', id2=20, val2='DDD' where id=1 and val1='bbb'",
		table:  "t2",
		data: [][]string{
			{"1", "aaa", "txt1", "10", "AAA"},
			{"1", "bbb", "txt2", "20", "DDD"},
		},
	}}

	for _, tcases := range testcases {
		execStatements(t, []string{tcases.input})
		output := qh.Expect(tcases.output)
		expectNontxQueries(t, output, recvTimeout)
		time.Sleep(1 * time.Second)
		if tcases.table != "" {
			expectData(t, tcases.table, tcases.data)
		}
	}
	stats := globalStats.controllers[int32(vrId)].blpStats
	require.Len(t, stats.PartialQueryCount.Counts(), 2)
	require.Len(t, stats.PartialQueryCacheSize.Counts(), 2)
	require.Equal(t, int64(2), stats.PartialQueryCacheSize.Counts()["insert"])
	require.Equal(t, int64(3), stats.PartialQueryCount.Counts()["insert"])
	require.Equal(t, int64(2), stats.PartialQueryCacheSize.Counts()["update"])
	require.Equal(t, int64(4), stats.PartialQueryCount.Counts()["update"])
}

// TestPlayerNoBlobProjectedFilter confirms that partial row images from
// binlog_row_image=NOBLOB are applied correctly when the filter reorders the
// columns, renames one through a convert(... using ...) expression and adds a
// constant. The vplayer maps the vstreamer's projected AfterDataColumns bitmap
// onto its target column expressions. With the legacy bitmap, which is in the
// source table's (id, blb, val) order and has fewer bits than the target has
// columns, the partial update could not be generated at all ("unable to create
// partial update query"); the projected bitmap also keeps the omitted blob from
// being mistaken for a present column when the layouts differ.
func TestPlayerNoBlobProjectedFilter(t *testing.T) {
	if !runNoBlobTest {
		t.Skip()
	}
	oldVreplicationExperimentalFlags := vttablet.DefaultVReplicationConfig.ExperimentalFlags
	vttablet.DefaultVReplicationConfig.ExperimentalFlags = vttablet.VReplicationExperimentalFlagAllowNoBlobBinlogRowImage
	defer func() {
		vttablet.DefaultVReplicationConfig.ExperimentalFlags = oldVreplicationExperimentalFlags
	}()

	defer deleteTablet(addTablet(100))
	execStatements(t, []string{
		"create table src(id int, blb blob, val varbinary(4), extra varbinary(4), primary key(id))",
		fmt.Sprintf("create table %s.dst(blb blob, id int, val2 varchar(4), c int, primary key(id))", vrepldb),
		// src2/dst2: the only non-key target column is the blob, so an update to a
		// source column outside the filter leaves nothing to apply on the target.
		"create table src2(id int, blb blob, val varbinary(4), primary key(id))",
		fmt.Sprintf("create table %s.dst2(blb blob, id int, primary key(id))", vrepldb),
		// src3/dst3: a target expression combining a non-blob and a blob column.
		"create table src3(id int, blb blob, val varbinary(4), extra varbinary(4), primary key(id))",
		fmt.Sprintf("create table %s.dst3(id int, c varbinary(16), primary key(id))", vrepldb),
		// src4/dst4: Matt's two-BLOB repro. Under NOBLOB the before image omits
		// both blobs; UPDATE SET b1=NULL, val=2 then has after-image b1 present
		// as NULL and b2 absent. The workflow must fail closed rather than
		// leave a stale concat(b1,b2).
		"create table src4(id int, b1 blob, b2 blob, val int, primary key(id))",
		fmt.Sprintf("create table %s.dst4(id int, c varbinary(16), val int, primary key(id))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table src",
		fmt.Sprintf("drop table %s.dst", vrepldb),
		"drop table src2",
		fmt.Sprintf("drop table %s.dst2", vrepldb),
		"drop table src3",
		fmt.Sprintf("drop table %s.dst3", vrepldb),
		"drop table src4",
		fmt.Sprintf("drop table %s.dst4", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "dst",
			Filter: "select blb, id, convert(val using utf8mb4) as val2, 1 as c from src",
		}, {
			Match:  "dst2",
			Filter: "select blb, id from src2",
		}, {
			Match:  "dst3",
			Filter: "select id, concat(val, blb) as c from src3",
		}, {
			Match:  "dst4",
			Filter: "select id, concat(b1, b2) as c, val from src4",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	cancel, vrId := startVReplication(t, bls, "")
	defer cancel()

	testcases := []struct {
		input  string
		output string // empty means the row event must not produce any query
		table  string
		data   [][]string
		error  string // if set, the workflow must fail closed with this message
	}{{
		// Inserts always carry a full image.
		input:  "insert into src values (1, 'blob1', 'aaa', 'xxx')",
		output: "insert into dst(blb,id,val2,c) values (_binary'blob1',1,convert(_binary'aaa' using utf8mb4),1)",
		table:  "dst",
		data:   [][]string{{"blob1", "1", "aaa", "1"}},
	}, {
		// The blob did not change, so it is absent from the row image and must be
		// left alone on the target while the renamed column is updated.
		input:  "update src set val = 'bbb' where id = 1",
		output: "update dst set val2=convert(_binary'bbb' using utf8mb4), c=1 where id=1",
		table:  "dst",
		data:   [][]string{{"blob1", "1", "bbb", "1"}},
	}, {
		// NOBLOB only omits unchanged BLOB/TEXT columns: a change to a column
		// outside the filter still ships val, so val2 is (re)written.
		input:  "update src set extra = 'yyy' where id = 1",
		output: "update dst set val2=convert(_binary'bbb' using utf8mb4), c=1 where id=1",
		table:  "dst",
		data:   [][]string{{"blob1", "1", "bbb", "1"}},
	}, {
		// The blob changed, so the image is full again.
		input:  "update src set blb = 'blob2' where id = 1",
		output: "update dst set blb=_binary'blob2', val2=convert(_binary'bbb' using utf8mb4), c=1 where id=1",
		table:  "dst",
		data:   [][]string{{"blob2", "1", "bbb", "1"}},
	}, {
		input:  "insert into src2 values (1, 'blob1', 'aaa')",
		output: "insert into dst2(blb,id) values (_binary'blob1',1)",
		table:  "dst2",
		data:   [][]string{{"blob1", "1"}},
	}, {
		// Only a column outside the filter changed and the blob is omitted: the
		// image has no writable target column, so nothing is applied (and no
		// invalid empty UPDATE is generated).
		input: "update src2 set val = 'bbb' where id = 1",
		table: "dst2",
		data:  [][]string{{"blob1", "1"}},
	}, {
		input:  "update src2 set blb = 'blob2' where id = 1",
		output: "update dst2 set blb=_binary'blob2' where id=1",
		table:  "dst2",
		data:   [][]string{{"blob2", "1"}},
	}, {
		input:  "insert into src3 values (1, 'blob1', 'aaa', 'xxx')",
		output: "insert into dst3(id,c) values (1,concat(_binary'aaa', _binary'blob1'))",
		table:  "dst3",
		data:   [][]string{{"1", "aaablob1"}},
	}, {
		// c uses val (present, unchanged) and blb (omitted): its value did not
		// change, so it is left alone rather than recomputed with a NULL blob.
		input: "update src3 set extra = 'yyy' where id = 1",
		table: "dst3",
		data:  [][]string{{"1", "aaablob1"}},
	}, {
		// The blob changed, so the image is full and c is recomputed.
		input:  "update src3 set blb = 'blob2' where id = 1",
		output: "update dst3 set c=concat(_binary'aaa', _binary'blob2') where id=1",
		table:  "dst3",
		data:   [][]string{{"1", "aaablob2"}},
	}, {
		input:  "insert into src4 values (1, 'a', 'b', 1)",
		output: "insert into dst4(id,c,val) values (1,concat(_binary'a', _binary'b'),1)",
		table:  "dst4",
		data:   [][]string{{"1", "ab", "1"}},
	}, {
		// Under NOBLOB the before image omits both blobs. After UPDATE
		// SET b1=NULL, val=2, b1 is present as NULL and b2 is absent, so
		// concat(b1,b2) cannot be computed. Fail closed rather than
		// silently keep c='ab' while applying val=2.
		input: "update src4 set b1=NULL, val=2 where id=1",
		table: "dst4",
		data:  [][]string{{"1", "ab", "1"}},
		error: "binary log event missing a needed value for dst4.c due to not using binlog-row-image=FULL",
	}}

	for _, tcase := range testcases {
		t.Run(tcase.input, func(t *testing.T) {
			execStatements(t, []string{tcase.input})
			if tcase.error != "" {
				// expectNontxQueries skips begin/rollback/pos updates so a
				// leftover position write from the previous case cannot race
				// the error assertions. The workflow must record the message
				// and go to Error rather than apply a stale concat.
				expectNontxQueries(t, qh.Expect(
					fmt.Sprintf("/update _vt.vreplication set message=.*%s.*", tcase.error),
					"/update _vt.vreplication set state='Error'",
				), recvTimeout)
				expectData(t, tcase.table, tcase.data)
				return
			}
			if tcase.output != "" {
				expectNontxQueries(t, qh.Expect(tcase.output), recvTimeout)
			}
			expectData(t, tcase.table, tcase.data)
		})
	}
	// Two partial updates reached dst, both with the same projected bitmap (one
	// cached query). The dst2 and dst3 no-ops must not have generated or cached
	// a partial query; had they produced an invalid empty UPDATE or an error,
	// the stream would have stopped before the following cases could be applied.
	// The dst4 two-BLOB rejection fails before generating a partial query.
	stats := globalStats.controllers[int32(vrId)].blpStats
	require.Equal(t, int64(2), stats.PartialQueryCount.Counts()["update"])
	require.Equal(t, int64(1), stats.PartialQueryCacheSize.Counts()["update"])
}

func TestPlayerBatchMode(t *testing.T) {
	// To test trx batch splitting at 1024-64 bytes.
	maxAllowedPacket := 1024
	oldVreplicationExperimentalFlags := vttablet.DefaultVReplicationConfig.ExperimentalFlags
	vttablet.DefaultVReplicationConfig.ExperimentalFlags = vttablet.VReplicationExperimentalFlagVPlayerBatching
	defer func() {
		vttablet.DefaultVReplicationConfig.ExperimentalFlags = oldVreplicationExperimentalFlags
	}()

	defer deleteTablet(addTablet(100))
	execStatements(t, []string{
		fmt.Sprintf("set @@global.max_allowed_packet=%d", maxAllowedPacket),
		"create table t1(id bigint, val1 varchar(1000), primary key(id))",
		fmt.Sprintf("create table %s.t1(id bigint, val1 varchar(1000), primary key(id))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table t1",
		fmt.Sprintf("drop table %s.t1", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "t1",
			Filter: "select * from t1",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	cancel, vrID := startVReplication(t, bls, "")
	defer cancel()

	maxBatchSize := maxAllowedPacket - 64 // VPlayer leaves 64 bytes of room
	// When the trx will be in a single batch.
	trxFullBatchExpectRE := `^begin;(set @@session\.foreign_key_checks=.*;)?%s;update _vt\.vreplication set pos=.*;commit$`
	// If the trx batch is split, then we only expect the end part.
	trxLastBatchExpectRE := `%s;update _vt\.vreplication set pos=.*;commit$`
	// The vreplication position update statement will look like this:
	// update _vt.vreplication set pos='MySQL56/b213e4de-937a-11ee-b184-668979c675f4:1-38', time_updated=1701786574, transaction_timestamp=1701786574, rows_copied=0, message='' where id=1;
	// So it will use 182 bytes in the batch.
	// This long value can be used to test the handling of bulk statements
	// which bump up against the max batch size, as well as testing the trx
	// batch splitting into multiple wire messages when hitting the max size.
	longStr := strings.Repeat("a", maxBatchSize-70)

	testcases := []struct {
		input                    string
		output                   []string
		expectedNonCommitBatches int64
		expectedInLastBatch      string // Should only be set if we expect 1+ non-commit batches
		expectedBulkInserts      int64
		expectedBulkDeletes      int64
		table                    string
		data                     [][]string
	}{
		{
			input:               "insert into t1(id, val1) values (1, 'aaa'), (2, 'bbb'), (3, 'ccc'), (4, 'ddd'), (5, 'eee')",
			output:              []string{"insert into t1(id,val1) values (1,'aaa'), (2,'bbb'), (3,'ccc'), (4,'ddd'), (5,'eee')"},
			expectedBulkInserts: 1,
			table:               "t1",
			data: [][]string{
				{"1", "aaa"},
				{"2", "bbb"},
				{"3", "ccc"},
				{"4", "ddd"},
				{"5", "eee"},
			},
		},
		{
			input:  "delete from t1 where id = 1",
			output: []string{"delete from t1 where id=1"},
			table:  "t1",
			data: [][]string{
				{"2", "bbb"},
				{"3", "ccc"},
				{"4", "ddd"},
				{"5", "eee"},
			},
		},
		{
			input:               "delete from t1 where id > 3",
			output:              []string{"delete /*+ INDEX(`t1`) */ from t1 where id in (4, 5)"},
			expectedBulkDeletes: 1,
			table:               "t1",
			data: [][]string{
				{"2", "bbb"},
				{"3", "ccc"},
			},
		},
		{
			input: fmt.Sprintf("insert into t1(id, val1) values (1, '%s'), (2, 'bbb'), (3, 'ccc') on duplicate key update id = id+100", longStr),
			output: []string{
				fmt.Sprintf("insert into t1(id,val1) values (1,'%s')", longStr),
				"delete from t1 where id=2",
				"insert into t1(id,val1) values (102,'bbb')",
				"delete from t1 where id=3",
				// This will be in the second/last batch, along with the vrepl pos update.
				"insert into t1(id,val1) values (103,'ccc')",
			},
			expectedInLastBatch:      "insert into t1(id,val1) values (103,'ccc')",
			expectedNonCommitBatches: 1,
			table:                    "t1",
			data: [][]string{
				{"1", longStr},
				{"102", "bbb"},
				{"103", "ccc"},
			},
		},
		{
			input: "insert into t1(id, val1) values (1, 'aaa'), (2, 'bbb'), (3, 'ccc') on duplicate key update id = id+500, val1 = values(val1)",
			output: []string{
				"delete from t1 where id=1",
				"insert into t1(id,val1) values (501,'aaa')",
				"insert into t1(id,val1) values (2,'bbb'), (3,'ccc')",
			},
			expectedBulkInserts: 1,
			table:               "t1",
			data: [][]string{
				{"2", "bbb"},
				{"3", "ccc"},
				{"102", "bbb"},
				{"103", "ccc"},
				{"501", "aaa"},
			},
		},
		{
			input:               "delete from t1",
			output:              []string{"delete /*+ INDEX(`t1`) */ from t1 where id in (2, 3, 102, 103, 501)"},
			expectedBulkDeletes: 1,
			table:               "t1",
		},
		{
			input: fmt.Sprintf("insert into t1(id, val1) values (1, '%s'), (2, 'bbb'), (3, 'ccc'), (4, 'ddd'), (5, 'eee')", longStr),
			output: []string{
				// This bulk insert is long enough that the BEGIN gets sent down by itself.
				// The bulk query then gets split into two queries. It also causes the trx
				// to get split into three batches (BEGIN, INSERT, INSERT).
				fmt.Sprintf("insert into t1(id,val1) values (1,'%s'), (2,'bbb'), (3,'ccc'), (4,'ddd')", longStr),
				// This will be in the second/last batch, along with the vrepl pos update.
				"insert into t1(id,val1) values (5,'eee')",
			},
			expectedBulkInserts: 2,
			// The BEGIN, then the INSERT.
			expectedNonCommitBatches: 2, // The last one includes the commit
			expectedInLastBatch:      "insert into t1(id,val1) values (5,'eee')",
			table:                    "t1",
			data: [][]string{
				{"1", longStr},
				{"2", "bbb"},
				{"3", "ccc"},
				{"4", "ddd"},
				{"5", "eee"},
			},
		},
		{
			input: "insert into t1(id, val1) values (1000000000000, 'x'), (1000000000001, 'x'), (1000000000002, 'x'), (1000000000003, 'x'), (1000000000004, 'x'), (1000000000005, 'x'), (1000000000006, 'x'), (1000000000007, 'x'), (1000000000008, 'x'), (1000000000009, 'x'), (1000000000010, 'x'), (1000000000011, 'x'), (1000000000012, 'x'), (1000000000013, 'x'), (1000000000014, 'x'), (1000000000015, 'x'), (1000000000016, 'x'), (1000000000017, 'x'), (1000000000018, 'x'), (1000000000019, 'x'), (1000000000020, 'x'), (1000000000021, 'x'), (1000000000022, 'x'), (1000000000023, 'x'), (1000000000024, 'x'), (1000000000025, 'x'), (1000000000026, 'x'), (1000000000027, 'x'), (1000000000028, 'x'), (1000000000029, 'x'), (1000000000030, 'x'), (1000000000031, 'x'), (1000000000032, 'x'), (1000000000033, 'x'), (1000000000034, 'x'), (1000000000035, 'x'), (1000000000036, 'x'), (1000000000037, 'x'), (1000000000038, 'x'), (1000000000039, 'x'), (1000000000040, 'x'), (1000000000041, 'x'), (1000000000042, 'x'), (1000000000043, 'x'), (1000000000044, 'x'), (1000000000045, 'x'), (1000000000046, 'x'), (1000000000047, 'x'), (1000000000048, 'x'), (1000000000049, 'x'), (1000000000050, 'x'), (1000000000051, 'x'), (1000000000052, 'x'), (1000000000053, 'x'), (1000000000054, 'x'), (1000000000055, 'x'), (1000000000056, 'x'), (1000000000057, 'x'), (1000000000058, 'x'), (1000000000059, 'x'), (1000000000060, 'x'), (1000000000061, 'x'), (1000000000062, 'x'), (1000000000063, 'x'), (1000000000064, 'x'), (1000000000065, 'x'), (1000000000066, 'x'), (1000000000067, 'x'), (1000000000068, 'x'), (1000000000069, 'x'), (1000000000070, 'x'), (1000000000071, 'x'), (1000000000072, 'x'), (1000000000073, 'x'), (1000000000074, 'x'), (1000000000075, 'x'), (1000000000076, 'x'), (1000000000077, 'x'), (1000000000078, 'x'), (1000000000079, 'x'), (1000000000080, 'x'), (1000000000081, 'x'), (1000000000082, 'x'), (1000000000083, 'x'), (1000000000084, 'x'), (1000000000085, 'x'), (1000000000086, 'x'), (1000000000087, 'x'), (1000000000088, 'x'), (1000000000089, 'x'), (1000000000090, 'x'), (1000000000091, 'x'), (1000000000092, 'x'), (1000000000093, 'x'), (1000000000094, 'x'), (1000000000095, 'x'), (1000000000096, 'x'), (1000000000097, 'x'), (1000000000098, 'x'), (1000000000099, 'x'), (1000000000100, 'x'), (1000000000101, 'x'), (1000000000102, 'x'), (1000000000103, 'x'), (1000000000104, 'x'), (1000000000105, 'x'), (1000000000106, 'x'), (1000000000107, 'x'), (1000000000108, 'x'), (1000000000109, 'x'), (1000000000110, 'x'), (1000000000111, 'x'), (1000000000112, 'x'), (1000000000113, 'x'), (1000000000114, 'x'), (1000000000115, 'x'), (1000000000116, 'x'), (1000000000117, 'x'), (1000000000118, 'x'), (1000000000119, 'x'), (1000000000120, 'x'), (1000000000121, 'x'), (1000000000122, 'x'), (1000000000123, 'x'), (1000000000124, 'x'), (1000000000125, 'x'), (1000000000126, 'x'), (1000000000127, 'x'), (1000000000128, 'x'), (1000000000129, 'x'), (1000000000130, 'x'), (1000000000131, 'x'), (1000000000132, 'x'), (1000000000133, 'x'), (1000000000134, 'x'), (1000000000135, 'x'), (1000000000136, 'x'), (1000000000137, 'x'), (1000000000138, 'x'), (1000000000139, 'x'), (1000000000140, 'x'), (1000000000141, 'x'), (1000000000142, 'x'), (1000000000143, 'x'), (1000000000144, 'x'), (1000000000145, 'x'), (1000000000146, 'x'), (1000000000147, 'x'), (1000000000148, 'x'), (1000000000149, 'x'), (1000000000150, 'x')",
			output: []string{
				"insert into t1(id,val1) values (1000000000000,'x'), (1000000000001,'x'), (1000000000002,'x'), (1000000000003,'x'), (1000000000004,'x'), (1000000000005,'x'), (1000000000006,'x'), (1000000000007,'x'), (1000000000008,'x'), (1000000000009,'x'), (1000000000010,'x'), (1000000000011,'x'), (1000000000012,'x'), (1000000000013,'x'), (1000000000014,'x'), (1000000000015,'x'), (1000000000016,'x'), (1000000000017,'x'), (1000000000018,'x'), (1000000000019,'x'), (1000000000020,'x'), (1000000000021,'x'), (1000000000022,'x'), (1000000000023,'x'), (1000000000024,'x'), (1000000000025,'x'), (1000000000026,'x'), (1000000000027,'x'), (1000000000028,'x'), (1000000000029,'x'), (1000000000030,'x'), (1000000000031,'x'), (1000000000032,'x'), (1000000000033,'x'), (1000000000034,'x'), (1000000000035,'x'), (1000000000036,'x'), (1000000000037,'x'), (1000000000038,'x'), (1000000000039,'x'), (1000000000040,'x'), (1000000000041,'x'), (1000000000042,'x'), (1000000000043,'x')",
				"insert into t1(id,val1) values (1000000000044,'x'), (1000000000045,'x'), (1000000000046,'x'), (1000000000047,'x'), (1000000000048,'x'), (1000000000049,'x'), (1000000000050,'x'), (1000000000051,'x'), (1000000000052,'x'), (1000000000053,'x'), (1000000000054,'x'), (1000000000055,'x'), (1000000000056,'x'), (1000000000057,'x'), (1000000000058,'x'), (1000000000059,'x'), (1000000000060,'x'), (1000000000061,'x'), (1000000000062,'x'), (1000000000063,'x'), (1000000000064,'x'), (1000000000065,'x'), (1000000000066,'x'), (1000000000067,'x'), (1000000000068,'x'), (1000000000069,'x'), (1000000000070,'x'), (1000000000071,'x'), (1000000000072,'x'), (1000000000073,'x'), (1000000000074,'x'), (1000000000075,'x'), (1000000000076,'x'), (1000000000077,'x'), (1000000000078,'x'), (1000000000079,'x'), (1000000000080,'x'), (1000000000081,'x'), (1000000000082,'x'), (1000000000083,'x'), (1000000000084,'x'), (1000000000085,'x'), (1000000000086,'x'), (1000000000087,'x')",
				"insert into t1(id,val1) values (1000000000088,'x'), (1000000000089,'x'), (1000000000090,'x'), (1000000000091,'x'), (1000000000092,'x'), (1000000000093,'x'), (1000000000094,'x'), (1000000000095,'x'), (1000000000096,'x'), (1000000000097,'x'), (1000000000098,'x'), (1000000000099,'x'), (1000000000100,'x'), (1000000000101,'x'), (1000000000102,'x'), (1000000000103,'x'), (1000000000104,'x'), (1000000000105,'x'), (1000000000106,'x'), (1000000000107,'x'), (1000000000108,'x'), (1000000000109,'x'), (1000000000110,'x'), (1000000000111,'x'), (1000000000112,'x'), (1000000000113,'x'), (1000000000114,'x'), (1000000000115,'x'), (1000000000116,'x'), (1000000000117,'x'), (1000000000118,'x'), (1000000000119,'x'), (1000000000120,'x'), (1000000000121,'x'), (1000000000122,'x'), (1000000000123,'x'), (1000000000124,'x'), (1000000000125,'x'), (1000000000126,'x'), (1000000000127,'x'), (1000000000128,'x'), (1000000000129,'x'), (1000000000130,'x'), (1000000000131,'x')",
				// This will be in the last batch, along with the vrepl pos update.
				"insert into t1(id,val1) values (1000000000132,'x'), (1000000000133,'x'), (1000000000134,'x'), (1000000000135,'x'), (1000000000136,'x'), (1000000000137,'x'), (1000000000138,'x'), (1000000000139,'x'), (1000000000140,'x'), (1000000000141,'x'), (1000000000142,'x'), (1000000000143,'x'), (1000000000144,'x'), (1000000000145,'x'), (1000000000146,'x'), (1000000000147,'x'), (1000000000148,'x'), (1000000000149,'x'), (1000000000150,'x')",
			},
			expectedBulkInserts:      4,
			expectedNonCommitBatches: 3, // The last one includes the commit
			expectedInLastBatch:      "insert into t1(id,val1) values (1000000000132,'x'), (1000000000133,'x'), (1000000000134,'x'), (1000000000135,'x'), (1000000000136,'x'), (1000000000137,'x'), (1000000000138,'x'), (1000000000139,'x'), (1000000000140,'x'), (1000000000141,'x'), (1000000000142,'x'), (1000000000143,'x'), (1000000000144,'x'), (1000000000145,'x'), (1000000000146,'x'), (1000000000147,'x'), (1000000000148,'x'), (1000000000149,'x'), (1000000000150,'x')",
			table:                    "t1",
			data: [][]string{
				{"1", longStr},
				{"2", "bbb"},
				{"3", "ccc"},
				{"4", "ddd"},
				{"5", "eee"},
				{"1000000000000", "x"},
				{"1000000000001", "x"},
				{"1000000000002", "x"},
				{"1000000000003", "x"},
				{"1000000000004", "x"},
				{"1000000000005", "x"},
				{"1000000000006", "x"},
				{"1000000000007", "x"},
				{"1000000000008", "x"},
				{"1000000000009", "x"},
				{"1000000000010", "x"},
				{"1000000000011", "x"},
				{"1000000000012", "x"},
				{"1000000000013", "x"},
				{"1000000000014", "x"},
				{"1000000000015", "x"},
				{"1000000000016", "x"},
				{"1000000000017", "x"},
				{"1000000000018", "x"},
				{"1000000000019", "x"},
				{"1000000000020", "x"},
				{"1000000000021", "x"},
				{"1000000000022", "x"},
				{"1000000000023", "x"},
				{"1000000000024", "x"},
				{"1000000000025", "x"},
				{"1000000000026", "x"},
				{"1000000000027", "x"},
				{"1000000000028", "x"},
				{"1000000000029", "x"},
				{"1000000000030", "x"},
				{"1000000000031", "x"},
				{"1000000000032", "x"},
				{"1000000000033", "x"},
				{"1000000000034", "x"},
				{"1000000000035", "x"},
				{"1000000000036", "x"},
				{"1000000000037", "x"},
				{"1000000000038", "x"},
				{"1000000000039", "x"},
				{"1000000000040", "x"},
				{"1000000000041", "x"},
				{"1000000000042", "x"},
				{"1000000000043", "x"},
				{"1000000000044", "x"},
				{"1000000000045", "x"},
				{"1000000000046", "x"},
				{"1000000000047", "x"},
				{"1000000000048", "x"},
				{"1000000000049", "x"},
				{"1000000000050", "x"},
				{"1000000000051", "x"},
				{"1000000000052", "x"},
				{"1000000000053", "x"},
				{"1000000000054", "x"},
				{"1000000000055", "x"},
				{"1000000000056", "x"},
				{"1000000000057", "x"},
				{"1000000000058", "x"},
				{"1000000000059", "x"},
				{"1000000000060", "x"},
				{"1000000000061", "x"},
				{"1000000000062", "x"},
				{"1000000000063", "x"},
				{"1000000000064", "x"},
				{"1000000000065", "x"},
				{"1000000000066", "x"},
				{"1000000000067", "x"},
				{"1000000000068", "x"},
				{"1000000000069", "x"},
				{"1000000000070", "x"},
				{"1000000000071", "x"},
				{"1000000000072", "x"},
				{"1000000000073", "x"},
				{"1000000000074", "x"},
				{"1000000000075", "x"},
				{"1000000000076", "x"},
				{"1000000000077", "x"},
				{"1000000000078", "x"},
				{"1000000000079", "x"},
				{"1000000000080", "x"},
				{"1000000000081", "x"},
				{"1000000000082", "x"},
				{"1000000000083", "x"},
				{"1000000000084", "x"},
				{"1000000000085", "x"},
				{"1000000000086", "x"},
				{"1000000000087", "x"},
				{"1000000000088", "x"},
				{"1000000000089", "x"},
				{"1000000000090", "x"},
				{"1000000000091", "x"},
				{"1000000000092", "x"},
				{"1000000000093", "x"},
				{"1000000000094", "x"},
				{"1000000000095", "x"},
				{"1000000000096", "x"},
				{"1000000000097", "x"},
				{"1000000000098", "x"},
				{"1000000000099", "x"},
				{"1000000000100", "x"},
				{"1000000000101", "x"},
				{"1000000000102", "x"},
				{"1000000000103", "x"},
				{"1000000000104", "x"},
				{"1000000000105", "x"},
				{"1000000000106", "x"},
				{"1000000000107", "x"},
				{"1000000000108", "x"},
				{"1000000000109", "x"},
				{"1000000000110", "x"},
				{"1000000000111", "x"},
				{"1000000000112", "x"},
				{"1000000000113", "x"},
				{"1000000000114", "x"},
				{"1000000000115", "x"},
				{"1000000000116", "x"},
				{"1000000000117", "x"},
				{"1000000000118", "x"},
				{"1000000000119", "x"},
				{"1000000000120", "x"},
				{"1000000000121", "x"},
				{"1000000000122", "x"},
				{"1000000000123", "x"},
				{"1000000000124", "x"},
				{"1000000000125", "x"},
				{"1000000000126", "x"},
				{"1000000000127", "x"},
				{"1000000000128", "x"},
				{"1000000000129", "x"},
				{"1000000000130", "x"},
				{"1000000000131", "x"},
				{"1000000000132", "x"},
				{"1000000000133", "x"},
				{"1000000000134", "x"},
				{"1000000000135", "x"},
				{"1000000000136", "x"},
				{"1000000000137", "x"},
				{"1000000000138", "x"},
				{"1000000000139", "x"},
				{"1000000000140", "x"},
				{"1000000000141", "x"},
				{"1000000000142", "x"},
				{"1000000000143", "x"},
				{"1000000000144", "x"},
				{"1000000000145", "x"},
				{"1000000000146", "x"},
				{"1000000000147", "x"},
				{"1000000000148", "x"},
				{"1000000000149", "x"},
				{"1000000000150", "x"},
			},
		},
		{ // Now we have enough long IDs to cause the bulk delete to also be split along with the trx batch.
			input: "delete from t1 where id > 1 and id <= 1000000000149",
			output: []string{
				"delete /*+ INDEX(`t1`) */ from t1 where id in (2, 3, 4, 5, 1000000000000, 1000000000001, 1000000000002, 1000000000003, 1000000000004, 1000000000005, 1000000000006, 1000000000007, 1000000000008, 1000000000009, 1000000000010, 1000000000011, 1000000000012, 1000000000013, 1000000000014, 1000000000015, 1000000000016, 1000000000017, 1000000000018, 1000000000019, 1000000000020, 1000000000021, 1000000000022, 1000000000023, 1000000000024, 1000000000025, 1000000000026, 1000000000027, 1000000000028, 1000000000029, 1000000000030, 1000000000031, 1000000000032, 1000000000033, 1000000000034, 1000000000035, 1000000000036, 1000000000037, 1000000000038, 1000000000039, 1000000000040, 1000000000041, 1000000000042, 1000000000043, 1000000000044, 1000000000045, 1000000000046, 1000000000047, 1000000000048, 1000000000049, 1000000000050, 1000000000051, 1000000000052, 1000000000053, 1000000000054, 1000000000055, 1000000000056, 1000000000057, 1000000000058)",
				"delete /*+ INDEX(`t1`) */ from t1 where id in (1000000000059, 1000000000060, 1000000000061, 1000000000062, 1000000000063, 1000000000064, 1000000000065, 1000000000066, 1000000000067, 1000000000068, 1000000000069, 1000000000070, 1000000000071, 1000000000072, 1000000000073, 1000000000074, 1000000000075, 1000000000076, 1000000000077, 1000000000078, 1000000000079, 1000000000080, 1000000000081, 1000000000082, 1000000000083, 1000000000084, 1000000000085, 1000000000086, 1000000000087, 1000000000088, 1000000000089, 1000000000090, 1000000000091, 1000000000092, 1000000000093, 1000000000094, 1000000000095, 1000000000096, 1000000000097, 1000000000098, 1000000000099, 1000000000100, 1000000000101, 1000000000102, 1000000000103, 1000000000104, 1000000000105, 1000000000106, 1000000000107, 1000000000108, 1000000000109, 1000000000110, 1000000000111, 1000000000112, 1000000000113, 1000000000114, 1000000000115, 1000000000116, 1000000000117, 1000000000118)",
				// This will be in the last batch, along with the vrepl pos update.
				"delete /*+ INDEX(`t1`) */ from t1 where id in (1000000000119, 1000000000120, 1000000000121, 1000000000122, 1000000000123, 1000000000124, 1000000000125, 1000000000126, 1000000000127, 1000000000128, 1000000000129, 1000000000130, 1000000000131, 1000000000132, 1000000000133, 1000000000134, 1000000000135, 1000000000136, 1000000000137, 1000000000138, 1000000000139, 1000000000140, 1000000000141, 1000000000142, 1000000000143, 1000000000144, 1000000000145, 1000000000146, 1000000000147, 1000000000148, 1000000000149)",
			},
			expectedBulkDeletes:      3,
			expectedNonCommitBatches: 2, // The last one includes the commit
			expectedInLastBatch:      "delete /*+ INDEX(`t1`) */ from t1 where id in (1000000000119, 1000000000120, 1000000000121, 1000000000122, 1000000000123, 1000000000124, 1000000000125, 1000000000126, 1000000000127, 1000000000128, 1000000000129, 1000000000130, 1000000000131, 1000000000132, 1000000000133, 1000000000134, 1000000000135, 1000000000136, 1000000000137, 1000000000138, 1000000000139, 1000000000140, 1000000000141, 1000000000142, 1000000000143, 1000000000144, 1000000000145, 1000000000146, 1000000000147, 1000000000148, 1000000000149)",
			table:                    "t1",
			data: [][]string{
				{"1", longStr},
				{"1000000000150", "x"},
			},
		},
		{
			input:               "delete from t1 where id = 1 or id > 1000000000149",
			output:              []string{"delete /*+ INDEX(`t1`) */ from t1 where id in (1, 1000000000150)"},
			expectedBulkDeletes: 1,
			table:               "t1",
		},
	}

	expectedBulkInserts, expectedBulkDeletes, expectedTrxBatchExecs, expectedTrxBatchCommits := int64(0), int64(0), int64(0), int64(0)
	stats := globalStats.controllers[int32(vrID)].blpStats

	for _, tcase := range testcases {
		t.Run(fmt.Sprintf("%.50s", tcase.input), func(t *testing.T) {
			execStatements(t, []string{tcase.input})
			var output qh.ExpectationSequencer
			switch len(tcase.output) {
			case 0:
				require.FailNow(t, "no expected output provided for test case")
			case 1:
				output = qh.Expect(tcase.output[0])
			default:
				output = qh.Expect(tcase.output[0], tcase.output[1:]...)
			}
			for _, stmt := range tcase.output {
				require.LessOrEqual(t, len(stmt), maxBatchSize, "expected output statement is longer than the max batch size (%d): %s", maxBatchSize, stmt)
			}
			expectNontxQueries(t, output, recvTimeout)
			if tcase.table != "" {
				expectData(t, tcase.table, tcase.data)
			}

			// Confirm that the row events generated the expected multi-row
			// statements and the statements were sent in multi-statement
			// protocol message(s) as expected.
			expectedBulkDeletes += tcase.expectedBulkDeletes
			expectedBulkInserts += tcase.expectedBulkInserts
			expectedTrxBatchCommits++ // Should only ever be 1 per test case
			expectedTrxBatchExecs += tcase.expectedNonCommitBatches

			// Poll until the batch query and stats counters are updated.
			// These are set asynchronously on the vplayer goroutine after
			// the commit completes, so we poll rather than using a fixed sleep.
			var batchRE *regexp.Regexp
			if tcase.expectedInLastBatch != "" {
				batchRE = regexp.MustCompile(fmt.Sprintf(trxLastBatchExpectRE, regexp.QuoteMeta(tcase.expectedInLastBatch)))
			} else {
				batchRE = regexp.MustCompile(fmt.Sprintf(trxFullBatchExpectRE, regexp.QuoteMeta(strings.Join(tcase.output, ";"))))
			}
			require.Eventually(t, func() bool {
				got := getLastMultiExecQuery()
				if !batchRE.MatchString(got) {
					return false
				}
				if stats.BulkQueryCount.Counts()["insert"] != expectedBulkInserts {
					return false
				}
				if stats.BulkQueryCount.Counts()["delete"] != expectedBulkDeletes {
					return false
				}
				if stats.TrxQueryBatchCount.Counts()["without_commit"] != expectedTrxBatchExecs {
					return false
				}
				if stats.TrxQueryBatchCount.Counts()["with_commit"] != expectedTrxBatchCommits {
					return false
				}
				return true
			}, 10*time.Second, 100*time.Millisecond, "batch query or stats mismatch after timeout; lastMultiExecQuery: %s", getLastMultiExecQuery())
		})
	}
}

// TestPlayerBatchModeMixedRowEvent confirms that a row event whose changes do
// not all have the same shape is applied per-change in batch mode. The source
// vstreamer emits only the Before or After image of an update when just one
// side passes the workflow filter, so a single multi-row UPDATE that moves
// rows across an in_keyrange boundary (e.g. a sharding-key update replicated
// by a MoveTables or Reshard workflow) produces one row event mixing
// insert-shaped and delete-shaped changes. Batch mode used to pick the
// bulk-insert or bulk-delete statement by looking only at the first change
// and then apply every change in the event with that shape, panicking on the
// first change of the opposite shape (nil row image in MakeRowTrusted).
func TestPlayerBatchModeMixedRowEvent(t *testing.T) {
	oldVreplicationExperimentalFlags := vttablet.DefaultVReplicationConfig.ExperimentalFlags
	vttablet.DefaultVReplicationConfig.ExperimentalFlags = vttablet.VReplicationExperimentalFlagVPlayerBatching
	defer func() {
		vttablet.DefaultVReplicationConfig.ExperimentalFlags = oldVreplicationExperimentalFlags
	}()

	defer deleteTablet(addTablet(100))
	execStatements(t, []string{
		"create table t1(id bigint, val varbinary(128), primary key(id))",
		fmt.Sprintf("create table %s.t1(id bigint, val varbinary(128), primary key(id))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table t1",
		fmt.Sprintf("drop table %s.t1", vrepldb),
	})

	// Replicate only the rows whose id hashes into -80, like one target shard
	// of a MoveTables or Reshard workflow. With the hash vindex, ids 2, 3 and
	// 5 map into -80 while ids 4 and 6 map into 80-.
	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "t1",
			Filter: "select * from t1 where in_keyrange(id, 'hash', '-80')",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	cancel, _ := startVReplication(t, bls, "")
	defer cancel()

	execStatements(t, []string{"insert into t1 values (4, 'a'), (5, 'b')"})
	expectNontxQueries(t, qh.Expect("insert into t1(id,val) values (5,_binary'b')"), recvTimeout)
	expectData(t, "t1", [][]string{{"5", "b"}})

	// One UPDATE whose first row moves into the keyrange (an insert-shaped
	// change with only an After image) and whose second row moves out of it
	// (a delete-shaped change with only a Before image). Batch mode used to
	// route the whole event to the bulk-insert path based on the first change
	// and panic on the delete-shaped change's nil After image.
	execStatements(t, []string{
		"update t1 set id = case id when 4 then 2 when 5 then 6 end where id in (4, 5)",
	})
	expectNontxQueries(t, qh.Expect(
		"insert into t1(id,val) values (2,_binary'a')",
		"delete from t1 where id=5",
	), recvTimeout)
	expectData(t, "t1", [][]string{{"2", "a"}})

	// The mirror image: the first row moves out of the keyrange (a
	// delete-shaped change) and the second moves in (an insert-shaped
	// change). Batch mode used to route the whole event to the bulk-delete
	// path and panic on the insert-shaped change's nil Before image.
	execStatements(t, []string{
		"update t1 set id = case id when 2 then 4 when 6 then 3 end where id in (2, 6)",
	})
	expectNontxQueries(t, qh.Expect(
		"delete from t1 where id=2",
		"insert into t1(id,val) values (3,_binary'b')",
	), recvTimeout)
	expectData(t, "t1", [][]string{{"3", "b"}})
}

// TestPlayerBatchModeGroupedPlans confirms that batch mode keeps deletes for
// grouped plans -- as built for lookup vindex backfills and aggregating
// materializations -- on the per-row path. The bulk-delete path would apply a
// plain multi-row DELETE, but the correct delete handling for these plans is
// the one generateDeleteStatement chose: a no-op for insertIgnore plans and a
// count-decrementing UPDATE for insertOnDup plans.
func TestPlayerBatchModeGroupedPlans(t *testing.T) {
	oldVreplicationExperimentalFlags := vttablet.DefaultVReplicationConfig.ExperimentalFlags
	vttablet.DefaultVReplicationConfig.ExperimentalFlags = vttablet.VReplicationExperimentalFlagVPlayerBatching
	// This test's teardown uses defer, not t.Cleanup: execStatements and the
	// other framework helpers run on t.Context(), which is already canceled
	// by the time t.Cleanup callbacks execute.
	defer func() {
		vttablet.DefaultVReplicationConfig.ExperimentalFlags = oldVreplicationExperimentalFlags
	}()

	defer deleteTablet(addTablet(100))
	execStatements(t, []string{
		"create table src1(id bigint, val varbinary(128), primary key(id))",
		// lkp1 mimics the backing table of a unique lookup vindex: every
		// column is in the group by, so the plan is insertIgnore.
		fmt.Sprintf("create table %s.lkp1(id bigint, val varbinary(128), primary key(id))", vrepldb),
		"create table src2(id bigint, val varbinary(128), primary key(id))",
		// lkp2 mimics the backing table of a non-unique lookup vindex: one
		// target row counts multiple source rows, so the plan is insertOnDup.
		fmt.Sprintf("create table %s.lkp2(val varbinary(128), cnt bigint, primary key(val))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table src1",
		fmt.Sprintf("drop table %s.lkp1", vrepldb),
		"drop table src2",
		fmt.Sprintf("drop table %s.lkp2", vrepldb),
	})

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "lkp1",
			Filter: "select id, val from src1 group by id, val",
		}, {
			Match:  "lkp2",
			Filter: "select val, count(*) as cnt from src2 group by val",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	cancel, _ := startVReplication(t, bls, "")
	defer cancel()

	execStatements(t, []string{"insert into src1 values (1, 'a'), (2, 'b'), (3, 'c')"})
	expectNontxQueries(t, qh.Expect(
		"insert ignore into lkp1(id,val) values (1,_binary'a'), (2,_binary'b'), (3,_binary'c')",
	), recvTimeout)
	expectData(t, "lkp1", [][]string{{"1", "a"}, {"2", "b"}, {"3", "c"}})

	execStatements(t, []string{"insert into src2 values (1, 'x'), (2, 'x'), (3, 'x')"})
	expectNontxQueries(t, qh.Expect(
		"insert into lkp2(val,cnt) values (_binary'x',1), (_binary'x',1), (_binary'x',1) on duplicate key update cnt=cnt+1",
	), recvTimeout)
	expectData(t, "lkp2", [][]string{{"x", "3"}})

	// Each multi-row delete produces one row event with multiple
	// delete-shaped row changes, which is the shape the bulk-delete path
	// consumes. insertIgnore deletes must be a no-op; insertOnDup deletes
	// must decrement per row, leaving the row that still counts source
	// row 3.
	execStatements(t, []string{"delete from src1 where id in (1, 2)"})
	execStatements(t, []string{"delete from src2 where id in (1, 2)"})
	expectNontxQueries(t, qh.Expect(
		"update lkp2 set cnt=cnt-1 where val=_binary'x'",
		"update lkp2 set cnt=cnt-1 where val=_binary'x'",
	), recvTimeout)
	expectData(t, "lkp1", [][]string{{"1", "a"}, {"2", "b"}, {"3", "c"}})
	expectData(t, "lkp2", [][]string{{"x", "1"}})
}

// TestPlayerStalls confirms that the vplayer will detect a stall and generate
// a meaningful error -- which is stored in the vreplication record and the
// vreplication_log table as well as being logged -- when it does.
func TestPlayerStalls(t *testing.T) {
	ctx := t.Context()
	defer deleteTablet(addTablet(100))

	// We want to check for the expected log messages.
	logs := logtest.Capture(t, slog.LevelError)

	oldMinimumHeartbeatUpdateInterval := vreplicationMinimumHeartbeatUpdateInterval
	oldProgressDeadline := vplayerProgressDeadline
	oldRelayLogMaxItems := vttablet.DefaultVReplicationConfig.RelayLogMaxItems
	oldRetryDelay := vttablet.DefaultVReplicationConfig.RetryDelay
	oldIdleTimeout := idleTimeout
	defer func() {
		vreplicationMinimumHeartbeatUpdateInterval = oldMinimumHeartbeatUpdateInterval
		vplayerProgressDeadline = oldProgressDeadline
		vttablet.DefaultVReplicationConfig.RelayLogMaxItems = oldRelayLogMaxItems
		vttablet.DefaultVReplicationConfig.RetryDelay = oldRetryDelay
		idleTimeout = oldIdleTimeout
	}()

	// Shorten the deadline for the test. It only needs to comfortably exceed
	// the time a normal, non-stalled transaction takes to apply.
	vplayerProgressDeadline = 2 * time.Second
	// Shorten the time for a required heartbeat recording for the test.
	vreplicationMinimumHeartbeatUpdateInterval = 2
	// So each relay log batch will be a single statement transaction.
	vttablet.DefaultVReplicationConfig.RelayLogMaxItems = 1
	// The filter matches no tables, so the source's row events, including
	// the vplayer's own writes to _vt.vreplication, reach the vplayer as
	// empty transactions. Their position is saved once idleTimeout has
	// passed since the last save, which also resets the heartbeat count.
	// Don't save it during the test, so that the heartbeat recording is
	// the only write to _vt.vreplication that the row locks taken in the
	// heartbeat subtest can block.
	idleTimeout = time.Hour

	// Don't retry the workflow if it goes into the error state.
	vttablet.DefaultVReplicationConfig.RetryDelay = 10 * time.Minute
	vttablet.DefaultVReplicationConfig.MaxTimeToRetryError = 1 * time.Second

	// A channel to communicate across goroutines.
	done := make(chan struct{})
	// Idempotent release of the row locks held by the heartbeat subtest's
	// preFunc connection. postFunc releases them inline and again from a
	// defer in case an assertion aborts the subtest first; the preFunc
	// goroutine only receives once.
	var releaseLocksOnce sync.Once
	releaseLocks := func() { releaseLocksOnce.Do(func() { done <- struct{}{} }) }

	testTimeout := vplayerProgressDeadline * 10

	execStatements(t, []string{
		"create table t1(id bigint, val1 varchar(1000), primary key(id))",
		fmt.Sprintf("create table %s.t1(id bigint, val1 varchar(1000), primary key(id))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table t1",
		fmt.Sprintf("drop table %s.t1", vrepldb),
	})

	filter := &binlogdatapb.Filter{}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}

	testcases := []struct {
		name          string
		input         []string
		output        qh.ExpectationSequencer
		preFunc       func()
		postFunc      func()
		expectQueries bool
	}{
		{
			name: "stall in relay log IO",
			input: []string{
				"set @@session.binlog_format='STATEMENT'",    // As we are using the sleep function in the query to simulate a stall
				"insert into t1(id, val1) values (1, 'aaa')", // This should be the only query that gets replicated
				// This will cause a stall in the vplayer. MySQL evaluates SLEEP()
				// once per affected row, and with STATEMENT format the statement
				// is executed again on the target, so keep the table at a single
				// row and the sleep only as long as needed: it must exceed
				// vplayerProgressDeadline for the stall to be detected, with some
				// margin so a late-firing timer can't miss the still-running query.
				fmt.Sprintf("update t1 set val1 = concat(sleep (%d), val1)", int64(vplayerProgressDeadline.Seconds()+3)),
				// These reach the binlog as soon as the update commits on the
				// source, queue up behind the stalled update on the target, and
				// block the vstreamer's relay log Send right as the target
				// starts applying the update. That starts the stall-detection
				// timer immediately, without depending on the vstreamer's ~1s
				// heartbeat cadence to fill the relay log. They are never
				// applied: the workflow errors out first.
				"insert into t1(id, val1) values (2, 'bbb')",
				"insert into t1(id, val1) values (3, 'ccc')",
			},
			expectQueries: true,
			output: qh.Expect(
				"insert into t1(id, val1) values (1, 'aaa')",
				// This will cause a stall to be detected in the vplayer. This is
				// what we want in the end, our improved error message (which also
				// gets logged).
				fmt.Sprintf("update t1 set val1 = concat(sleep (%d), val1)", int64(vplayerProgressDeadline.Seconds()+3)),
				"/update _vt.vreplication set message=.*progress stalled.*",
			),
			postFunc: func() {
				// The log message is written asynchronously after the stalled
				// workflow transitions to the error state, so poll for it.
				require.EventuallyWithT(t, func(c *assert.CollectT) {
					assert.Contains(c, logs.String(), relayLogIOStalledMsg)
				}, 30*time.Second, 100*time.Millisecond, "expected log message not found")
				execStatements(t, []string{"set @@session.binlog_format='ROW'"})
			},
		},
		{
			name: "stall in heartbeat recording",
			input: []string{
				fmt.Sprintf("set @@session.innodb_lock_wait_timeout=%d", int64(vplayerProgressDeadline.Seconds()+5)),
				"insert into t1(id, val1) values (10, 'mmm'), (11, 'nnn'), (12, 'ooo')",
				"update t1 set val1 = 'yyy' where id = 10",
			},
			preFunc: func() {
				dbc, err := env.Mysqld.GetAllPrivsConnection(t.Context())
				require.NoError(t, err)
				_, err = dbc.ExecuteFetch("begin", 1, false)
				require.NoError(t, err)
				// The row locks held for this will block us from recording the heartbeats.
				_, err = dbc.ExecuteFetch("select * from _vt.vreplication for update", 1000, false)
				require.NoError(t, err)
				go func() {
					defer func() {
						dbc.Close()
					}()
					select {
					case <-done:
					case <-ctx.Done():
					}
				}()
			},
			postFunc: func() {
				// Also release the row locks if the assertions below abort
				// the subtest: teardown deletes from the locked table and
				// would otherwise hang until the test timeout.
				defer releaseLocks()
				// Wait until a heartbeat recording attempt fails on the row
				// locks held by the preFunc connection, rather than sleeping a
				// fixed multiple of the heartbeat interval.
				require.EventuallyWithT(t, func(c *assert.CollectT) {
					assert.Contains(c, logs.String(), failedToRecordHeartbeatMsg)
				}, 30*time.Second, 100*time.Millisecond, "expected log message not found")
				// The vplayer also records the failure in the vreplication
				// record's message column, but that update is blocked by the
				// same row locks and completes only after they are released.
				// Wait for it to flow through globalDBQueries before draining,
				// so it can't instead surface during teardown and fail the
				// expected delete queries.
				releaseLocks()
				timeout := time.After(30 * time.Second)
				for seen := false; !seen; {
					select {
					case got := <-globalDBQueries:
						seen = strings.Contains(got, "update _vt.vreplication set message=")
					case <-timeout:
						require.Fail(t, "vplayer did not record the stall error in the vreplication record's message column")
					}
				}
				drainDBQueries()
			},
		},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			vrcancel, _ := startVReplication(t, bls, "")
			defer vrcancel()
			execStatements(t, tc.input)
			if tc.preFunc != nil {
				tc.preFunc()
			}
			if tc.expectQueries {
				expectNontxQueries(t, tc.output, testTimeout)
			}
			if tc.postFunc != nil {
				tc.postFunc()
			}
			logs.Reset()
		})
	}
}

// slowRowsDBClient takes rowDelay longer to apply each update of a row of table
// stall_large, as a target with many indexes on it does.
type slowRowsDBClient struct {
	*realDBClient
	rowDelay time.Duration
}

func (dbc *slowRowsDBClient) delayRows(query string) error {
	rows := strings.Count(query, "update stall_large set")
	if rows == 0 {
		return nil
	}
	delay := time.Duration(rows) * dbc.rowDelay
	_, err := dbc.conn.ExecuteFetch(fmt.Sprintf("do sleep(%f)", delay.Seconds()), 1, false)
	return err
}

func (dbc *slowRowsDBClient) ExecuteFetch(query string, maxrows int) (*sqltypes.Result, error) {
	if err := dbc.delayRows(query); err != nil {
		return nil, err
	}
	return dbc.realDBClient.ExecuteFetch(query, maxrows)
}

func (dbc *slowRowsDBClient) ExecuteFetchMulti(
	query string, maxrows int,
) ([]*sqltypes.Result, error) {
	if err := dbc.delayRows(query); err != nil {
		return nil, err
	}
	return dbc.realDBClient.ExecuteFetchMulti(query, maxrows)
}

// TestPlayerSlowTransactionCommits checks that the parallel applier gets past a
// source transaction that takes longer than vplayerProgressDeadline to apply,
// while the transactions after it fill the scheduler and the relay log. If a
// worker applied it, each run of the stream would stall, roll it back and start
// it again.
func TestPlayerSlowTransactionCommits(t *testing.T) {
	doNotLogDBQueries = true
	t.Cleanup(func() { doNotLogDBQueries = false })
	defer deleteTablet(addTablet(100))

	config := vttablet.DefaultVReplicationConfig
	savedConfig := *config
	savedDeadline := vplayerProgressDeadline
	savedFactory := playerEngine.dbClientFactoryFiltered
	savedThrottlerClient := playerEngine.throttlerClient
	t.Cleanup(func() {
		*config = savedConfig
		vplayerProgressDeadline = savedDeadline
		playerEngine.dbClientFactoryFiltered = savedFactory
		playerEngine.throttlerClient = savedThrottlerClient
	})
	throttler := &fakeThrottleChecker{}
	playerEngine.throttlerClient = throttler
	allowTimer := time.AfterFunc(0, func() { throttler.deny.Store(false) })
	t.Cleanup(func() { allowTimer.Stop() })
	config.ParallelReplicationWorkers = 4
	config.RetryDelay = time.Millisecond
	// A fetch holds one packet, which holds one row event of about 8KB (the size
	// that MySQL splits them at), or one small transaction.
	config.RelayLogMaxItems = 1
	config.VStreamPacketSize = 2000
	config.RelayLogMaxSize = 2000
	// The start of a run counts towards the deadline too: the relay log fills up
	// while the applier connects its workers and reads the target's foreign keys.
	vplayerProgressDeadline = 2 * time.Second
	// The large transaction's statements must fit in one packet.
	qr, err := env.Mysqld.FetchSuperQuery(t.Context(), "select @@global.max_allowed_packet")
	require.NoError(t, err)
	execStatements(t, []string{"set @@global.max_allowed_packet = 67108864"})
	t.Cleanup(func() {
		execStatements(t, []string{"set @@global.max_allowed_packet = " + qr.Rows[0][0].ToString()})
	})
	const largeTableRows = 1024
	// More than the 20 transactions that the scheduler holds for 4 workers.
	const smallTxns = 40

	// Each transaction takes twice the deadline to apply.
	tests := []struct {
		name     string
		batching bool
		rows     int
		rowDelay time.Duration
		// filteredTable is the table that the transactions before the slow one write
		// to, if any. The filter drops their rows.
		filteredTable string
		// throttledStart is how long the throttler denies the start of each run.
		throttledStart time.Duration
		wantNoStall    bool
		wantFallbacks  int64
	}{
		// The applier applies the transaction as it arrives, and a fetch of it
		// takes a small part of the deadline.
		{name: "large", rows: largeTableRows, rowDelay: 4 * time.Millisecond, wantNoStall: true},
		// The rows are sent with the COMMIT, in one packet. That stalls the run,
		// but the transaction still commits, as it does with the serial applier,
		// so the stream goes on in parallel.
		{name: "large, batching", batching: true, rows: largeTableRows, rowDelay: 4 * time.Millisecond},
		// The transaction is small, so a worker applies it, and only the serial
		// applier gets past it.
		{name: "small", batching: true, rows: 4, rowDelay: time.Second, wantFallbacks: 1},
		// As the applier starts more than idleTimeout late, each run saves the
		// position of its first empty transaction, but not of the ones right after
		// it. If that counted as progress, the runs would only reach the slow
		// transaction one by one, long after this test gives up.
		{
			name: "small, after transactions on a filtered table", batching: true, rows: 4,
			rowDelay: time.Second, filteredTable: "stall_filtered",
			throttledStart: 1500 * time.Millisecond, wantFallbacks: 1,
		},
		// The source sends the table's FIELD event with the first of these
		// transactions in each run, so a worker commits that one.
		{
			name: "small, after transactions with filtered rows", batching: true, rows: 4,
			rowDelay: time.Second, filteredTable: "stall_filtered_rows", wantFallbacks: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			const batchingFlag = vttablet.VReplicationExperimentalFlagVPlayerBatching
			config.ExperimentalFlags &^= batchingFlag
			if tt.batching {
				config.ExperimentalFlags |= batchingFlag
			}
			playerEngine.dbClientFactoryFiltered = func() binlogplayer.DBClient {
				// Each run connects when it starts, and not again later.
				if tt.throttledStart != 0 {
					throttler.deny.Store(true)
					allowTimer.Reset(tt.throttledStart)
				}
				return &slowRowsDBClient{realDBClient: &realDBClient{}, rowDelay: tt.rowDelay}
			}
			t.Cleanup(func() {
				execStatements(t, []string{
					"drop table if exists stall_large, stall_small, stall_filtered, " +
						"stall_filtered_rows",
					fmt.Sprintf("drop table if exists %s.stall_large, %s.stall_small, "+
						"%s.stall_filtered_rows", vrepldb, vrepldb, vrepldb),
				})
			})
			execStatements(t, []string{"create table stall_filtered(id int, primary key(id))"})
			for _, prefix := range []string{"", vrepldb + "."} {
				table := prefix + "stall_large"
				statements := []string{
					"create table " + table + "(id int, v int, pad varchar(100), primary key(id))",
					"create table " + prefix + "stall_small(id int, primary key(id))",
					"create table " + prefix + "stall_filtered_rows(id int, primary key(id))",
					"insert into " + table + " values (1, 0, repeat('a', 100))",
				}
				for rows := 1; rows < largeTableRows; rows *= 2 {
					statements = append(statements,
						fmt.Sprintf("insert into %s select id + %d, v, pad from %s", table, rows, table))
				}
				execStatements(t, statements)
			}
			cancel, id := startVReplication(t, &binlogdatapb.BinlogSource{
				Keyspace: env.KeyspaceName,
				Shard:    env.ShardName,
				Filter: &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{
					{Match: "stall_large"},
					{Match: "stall_small"},
					{Match: "stall_filtered_rows", Filter: "select * from stall_filtered_rows where id > 1000"},
				}},
				OnDdl: binlogdatapb.OnDDLAction_IGNORE,
			}, "")
			defer cancel()

			var statements []string
			if tt.filteredTable != "" {
				for i := range 20 {
					statements = append(statements,
						fmt.Sprintf("insert into %s values (%d)", tt.filteredTable, i))
				}
			}
			statements = append(statements,
				fmt.Sprintf("update stall_large set v = 1 where id <= %d", tt.rows))
			for i := range smallTxns {
				statements = append(statements, fmt.Sprintf("insert into stall_small values (%d)", i))
			}
			execStatements(t, statements)
			query := fmt.Sprintf("select (select count(*) from %s.stall_large where v = 1), "+
				"(select count(*) from %s.stall_small)", vrepldb, vrepldb)
			require.EventuallyWithT(t, func(c *assert.CollectT) {
				qr, err := env.Mysqld.FetchSuperQuery(t.Context(), query)
				require.NoError(c, err)
				assert.Equal(c, strconv.Itoa(tt.rows), qr.Rows[0][0].ToString())
				assert.Equal(c, strconv.Itoa(smallTxns), qr.Rows[0][1].ToString())
			}, 30*time.Second, 50*time.Millisecond, "the slow transaction must commit")

			globalStats.mu.Lock()
			defer globalStats.mu.Unlock()
			errorCounts := globalStats.controllers[int32(id)].blpStats.ErrorCounts.Counts()
			if tt.wantNoStall {
				assert.Zero(t, errorCounts["Stream Error"], "the stream must not stall")
			} else {
				assert.NotZero(t, errorCounts["Stream Error"], "the stream must stall")
			}
			assert.Equal(t, tt.wantFallbacks, errorCounts["ParallelApplyFallback"])
		})
	}
}

func expectJSON(t *testing.T, table string, values [][]string, id int, exec func(ctx context.Context, query string) (*sqltypes.Result, error)) {
	t.Helper()

	var query string
	if len(strings.Split(table, ".")) == 1 {
		query = fmt.Sprintf("select * from %s.%s where id=%d", vrepldb, table, id)
	} else {
		query = fmt.Sprintf("select * from %s where id=%d", table, id)
	}
	qr, err := exec(t.Context(), query)
	require.NoError(t, err)
	require.Lenf(t, qr.Rows, len(values), "row counts don't match: %d, want %d", len(qr.Rows), len(values))
	for i, row := range values {
		require.Len(t, row, len(qr.Rows[i]), "Too few columns, \nrow: %d, \nresult: %d:%v, \nwant: %d:%v", i, len(qr.Rows[i]), qr.Rows[i], len(row), row)
		require.Equal(t, qr.Rows[i][0].ToString(), row[0], "Id mismatch: want %s, got %s", qr.Rows[i][0].ToString(), row[0])
		opts := jsondiff.DefaultConsoleOptions()
		compare, s := jsondiff.Compare(qr.Rows[i][1].Raw(), []byte(row[1]), &opts)
		require.Equal(t, jsondiff.FullMatch, compare, "Diff:\n%s\n", s)
	}
}

func startVReplication(t *testing.T, bls *binlogdatapb.BinlogSource, pos string) (cancelFunc func(), id int) {
	t.Helper()
	// fake workflow type as MoveTables so that we can test with "noblob" binlog row image
	return startVReplicationWithWorkflowType(t, bls, pos, binlogdatapb.VReplicationWorkflowType_MoveTables)
}

func startVReplicationWithWorkflowType(t *testing.T, bls *binlogdatapb.BinlogSource, pos string,
	workflowType binlogdatapb.VReplicationWorkflowType,
) (cancelFunc func(), id int) {
	t.Helper()

	if pos == "" {
		pos = primaryPosition(t)
	}
	query := binlogplayer.CreateVReplication("test", bls, pos, 9223372036854775807, 9223372036854775807, 0, vrepldb, workflowType, 0, false)
	qr, err := playerEngine.Exec(query)
	require.NoError(t, err)
	expectDBClientQueries(t, qh.Expect(
		"/insert into _vt.vreplication",
		"/update _vt.vreplication set message='Picked source tablet.*",
		"/update _vt.vreplication set state='Running'",
	))
	var once sync.Once
	return func() {
		t.Helper()
		once.Do(func() {
			query := fmt.Sprintf("delete from _vt.vreplication where id = %d", qr.InsertID)
			_, err := playerEngine.Exec(query)
			require.NoError(t, err)
			expectDeleteQueries(t)
		})
	}, int(qr.InsertID)
}

func drainDBQueries() {
	for {
		select {
		case <-globalDBQueries:
			continue
		default:
			return
		}
	}
}

// TestPlayerNoStallWhileThrottled exercises the production handoff for
// https://github.com/vitessio/vitess/issues/20922 end to end: a
// throttler-denied vplayer reports its denials (vplayer.lastThrottledNano)
// to the relay log, which defers the stall verdict, so sustained throttling
// must not produce the relay log I/O stall error -- and replication must
// resume normally once the throttler allows it again.
func TestPlayerNoStallWhileThrottled(t *testing.T) {
	defer deleteTablet(addTablet(100))

	// Capture the error log so we can assert the stall message is absent.
	logs := logtest.Capture(t, slog.LevelError)

	oldProgressDeadline := vplayerProgressDeadline
	oldRelayLogMaxItems := vttablet.DefaultVReplicationConfig.RelayLogMaxItems
	oldThrottlerClient := playerEngine.throttlerClient
	defer func() {
		vplayerProgressDeadline = oldProgressDeadline
		vttablet.DefaultVReplicationConfig.RelayLogMaxItems = oldRelayLogMaxItems
		playerEngine.throttlerClient = oldThrottlerClient
		drainDBQueries()
	}()
	// Shorten the stall deadline so that an undeferred stall would fire
	// well within the test's throttled window, but keep a wide margin
	// (100x) over the fake checker's denial pacing: a spurious stall
	// would need a full-process pause longer than the deadline between
	// two denial-timestamp refreshes, which even a resource-starved CI
	// runner should not produce.
	vplayerProgressDeadline = 5 * time.Second
	// Make each relay log batch a single transaction so the relay log
	// fills -- and its Send blocks, starting the stall timer -- as soon as
	// events arrive while the applier is denied.
	vttablet.DefaultVReplicationConfig.RelayLogMaxItems = 1

	// Start with the throttler allowing, so the stream starts up cleanly;
	// the fake's verdict is flipped to denied before any row events flow.
	throttler := &fakeThrottleChecker{}
	playerEngine.throttlerClient = throttler

	execStatements(t, []string{
		"create table t1(id bigint, val1 varchar(128), primary key(id))",
		fmt.Sprintf("create table %s.t1(id bigint, val1 varchar(128), primary key(id))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table t1",
		fmt.Sprintf("drop table %s.t1", vrepldb),
	})

	// Note: TestPlayerStalls uses an empty filter, which in its STATEMENT
	// binlog_format scenarios passes statements through wholesale. Here we
	// replicate default ROW events, which an empty filter would drop, so
	// match the table explicitly.
	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match: "/.*",
		}},
	}
	bls := &binlogdatapb.BinlogSource{
		Keyspace: env.KeyspaceName,
		Shard:    env.ShardName,
		Filter:   filter,
		OnDdl:    binlogdatapb.OnDDLAction_IGNORE,
	}
	// Create the stream via the engine directly rather than through
	// startVReplication: this test makes no assertions on the shared
	// globalDBQueries channel -- the throttled window produces a
	// nondeterministic mix of time_throttled/heartbeat updates -- so
	// teardown must not expect a consumed channel either. The final
	// deferred drain leaves the channel empty for subsequent tests.
	defer drainDBQueries()
	query := binlogplayer.CreateVReplication("test", bls, primaryPosition(t), 9223372036854775807, 9223372036854775807, 0, vrepldb, binlogdatapb.VReplicationWorkflowType_MoveTables, 0, false)
	qr, err := playerEngine.Exec(query)
	require.NoError(t, err)
	defer func() {
		_, err := playerEngine.Exec(fmt.Sprintf("delete from _vt.vreplication where id = %d", qr.InsertID))
		require.NoError(t, err)
	}()

	// Deny all throttler checks from here on: the vplayer stops draining
	// the relay log, so the row events below fill it and block the
	// vstreamer's Send, which starts the stall timer.
	throttler.deny.Store(true)
	execStatements(t, []string{
		"insert into t1(id, val1) values (1, 'aaa')",
		"insert into t1(id, val1) values (2, 'bbb')",
		"insert into t1(id, val1) values (3, 'ccc')",
	})

	// Wait out several stall deadlines' worth of denied time: without the
	// denial handoff to the relay log, the stall fires within
	// vplayerProgressDeadline and errors the stream.
	time.Sleep(3 * vplayerProgressDeadline)
	require.NotContains(t, logs.String(), relayLogIOStalledMsg,
		"the stall detector fired while the vplayer was throttled")

	dbc := playerEngine.dbClientFactoryFiltered()
	require.NoError(t, dbc.Connect())
	defer dbc.Close()
	waitForQueryResult(t, dbc, fmt.Sprintf("select state from _vt.vreplication where id = %d", qr.InsertID), "Running")

	// Once the throttler allows again, the stream must drain the relay log
	// and apply the queued rows: it was healthy all along. Use a generous
	// CI-safe window: the backlog drains one single-item batch at a time
	// with RelayLogMaxItems=1.
	throttler.deny.Store(false)
	countQuery := fmt.Sprintf("select count(*) from %s.t1", vrepldb)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		res, err := dbc.ExecuteFetch(countQuery, 1)
		require.NoError(c, err)
		require.Len(c, res.Rows, 1)
		assert.Equal(c, "3", res.Rows[0][0].ToString())
	}, 30*time.Second, 100*time.Millisecond, "the queued rows were not applied after the throttler allowed again")
	require.NotContains(t, logs.String(), relayLogIOStalledMsg)
}
