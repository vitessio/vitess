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

package vreplication

import (
	"expvar"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/vt/binlog/binlogplayer"
	"vitess.io/vitess/go/vt/dbconfigs"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	qh "vitess.io/vitess/go/vt/vttablet/tabletmanager/vreplication/queryhistory"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/tabletenv"
)

func TestExternalConnectorCopy(t *testing.T) {
	execStatements(t, []string{
		"create table tab1(id int, val varbinary(128), primary key(id))",
		fmt.Sprintf("create table %s.tab1(id int, val varbinary(128), primary key(id))", vrepldb),
		"insert into tab1 values(1, 'a'), (2, 'b')",

		"create table tab2(id int, val varbinary(128), primary key(id))",
		fmt.Sprintf("create table %s.tab2(id int, val varbinary(128), primary key(id))", vrepldb),
		"insert into tab2 values(1, 'a'), (2, 'b')",

		"create table tab3(id int, val varbinary(128), primary key(id))",
		fmt.Sprintf("create table %s.tab3(id int, val varbinary(128), primary key(id))", vrepldb),
		"insert into tab3 values(1, 'a'), (2, 'b')",
	})
	defer execStatements(t, []string{
		"drop table tab1",
		fmt.Sprintf("drop table %s.tab1", vrepldb),
		"drop table tab2",
		fmt.Sprintf("drop table %s.tab2", vrepldb),
		"drop table tab3",
		fmt.Sprintf("drop table %s.tab3", vrepldb),
	})

	filter1 := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "tab1",
			Filter: "",
		}},
	}
	bls1 := &binlogdatapb.BinlogSource{
		ExternalMysql: "exta",
		Filter:        filter1,
	}
	cancel1 := startExternalVReplication(t, bls1, "")

	expectDBClientAndVreplicationQueries(t, []string{
		"begin",
		"insert into tab1(id,val) values (1,_binary'a'), (2,_binary'b')",
		"/insert into _vt.copy_state",
		"commit",
		"/delete cs, pca from _vt.copy_state as cs left join _vt.post_copy_action as pca on cs.vrepl_id=pca.vrepl_id and cs.table_name=pca.table_name",
		"/update _vt.vreplication set state='Running'",
	}, "")
	execStatements(t, []string{"insert into tab1 values(3, 'c')"})
	expectDBClientQueries(t, qh.Expect(
		"begin",
		"insert into tab1(id,val) values (3,_binary'c')",
		"/update _vt.vreplication set pos=",
		"commit",
	))
	// Cancel immediately so we don't deal with spurious updates.
	cancel1()

	// Check that only one connector was created.
	assert.Len(t, playerEngine.ec.connectors, 1)
	filter2 := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "tab2",
			Filter: "",
		}},
	}
	bls2 := &binlogdatapb.BinlogSource{
		ExternalMysql: "exta",
		Filter:        filter2,
	}
	cancel2 := startExternalVReplication(t, bls2, "")

	expectDBClientAndVreplicationQueries(t, []string{
		"begin",
		"insert into tab2(id,val) values (1,_binary'a'), (2,_binary'b')",
		"/insert into _vt.copy_state",
		"commit",
		"/delete cs, pca from _vt.copy_state as cs left join _vt.post_copy_action as pca on cs.vrepl_id=pca.vrepl_id and cs.table_name=pca.table_name",
		"/update _vt.vreplication set state='Running'",
	}, "")
	cancel2()

	// Check that only one connector was created.
	assert.Len(t, playerEngine.ec.connectors, 1)

	filter3 := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "tab3",
			Filter: "",
		}},
	}
	bls3 := &binlogdatapb.BinlogSource{
		ExternalMysql: "extb",
		Filter:        filter3,
	}
	cancel3 := startExternalVReplication(t, bls3, "")

	expectDBClientAndVreplicationQueries(t, []string{
		"begin",
		"insert into tab3(id,val) values (1,_binary'a'), (2,_binary'b')",
		"/insert into _vt.copy_state",
		"commit",
		"/delete cs, pca from _vt.copy_state as cs left join _vt.post_copy_action as pca on cs.vrepl_id=pca.vrepl_id and cs.table_name=pca.table_name",
		"/update _vt.vreplication set state='Running'",
	}, "")
	cancel3()

	// Check that there now two connectors.
	assert.Len(t, playerEngine.ec.connectors, 2)
}

func TestExternalConnectorPlay(t *testing.T) {
	execStatements(t, []string{
		"create table tab1(id int, val varbinary(128), primary key(id))",
		fmt.Sprintf("create table %s.tab1(id int, val varbinary(128), primary key(id))", vrepldb),
	})
	defer execStatements(t, []string{
		"drop table tab1",
		fmt.Sprintf("drop table %s.tab1", vrepldb),
	})

	filter1 := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "tab1",
			Filter: "",
		}},
	}
	bls1 := &binlogdatapb.BinlogSource{
		ExternalMysql: "exta",
		Filter:        filter1,
	}
	pos := primaryPosition(t)
	cancel1 := startExternalVReplication(t, bls1, pos)
	defer cancel1()

	execStatements(t, []string{
		"insert into tab1 values(1, 'a'), (2, 'b')",
	})

	expectDBClientAndVreplicationQueries(t, []string{
		"begin",
		"insert into tab1(id,val) values (1,_binary'a'), (2,_binary'b')",
		"/update _vt.vreplication set pos=",
		"commit",
	}, pos)
}

func externalConnectorGauge(t *testing.T, name, connector string) int64 {
	t.Helper()
	gauges, ok := expvar.Get(name).(*stats.GaugesFuncWithMultiLabels)
	require.Truef(t, ok, "gauge %q should be exported as a multi-label gauge", name)
	value, ok := gauges.Counts()[connector]
	require.Truef(t, ok, "gauge %q should have a value for connector %q", name, connector)
	return value
}

// TestExternalConnectorConfigPropagation verifies that an external MySQL
// connector inherits the parent tablet's schema reload and RowStreamer
// settings, that the schema and vstreamer engines it constructs expose those
// settings, and that runtime RowStreamer limit updates reach the vstreamer
// engine without recreating the connector.
func TestExternalConnectorConfigPropagation(t *testing.T) {
	parentConfig := tabletenv.NewDefaultConfig()
	parentConfig.SchemaReloadInterval = 5 * time.Minute
	parentConfig.SchemaChangeReloadTimeout = 10 * time.Second
	parentConfig.RowStreamer.MaxInnoDBTrxHistLen = 123
	parentConfig.RowStreamer.MaxMySQLReplLagSecs = 456
	parentConfig.TrackSchemaVersions = true

	dbConfig := env.Dbcfgs
	parentConfig.ExternalConnections = map[string]*dbconfigs.DBConfigs{
		"external_config_prop": dbConfig,
	}

	// Create the engine using the parent tablet configuration.
	vre := NewEngine(env.TabletEnv.Environment(), parentConfig, nil, "", nil, nil)
	t.Cleanup(vre.ec.Close)

	// verify that Get() propagates the relevant tablet configuration into the connector's env
	conn, err := vre.ec.Get("external_config_prop")
	require.NoError(t, err)
	require.NotNil(t, conn)
	config := conn.env.Config()

	// external database configuration must be preserved
	assert.Same(t, dbConfig, config.DB)

	// verify that the relevant tablet configuration is propagated.
	assert.Equal(t, parentConfig.SchemaReloadInterval, config.SchemaReloadInterval)
	assert.Equal(t, parentConfig.SchemaChangeReloadTimeout, config.SchemaChangeReloadTimeout)
	assert.Equal(t, parentConfig.RowStreamer, config.RowStreamer)

	// Verify that the engines constructed with the connector's env also read
	// the propagated settings, not just conn.env.Config().
	assert.Equal(t, parentConfig.SchemaReloadInterval.Nanoseconds(), externalConnectorGauge(t, "SchemaReloadTime", "external_config_prop"))
	assert.Equal(t, int64(123), externalConnectorGauge(t, "RowStreamerMaxInnoDBTrxHistLen", "external_config_prop"))
	assert.Equal(t, int64(456), externalConnectorGauge(t, "RowStreamerMaxMySQLReplLagSecs", "external_config_prop"))

	// TrackSchemaVersions must retain its default value because external
	// MySQL databases do not necessarily have Vitess schema-version tables
	defaultConfig := tabletenv.NewDefaultConfig()
	assert.Equal(t, defaultConfig.TrackSchemaVersions, config.TrackSchemaVersions)

	// Verify that updates to the parent RowStreamer configuration
	// are visible through an already created external connector
	// while preserving the external DB configuration.
	parentConfig.RowStreamer.MaxInnoDBTrxHistLen = 789
	parentConfig.RowStreamer.MaxMySQLReplLagSecs = 987

	updatedConfig := conn.env.Config()
	assert.Same(t, dbConfig, updatedConfig.DB)
	assert.Equal(t, int64(789), updatedConfig.RowStreamer.MaxInnoDBTrxHistLen)
	assert.Equal(t, int64(987), updatedConfig.RowStreamer.MaxMySQLReplLagSecs)

	// The vstreamer engine's gauges must reflect the same live updates.
	assert.Equal(t, int64(789), externalConnectorGauge(t, "RowStreamerMaxInnoDBTrxHistLen", "external_config_prop"))
	assert.Equal(t, int64(987), externalConnectorGauge(t, "RowStreamerMaxMySQLReplLagSecs", "external_config_prop"))

	_, err = vre.ec.Get("missing")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "external mysqlConnector missing not found")
}

func expectDBClientAndVreplicationQueries(t *testing.T, queries []string, pos string) {
	t.Helper()
	vrepQueries := getExpectedVreplicationQueries(t, pos)
	expectedQueries := append(vrepQueries, queries...)
	expectDBClientQueries(t, qh.Expect(expectedQueries[0], expectedQueries[1:]...))
}

func getExpectedVreplicationQueries(t *testing.T, pos string) []string {
	if pos == "" {
		return []string{
			"/insert into _vt.vreplication",
			"begin",
			"/insert into _vt.copy_state",
			"/update _vt.vreplication set state='Copying'",
			"commit",
			"/update _vt.vreplication set pos=",
		}
	}
	return []string{
		"/insert into _vt.vreplication",
		"/update _vt.vreplication set state='Running'",
	}
}

func startExternalVReplication(t *testing.T, bls *binlogdatapb.BinlogSource, pos string) (cancelr func()) {
	query := binlogplayer.CreateVReplication("test", bls, pos, 9223372036854775807, 9223372036854775807, 0, vrepldb, 0, 0, false)
	qr, err := playerEngine.Exec(query)
	require.NoError(t, err)
	return func() {
		t.Helper()
		query := fmt.Sprintf("delete from _vt.vreplication where id = %d", qr.InsertID)
		_, err := playerEngine.Exec(query)
		require.NoError(t, err)
		expectDeleteQueries(t)
	}
}
