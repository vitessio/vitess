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
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/binlog"
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/sqltypes"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	vttablet "vitess.io/vitess/go/vt/vttablet/common"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/throttlerapp"
)

// TestRawPartialJSON checks that VReplicationExperimentalFlagRawPartialJSON
// makes a PARTIAL_JSON update arrive as the binary diff MySQL logged, and
// that without it the update still arrives as an SQL expression.
func TestRawPartialJSON(t *testing.T) {
	execStatements(t, []string{
		"create table rpj(id int primary key, j json)",
		`insert into rpj values (1, '{"a": 1, "b": [1, 2]}')`,
	})
	t.Cleanup(func() { execStatements(t, []string{"drop table rpj"}) })
	engine.se.Reload(context.Background())

	start, err := replication.DecodePosition(primaryPosition(t))
	require.NoError(t, err)
	execStatements(t, []string{
		"set @@session.binlog_row_value_options = 'PARTIAL_JSON'",
		`update rpj set j = json_replace(j, '$.a', 2) where id = 1`,
		"set @@session.binlog_row_value_options = ''",
	})

	update := func(t *testing.T, flags int64) (*binlogdatapb.RowChange, []*querypb.Field) {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		var fields []*querypb.Field
		var rc *binlogdatapb.RowChange
		filter := &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: "rpj", Filter: "select * from rpj"}}}
		options := &binlogdatapb.VStreamOptions{ConfigOverrides: map[string]string{
			"vreplication-experimental-flags": strconv.FormatInt(flags, 10),
		}}
		_ = engine.StreamInProcess(ctx, start, filter, throttlerapp.VStreamerName,
			func(evs []*binlogdatapb.VEvent, _ GTIDPositions) error {
				for _, ev := range evs {
					switch ev.Type {
					case binlogdatapb.VEventType_FIELD:
						fields = ev.FieldEvent.Fields
					case binlogdatapb.VEventType_ROW:
						rc = ev.RowEvent.RowChanges[0]
						cancel()
					}
				}
				return nil
			}, options)
		require.NotNil(t, rc, "no row change")
		return rc, fields
	}

	defaults := vttablet.GetDefaultVReplicationConfig().ExperimentalFlags
	t.Run("raw", func(t *testing.T) {
		rc, fields := update(t, defaults|vttablet.VReplicationExperimentalFlagRawPartialJSON)
		require.NotNil(t, rc.JsonPartialValues)
		after := sqltypes.MakeRowTrusted(fields, rc.After)
		diffs, null, err := binlog.DecodeBinaryJSONDiff(after[1].Raw())
		require.NoError(t, err)
		require.False(t, null)
		require.Len(t, diffs, 1)
		assert.Equal(t, binlog.JSONDiffReplace, diffs[0].Op)
		assert.Equal(t, "$.a", string(diffs[0].Path))
		assert.Equal(t, "2", string(diffs[0].Value.MarshalTo(nil)))
	})
	t.Run("sql", func(t *testing.T) {
		rc, fields := update(t, defaults)
		require.NotNil(t, rc.JsonPartialValues)
		after := sqltypes.MakeRowTrusted(fields, rc.After)
		assert.Equal(t, "JSON_REPLACE(%s, _utf8mb4'$.a', CAST(2 as JSON))", after[1].ToString())
	})
}
