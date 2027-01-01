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

package vdiff

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/binlog/binlogplayer"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
)

// recordingDBClient records the statements sent through ExecuteFetch and
// answers each with an empty result.
type recordingDBClient struct {
	binlogplayer.DBClient
	queries []string
}

func (dc *recordingDBClient) ExecuteFetch(query string, maxrows int) (*sqltypes.Result, error) {
	dc.queries = append(dc.queries, query)
	return &sqltypes.Result{}, nil
}

// persistedLastError returns the value that the given _vt.vdiff state UPDATE
// stores in last_error, applying the statement's left(..., 1024) as MySQL does
// for the varbinary column.
func persistedLastError(t *testing.T, query string) string {
	stmt, err := sqlparser.NewTestParser().Parse(query)
	require.NoError(t, err)
	upd, ok := stmt.(*sqlparser.Update)
	require.True(t, ok, "not an UPDATE: %s", query)
	for _, ue := range upd.Exprs {
		if !ue.Name.Name.EqualString("last_error") {
			continue
		}
		var value *string
		_ = sqlparser.Walk(func(node sqlparser.SQLNode) (bool, error) {
			if lit, ok := node.(*sqlparser.Literal); ok && lit.Type == sqlparser.StrVal && value == nil {
				value = &lit.Val
			}
			return true, nil
		}, ue.Expr)
		require.NotNil(t, value, "no string literal in last_error expression: %s", sqlparser.String(ue.Expr))
		require.Contains(t, sqlparser.String(ue.Expr), fmt.Sprintf(", %d)", maxLastErrorLen))
		if len(*value) > maxLastErrorLen {
			return (*value)[:maxLastErrorLen]
		}
		return *value
	}
	require.FailNow(t, "no last_error assignment", query)
	return ""
}

// TestUpdateStateKeepsErrnoOfLongError verifies that an error whose text is
// longer than the last_error column keeps its MySQL errno, and the start of its
// text, once persisted and rebuilt the way retryVDiffs rebuilds it, also when
// the errno is followed by a long query echo. Without that, the rebuilt error is
// ERUnknownError, which counts as ephemeral, and the engine restarts the vdiff,
// stopping and restarting the target workflow, every 30 seconds.
func TestUpdateStateKeepsErrnoOfLongError(t *testing.T) {
	var uuids []string
	for i := range 40 {
		uuids = append(uuids, fmt.Sprintf("%08x-22b6-11ed-b765-0a43f95f28a3:1-123456789", i))
	}
	tablet := &topodatapb.Tablet{Alias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 100}}
	_, snapshotErr := decodeSnapshotPosition("MySQL56/"+strings.Join(uuids, ",")+",bogus", tablet)
	require.Error(t, snapshotErr)

	columns := make([]string, 100)
	for i := range columns {
		columns[i] = fmt.Sprintf("column_with_a_long_name_%d", i)
	}
	filterErr := sqlerror.NewSQLError(sqlerror.ERNotSupportedYet, sqlerror.SSClientError,
		"vdiff does not support this filter: select "+strings.Join(columns, ", ")+" from t1")

	// A MySQL error from a statement the vdiff ran echoes the statement after
	// its errno. Its message is longer than the head of the text that a middle
	// truncation keeps, so the errno sits where that truncation cuts.
	echoErr := sqlerror.NewSQLError(sqlerror.ERDupEntry, sqlerror.SSConstraintViolation,
		"Duplicate entry '"+strings.Repeat("k", 560)+"' for key 't1.PRIMARY'")
	echoErr.Query = "insert into t1 values ('" + strings.Repeat("v", 2048) + "')"
	wrappedEchoErr := vterrors.Wrapf(echoErr, "failed to save diff report for table %s", "t1")

	for _, tc := range []struct {
		name string
		err  error
	}{
		{"unparsable snapshot position", snapshotErr},
		{"unsupported filter", filterErr},
		{"query echo after a long message", echoErr},
		{"wrapped query echo after a long message", wrappedEchoErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Greater(t, len(tc.err.Error()), maxLastErrorLen, "the error must not fit in last_error")
			require.False(t, sqlerror.IsEphemeralError(sqlerror.NewSQLErrorFromError(tc.err)))

			dbClient := &recordingDBClient{}
			ct := &controller{id: 1, vde: &Engine{ctx: t.Context(), dbName: vdiffDBName}}
			require.NoError(t, ct.updateState(dbClient, ErrorState, tc.err))
			require.NotEmpty(t, dbClient.queries)

			persisted := persistedLastError(t, dbClient.queries[0])
			rebuilt := sqlerror.NewSQLErrorFromError(errors.New(persisted))
			require.False(t, sqlerror.IsEphemeralError(rebuilt),
				"the persisted error must keep its errno so the engine does not auto-retry it: %q", persisted)
			require.True(t, strings.HasPrefix(persisted, tc.err.Error()[:64]),
				"the persisted error must keep the start of the text: %q", persisted)
		})
	}

	t.Run("short error is stored as is", func(t *testing.T) {
		dbClient := &recordingDBClient{}
		ct := &controller{id: 1, vde: &Engine{ctx: t.Context(), dbName: vdiffDBName}}
		shortErr := errors.New("short error")
		require.NoError(t, ct.updateState(dbClient, ErrorState, shortErr))
		require.NotEmpty(t, dbClient.queries)
		require.Equal(t, shortErr.Error(), persistedLastError(t, dbClient.queries[0]))
	})
}
