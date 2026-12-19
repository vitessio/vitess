/*
Copyright 2025 The Vitess Authors.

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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/prototext"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/vt/binlog/binlogplayer"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/engine"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/schema"

	querypb "vitess.io/vitess/go/vt/proto/query"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
)

type (
	// erroringPrimitive is an engine.Primitive for testing that streams the
	// given results and then fails with err, simulating a mid-stream error.
	erroringPrimitive struct {
		engine.Primitive
		results []*sqltypes.Result
		err     error
	}
)

func (p *erroringPrimitive) TryStreamExecute(ctx context.Context, vcursor engine.VCursor, bindVars map[string]*querypb.BindVariable, wantfields bool, callback func(*sqltypes.Result) error) error {
	for _, r := range p.results {
		if err := callback(r); err != nil {
			return err
		}
	}
	return p.err
}

func TestUpdateTableProgress(t *testing.T) {
	wd := &workflowDiffer{
		ct: &controller{
			id:                 1,
			TableDiffRowCounts: stats.NewCountersWithSingleLabel("", "", "Rows"),
		},
		opts: &tabletmanagerdatapb.VDiffOptions{
			CoreOptions: &tabletmanagerdatapb.VDiffCoreOptions{
				MaxDiffSeconds: 100,
			},
		},
	}
	table := &tabletmanagerdatapb.TableDefinition{
		Name: "test",
	}
	dr := &DiffReport{
		TableName:     table.Name,
		ProcessedRows: 1e9,
	}
	queryTemplate := `update _vt.vdiff_table set rows_compared = 1000000000, lastpk = '%s', report = '{"TableName":"test","ProcessedRows":1000000000,"MatchingRows":0,"MismatchedRows":0,"ExtraRowsSource":0,"ExtraRowsTarget":0}' where vdiff_id = 1 and table_name = 'test'`

	testCases := []struct {
		name           string
		fields         []*querypb.Field
		pkCols         []int
		sourcePkCols   []int
		lastRow        []sqltypes.Value
		expectedLastPK string
		wantErr        bool
	}{
		{
			name: "identical PKs",
			fields: []*querypb.Field{
				{
					Name: "a", Type: sqltypes.Int64,
				},
				{
					Name: "b", Type: sqltypes.Int64,
				},
			},
			pkCols:         []int{0, 1},
			sourcePkCols:   []int{0, 1},
			lastRow:        []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.NewInt64(2)},
			expectedLastPK: `target:{fields:{name:"a" type:INT64} fields:{name:"b" type:INT64} rows:{lengths:1 lengths:1 values:"12"}}`,
		},
		{
			name: "more PK cols on target",
			fields: []*querypb.Field{
				{
					Name: "a", Type: sqltypes.Int64,
				},
				{
					Name: "b", Type: sqltypes.Int64,
				},
			},
			pkCols:         []int{0, 1},
			sourcePkCols:   []int{0},
			lastRow:        []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.NewInt64(2)},
			expectedLastPK: `target:{fields:{name:"a" type:INT64} fields:{name:"b" type:INT64} rows:{lengths:1 lengths:1 values:"12"}} source:{fields:{name:"a" type:INT64} rows:{lengths:1 values:"1"}}`,
		},
		{
			name: "more PK cols on source",
			fields: []*querypb.Field{
				{
					Name: "a", Type: sqltypes.Int64,
				},
				{
					Name: "b", Type: sqltypes.Int64,
				},
			},
			pkCols:         []int{0},
			sourcePkCols:   []int{0, 1},
			lastRow:        []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.NewInt64(2)},
			expectedLastPK: `target:{fields:{name:"a" type:INT64} rows:{lengths:1 values:"1"}} source:{fields:{name:"a" type:INT64} fields:{name:"b" type:INT64} rows:{lengths:1 lengths:1 values:"12"}}`,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			dbc := binlogplayer.NewMockDBClient(t)
			dbc.ExpectRequest(fmt.Sprintf(queryTemplate, tc.expectedLastPK), &sqltypes.Result{}, nil)
			// compareCols maps each SELECT position to its column name, as
			// buildTablePlan populates it in production.
			compareCols := make([]compareColInfo, len(tc.fields))
			for i, f := range tc.fields {
				compareCols[i] = compareColInfo{colIndex: i, colName: f.Name}
			}
			td := &tableDiffer{
				wd:    wd,
				table: table,
				tablePlan: &tablePlan{
					pkCols:       tc.pkCols,
					sourcePkCols: tc.sourcePkCols,
					compareCols:  compareCols,
					table: &tabletmanagerdatapb.TableDefinition{
						Fields: tc.fields,
					},
				},
			}
			if err := td.updateTableProgress(dbc, dr, tc.lastRow); (err != nil) != tc.wantErr {
				require.FailNowf(t, "tableDiffer.updateTableProgress() error =", "%v, wantErr %v",
					err, tc.wantErr)
			}
		})
	}
}

var drainTestFields = sqltypes.MakeTestFields("c1|c2", "int64|varchar")

func drainTestRow(id int64, val string) []sqltypes.Value {
	return []sqltypes.Value{sqltypes.NewInt64(id), sqltypes.NewVarChar(val)}
}

// newDrainTestDiffer builds a minimal tableDiffer, backed by the given mock
// db client and source/target row streams, that can execute diff().
func newDrainTestDiffer(dbc binlogplayer.DBClient, source, target engine.Primitive) *tableDiffer {
	ct := &controller{
		id:                    1,
		uuid:                  "62b5b1de-561b-4b3b-a138-2be9d0f46f78",
		vde:                   &Engine{parser: sqlparser.NewTestParser()},
		done:                  make(chan struct{}),
		dbClientFactory:       func() binlogplayer.DBClient { return dbc },
		TableDiffRowCounts:    stats.NewCountersWithSingleLabel("", "", "Rows"),
		TableDiffPhaseTimings: stats.NewTimings("", "", ""),
	}
	wd := &workflowDiffer{
		ct:           ct,
		collationEnv: collations.MySQL8(),
		opts: &tabletmanagerdatapb.VDiffOptions{
			CoreOptions:   &tabletmanagerdatapb.VDiffCoreOptions{},
			ReportOptions: &tabletmanagerdatapb.VDiffReportOptions{},
		},
	}
	table := &tabletmanagerdatapb.TableDefinition{
		Name:   "t1",
		Fields: drainTestFields,
	}
	return &tableDiffer{
		wd:    wd,
		table: table,
		tablePlan: &tablePlan{
			table:        table,
			sourceQuery:  "select c1, c2 from t1",
			targetQuery:  "select c1, c2 from t1",
			pkCols:       []int{0},
			sourcePkCols: []int{0},
			selectPks:    []int{0},
			comparePKs: []compareColInfo{
				{colIndex: 0, isPK: true, colName: "c1"},
			},
			compareCols: []compareColInfo{
				{colIndex: 0, isPK: true, colName: "c1"},
				{colIndex: 1, isPK: false, colName: "c2"},
			},
		},
		sourcePrimitive: source,
		targetPrimitive: target,
	}
}

// TestDiffDrainedRowSampling tests that when one side's rows are exhausted
// first, the remaining rows drained from the other side are each saved as an
// extra-row sample (up to max-extra-rows-to-compare) so that
// reconcileExtraRows can later match them against the extra rows found on the
// exhausted side. Previously only the first drained row was given a sample,
// so any remaining drained rows could never be reconciled and were falsely
// reported as extra rows even when the data matched.
func TestDiffDrainedRowSampling(t *testing.T) {
	fields := drainTestFields
	makeRow := drainTestRow
	// Both sides contain the same four rows, but the streams disagree on
	// the order (e.g. because of differing PK collations between the source
	// and target): rows 3 and 4 arrive first on one side, so rows 1 and 2
	// are drained from it after the other side is exhausted.
	inOrderRows := [][]sqltypes.Value{makeRow(1, "a"), makeRow(2, "b"), makeRow(3, "c"), makeRow(4, "d")}
	outOfOrderRows := [][]sqltypes.Value{makeRow(3, "c"), makeRow(4, "d"), makeRow(1, "a"), makeRow(2, "b")}

	testCases := []struct {
		name                  string
		sourceRows            [][]sqltypes.Value
		targetRows            [][]sqltypes.Value
		maxExtraRowsToCompare int64
		wantExtraRowsSource   int64
		wantExtraRowsTarget   int64
		wantSourceSamples     int
		wantTargetSamples     int
		// Wanted values after reconciling the extra rows.
		wantReconciledExtraRowsSource int64
		wantReconciledExtraRowsTarget int64
		wantReconciledMatchingRows    int64
	}{
		{
			name:                          "drain target rows",
			sourceRows:                    inOrderRows,
			targetRows:                    outOfOrderRows,
			maxExtraRowsToCompare:         1000,
			wantExtraRowsSource:           2,
			wantExtraRowsTarget:           2,
			wantSourceSamples:             2,
			wantTargetSamples:             2,
			wantReconciledExtraRowsSource: 0,
			wantReconciledExtraRowsTarget: 0,
			wantReconciledMatchingRows:    4,
		},
		{
			name:                          "drain source rows",
			sourceRows:                    outOfOrderRows,
			targetRows:                    inOrderRows,
			maxExtraRowsToCompare:         1000,
			wantExtraRowsSource:           2,
			wantExtraRowsTarget:           2,
			wantSourceSamples:             2,
			wantTargetSamples:             2,
			wantReconciledExtraRowsSource: 0,
			wantReconciledExtraRowsTarget: 0,
			wantReconciledMatchingRows:    4,
		},
		{
			name:                  "drained samples capped by max-extra-rows-to-compare",
			sourceRows:            inOrderRows,
			targetRows:            outOfOrderRows,
			maxExtraRowsToCompare: 1,
			wantExtraRowsSource:   2,
			wantExtraRowsTarget:   2,
			wantSourceSamples:     1,
			wantTargetSamples:     1,
			// Only the first extra row on each side has a sample, so only
			// that pair can be reconciled.
			wantReconciledExtraRowsSource: 1,
			wantReconciledExtraRowsTarget: 1,
			wantReconciledMatchingRows:    3,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			dbc := binlogplayer.NewMockDBClient(t)
			td := newDrainTestDiffer(dbc,
				engine.NewRowsPrimitive(tc.sourceRows, fields),
				engine.NewRowsPrimitive(tc.targetRows, fields),
			)
			wd := td.wd

			stateQuery, err := sqlparser.ParseAndBind(sqlGetVDiffTable,
				sqltypes.Int64BindVariable(td.wd.ct.id),
				sqltypes.StringBindVariable(td.table.Name),
			)
			require.NoError(t, err)
			dbc.ExpectRequest(stateQuery, sqltypes.MakeTestResult(sqltypes.MakeTestFields(
				"lastpk|mismatch|report",
				"varbinary|int64|varbinary",
			), "|0|{}"), nil)
			dbc.ExpectRequestRE("update _vt.vdiff_table set rows_compared = .*", &sqltypes.Result{}, nil)

			coreOpts := &tabletmanagerdatapb.VDiffCoreOptions{
				MaxRows:               100,
				MaxExtraRowsToCompare: tc.maxExtraRowsToCompare,
			}
			reportOpts := &tabletmanagerdatapb.VDiffReportOptions{
				MaxSampleRows: 10,
			}
			dr, err := td.diff(t.Context(), coreOpts, reportOpts, nil)
			require.NoError(t, err)
			require.Equal(t, int64(6), dr.ProcessedRows)
			require.Equal(t, int64(2), dr.MatchingRows)
			require.Equal(t, int64(0), dr.MismatchedRows)
			require.Equal(t, tc.wantExtraRowsSource, dr.ExtraRowsSource)
			require.Equal(t, tc.wantExtraRowsTarget, dr.ExtraRowsTarget)
			require.Len(t, dr.ExtraRowsSourceDiffs, tc.wantSourceSamples)
			require.Len(t, dr.ExtraRowsTargetDiffs, tc.wantTargetSamples)

			require.NoError(t, wd.doReconcileExtraRows(dr, tc.maxExtraRowsToCompare, reportOpts.MaxSampleRows))
			require.Equal(t, tc.wantReconciledExtraRowsSource, dr.ExtraRowsSource)
			require.Equal(t, tc.wantReconciledExtraRowsTarget, dr.ExtraRowsTarget)
			require.Equal(t, tc.wantReconciledMatchingRows, dr.MatchingRows)
			require.Equal(t, int64(6), dr.ProcessedRows)
			require.Equal(t, int64(0), dr.MismatchedRows)
		})
	}
}

// TestGenRowDiffMarksLosslessValues tests that a row sample is affirmatively
// marked lossless only when it contains complete values: a sample whose values
// were actually truncated (per row-diff-column-truncate-at) is not, since only
// lossless samples take part in extra-row reconciliation.
func TestGenRowDiffMarksLosslessValues(t *testing.T) {
	td := newDrainTestDiffer(binlogplayer.NewMockDBClient(t),
		engine.NewRowsPrimitive(nil, drainTestFields),
		engine.NewRowsPrimitive(nil, drainTestFields),
	)
	reportOpts := &tabletmanagerdatapb.VDiffReportOptions{
		MaxSampleRows:           10,
		RowDiffColumnTruncateAt: 8,
	}

	longValue := "this value is definitely long enough to get truncated"
	rd, err := td.genRowDiff(td.tablePlan.sourceQuery, drainTestRow(1, longValue), reportOpts)
	require.NoError(t, err)
	require.False(t, rd.LosslessValues)
	require.Equal(t, longValue[:8]+truncatedNotation, rd.Row["c2"])

	rd, err = td.genRowDiff(td.tablePlan.sourceQuery, drainTestRow(1, "short"), reportOpts)
	require.NoError(t, err)
	require.True(t, rd.LosslessValues)
	require.Equal(t, "short", rd.Row["c2"])

	// A PK-only sample omits the non-PK columns and is not lossless...
	onlyPksOpts := &tabletmanagerdatapb.VDiffReportOptions{
		MaxSampleRows: 10,
		OnlyPks:       true,
	}
	rd, err = td.genRowDiff(td.tablePlan.sourceQuery, drainTestRow(1, "short"), onlyPksOpts)
	require.NoError(t, err)
	require.False(t, rd.LosslessValues)
	require.Equal(t, map[string]string{"c1": "1"}, rd.Row)

	// ...unless the PK columns cover the entire projection.
	td.tablePlan.selectPks = []int{0, 1}
	rd, err = td.genRowDiff(td.tablePlan.sourceQuery, drainTestRow(1, "short"), onlyPksOpts)
	require.NoError(t, err)
	require.True(t, rd.LosslessValues)
	require.Equal(t, map[string]string{"c1": "1", "c2": "short"}, rd.Row)
}

// TestDiffDrainStreamError tests that when the stream fails in the middle of
// draining the remaining rows of one side, none of the partially drained rows
// are merged into the diff report: the report persisted by the deferred
// progress update must reflect only the fully compared rows, so that resuming
// the diff does not count the drained rows a second time.
func TestDiffDrainStreamError(t *testing.T) {
	fields := drainTestFields
	makeRow := drainTestRow
	streamErr := errors.New("stream terminated unexpectedly")
	coreOpts := &tabletmanagerdatapb.VDiffCoreOptions{
		MaxRows:               100,
		MaxExtraRowsToCompare: 1000,
	}
	reportOpts := &tabletmanagerdatapb.VDiffReportOptions{
		MaxSampleRows: 10,
	}
	stateQuery, err := sqlparser.ParseAndBind(sqlGetVDiffTable,
		sqltypes.Int64BindVariable(1),
		sqltypes.StringBindVariable("t1"),
	)
	require.NoError(t, err)
	stateFields := sqltypes.MakeTestFields(
		"lastpk|mismatch|report",
		"varbinary|int64|varbinary",
	)

	// First diff attempt: the source has rows 1 and 2; the target stream
	// returns the matching rows 1 and 2 plus rows 3 and 4, and then fails.
	// Rows 3 and 4 are drained after the source is exhausted, but since the
	// drain ends in an error they must not be counted or sampled.
	dbc := binlogplayer.NewMockDBClient(t)
	td := newDrainTestDiffer(dbc,
		engine.NewRowsPrimitive([][]sqltypes.Value{makeRow(1, "a"), makeRow(2, "b")}, fields),
		&erroringPrimitive{
			Primitive: engine.NewRowsPrimitive(nil, fields),
			results: []*sqltypes.Result{{
				Fields: fields,
				Rows:   [][]sqltypes.Value{makeRow(1, "a"), makeRow(2, "b"), makeRow(3, "c"), makeRow(4, "d")},
			}},
			err: streamErr,
		},
	)
	dbc.ExpectRequest(stateQuery, sqltypes.MakeTestResult(stateFields, "|0|{}"), nil)
	// The deferred progress update must persist a report that contains only
	// the two fully compared rows: no drained extra-row counts or samples.
	wantReport, err := json.Marshal(&DiffReport{
		TableName:     "t1",
		ProcessedRows: 2,
		MatchingRows:  2,
	})
	require.NoError(t, err)
	dbc.ExpectRequestRE(`update _vt\.vdiff_table set rows_compared = 2, lastpk = '.*', report = '`+
		regexp.QuoteMeta(string(wantReport))+`' where vdiff_id = 1 and table_name = 't1'`,
		&sqltypes.Result{}, nil)

	_, err = td.diff(t.Context(), coreOpts, reportOpts, nil)
	require.ErrorIs(t, err, streamErr)

	// Resume the diff from the persisted state. The source has no rows past
	// the persisted lastpk; the target re-streams the two drained rows. Each
	// drained row must be counted exactly once across the two attempts.
	dbc2 := binlogplayer.NewMockDBClient(t)
	td2 := newDrainTestDiffer(dbc2,
		engine.NewRowsPrimitive(nil, fields),
		engine.NewRowsPrimitive([][]sqltypes.Value{makeRow(3, "c"), makeRow(4, "d")}, fields),
	)
	dbc2.ExpectRequest(stateQuery, sqltypes.MakeTestResult(stateFields, fmt.Sprintf("|0|%s", wantReport)), nil)
	dbc2.ExpectRequestRE(`update _vt\.vdiff_table set rows_compared = 4, report = .*`, &sqltypes.Result{}, nil)

	dr, err := td2.diff(t.Context(), coreOpts, reportOpts, nil)
	require.NoError(t, err)
	require.Equal(t, int64(4), dr.ProcessedRows)
	require.Equal(t, int64(2), dr.MatchingRows)
	require.Equal(t, int64(0), dr.ExtraRowsSource)
	require.Equal(t, int64(2), dr.ExtraRowsTarget)
	require.Len(t, dr.ExtraRowsTargetDiffs, 2)
}

// TestDiffSourceDrainStreamError is the source-side counterpart of
// TestDiffDrainStreamError: the target stream is exhausted first and the
// source stream fails while its remaining rows are being drained. It also
// covers the case where the drain is entered with a held, not-yet-processed
// source row (after an extra-target-row comparison): that row must not be
// persisted as lastpk, since its count and sample were discarded with the
// failed drain, and a resumed diff would otherwise skip it permanently.
func TestDiffSourceDrainStreamError(t *testing.T) {
	fields := drainTestFields
	makeRow := drainTestRow
	streamErr := errors.New("stream terminated unexpectedly")
	coreOpts := &tabletmanagerdatapb.VDiffCoreOptions{
		MaxRows:               100,
		MaxExtraRowsToCompare: 1000,
	}
	reportOpts := &tabletmanagerdatapb.VDiffReportOptions{
		MaxSampleRows: 10,
	}
	stateQuery, err := sqlparser.ParseAndBind(sqlGetVDiffTable,
		sqltypes.Int64BindVariable(1),
		sqltypes.StringBindVariable("t1"),
	)
	require.NoError(t, err)
	stateFields := sqltypes.MakeTestFields(
		"lastpk|mismatch|report",
		"varbinary|int64|varbinary",
	)

	t.Run("drain error after matched rows", func(t *testing.T) {
		// Rows 1 and 2 match; rows 3 and 4 are drained from the source and
		// the drain fails. The persisted report must contain only the two
		// fully compared rows, with lastpk pointing at row 2.
		dbc := binlogplayer.NewMockDBClient(t)
		td := newDrainTestDiffer(dbc,
			&erroringPrimitive{
				Primitive: engine.NewRowsPrimitive(nil, fields),
				results: []*sqltypes.Result{{
					Fields: fields,
					Rows:   [][]sqltypes.Value{makeRow(1, "a"), makeRow(2, "b"), makeRow(3, "c"), makeRow(4, "d")},
				}},
				err: streamErr,
			},
			engine.NewRowsPrimitive([][]sqltypes.Value{makeRow(1, "a"), makeRow(2, "b")}, fields),
		)
		dbc.ExpectRequest(stateQuery, sqltypes.MakeTestResult(stateFields, "|0|{}"), nil)
		wantReport, err := json.Marshal(&DiffReport{
			TableName:     "t1",
			ProcessedRows: 2,
			MatchingRows:  2,
		})
		require.NoError(t, err)
		dbc.ExpectRequestRE(`update _vt\.vdiff_table set rows_compared = 2, lastpk = '.*', report = '`+
			regexp.QuoteMeta(string(wantReport))+`' where vdiff_id = 1 and table_name = 't1'`,
			&sqltypes.Result{}, nil)

		_, err = td.diff(t.Context(), coreOpts, reportOpts, nil)
		require.ErrorIs(t, err, streamErr)
	})

	t.Run("drain error with a held unprocessed source row", func(t *testing.T) {
		// The first comparison finds an extra target row (source row 2 vs
		// target row 1), holding source row 2 unprocessed. The target is then
		// exhausted and the source drain fails. Since source row 2's count and
		// sample are discarded with the failed drain, it must not be recorded
		// as lastpk: the persisted update must carry no position (the report
		// contains only the extra target row), so that a resumed diff streams
		// source row 2 again.
		dbc := binlogplayer.NewMockDBClient(t)
		td := newDrainTestDiffer(dbc,
			&erroringPrimitive{
				Primitive: engine.NewRowsPrimitive(nil, fields),
				results: []*sqltypes.Result{{
					Fields: fields,
					Rows:   [][]sqltypes.Value{makeRow(2, "b"), makeRow(3, "c")},
				}},
				err: streamErr,
			},
			engine.NewRowsPrimitive([][]sqltypes.Value{makeRow(1, "a")}, fields),
		)
		dbc.ExpectRequest(stateQuery, sqltypes.MakeTestResult(stateFields, "|0|{}"), nil)
		wantReport, err := json.Marshal(&DiffReport{
			TableName:            "t1",
			ProcessedRows:        1,
			ExtraRowsTarget:      1,
			ExtraRowsTargetDiffs: []*RowDiff{{Row: map[string]string{"c1": "1", "c2": "a"}, LosslessValues: true}},
		})
		require.NoError(t, err)
		dbc.ExpectRequestRE(`update _vt\.vdiff_table set rows_compared = 1, report = '`+
			regexp.QuoteMeta(string(wantReport))+`' where vdiff_id = 1 and table_name = 't1'`,
			&sqltypes.Result{}, nil)

		_, err = td.diff(t.Context(), coreOpts, reportOpts, nil)
		require.ErrorIs(t, err, streamErr)
	})
}

func TestGetSourcePKCols_TableDroppedOnSource(t *testing.T) {
	tvde := newTestVDiffEnv(t)
	defer tvde.close()

	ct := tvde.createController(t, 1)

	table := &tabletmanagerdatapb.TableDefinition{
		Name:              "dropped_table",
		Columns:           []string{"c1", "c2"},
		PrimaryKeyColumns: []string{"c1"},
		Fields:            sqltypes.MakeTestFields("c1|c2", "int64|varchar"),
	}

	tvde.tmc.schema = &tabletmanagerdatapb.SchemaDefinition{
		TableDefinitions: []*tabletmanagerdatapb.TableDefinition{},
	}

	td := &tableDiffer{
		wd: &workflowDiffer{
			ct: ct,
		},
		table: table,
		tablePlan: &tablePlan{
			table:       table,
			sourceQuery: "select c1, c2 from dropped_table order by c1 asc",
		},
	}

	err := td.getSourcePKCols()
	require.NoError(t, err)
	require.Nil(t, td.tablePlan.sourcePkCols)
}

// TestGetSourcePKCols_ComputedAliasRejected verifies that when a source PK
// column is projected only via a non-physical expression (a computed value
// aliased to the PK name) rather than as a physical column, getSourcePKCols
// rejects the plan. The row streamer orders the source by the physical PK column
// while VDiff would compare the aliased value, so the merge input would not be
// sorted and could produce false diffs even on the first pass.
func TestGetSourcePKCols_ComputedAliasRejected(t *testing.T) {
	tvde := newTestVDiffEnv(t)
	defer tvde.close()

	ct := tvde.createController(t, 1)

	// The source table's physical PK is "textcol", but the source query only
	// projects a computed expression "a + b" aliased to "textcol".
	sourceTable := &tabletmanagerdatapb.TableDefinition{
		Name:              "pktext",
		Columns:           []string{"textcol", "c2"},
		PrimaryKeyColumns: []string{"textcol"},
		Fields:            sqltypes.MakeTestFields("textcol|c2", "varchar|int64"),
	}
	tvde.tmc.schema = &tabletmanagerdatapb.SchemaDefinition{
		TableDefinitions: []*tabletmanagerdatapb.TableDefinition{sourceTable},
	}

	td := &tableDiffer{
		wd: &workflowDiffer{
			ct: ct,
		},
		table: sourceTable,
		tablePlan: &tablePlan{
			table:       sourceTable,
			sourceQuery: "select c2, a + b as textcol from pktext order by textcol asc",
			// textcol is the comparison key, projected at SELECT index 1 as the
			// computed expression "a + b".
			comparePKs: []compareColInfo{{colIndex: 1, colName: "textcol", isPK: true}},
		},
	}

	err := td.getSourcePKCols()
	require.Error(t, err)
	require.False(t, td.tablePlan.sourceCheckpointUnavailable)
	require.Empty(t, td.tablePlan.sourcePkCols)
}

// TestGetSourcePKCols_ReorderedComparisonKeyRejected verifies that a plan whose
// source PK is fully projected is still rejected when the comparison key is not
// an order-preserving prefix of the physical source PK. Here the source PK is
// (a, b) but the filter projects "select b as target_a, a as target_b", so VDiff
// compares in (a=physical b, b=physical a) order while the row streamer emits
// rows ordered by the physical PK (a, b). Without this check the first pass would
// report false differences.
func TestGetSourcePKCols_ReorderedComparisonKeyRejected(t *testing.T) {
	tvde := newTestVDiffEnv(t)
	defer tvde.close()

	ct := tvde.createController(t, 1)

	sourceTable := &tabletmanagerdatapb.TableDefinition{
		Name:              "t",
		Columns:           []string{"a", "b"},
		PrimaryKeyColumns: []string{"a", "b"},
		Fields:            sqltypes.MakeTestFields("a|b", "int64|int64"),
	}
	tvde.tmc.schema = &tabletmanagerdatapb.SchemaDefinition{
		TableDefinitions: []*tabletmanagerdatapb.TableDefinition{sourceTable},
	}

	td := &tableDiffer{
		wd: &workflowDiffer{
			ct: ct,
		},
		table: sourceTable,
		tablePlan: &tablePlan{
			table:       sourceTable,
			sourceQuery: "select b as target_a, a as target_b from t order by target_a asc, target_b asc",
			// The comparison key (target_a, target_b) maps to physical (b, a), which
			// is not a prefix of the physical source PK (a, b).
			comparePKs: []compareColInfo{
				{colIndex: 0, colName: "target_a", isPK: true},
				{colIndex: 1, colName: "target_b", isPK: true},
			},
		},
	}

	err := td.getSourcePKCols()
	require.Error(t, err)
	require.False(t, td.tablePlan.sourceCheckpointUnavailable)
	require.Empty(t, td.tablePlan.sourcePkCols)
}

// TestGetSourcePKCols_SubsetProjectionUnavailable mirrors the customer
// materialize CI regression: the source table has a composite PK (cid, typ) but
// the filter projects only a subset that omits the trailing PK column typ
// ("select cid, name from customer"). getSourcePKCols must NOT fail closed for
// this valid subset-projection filter, and it must NOT build a partial source
// key. Instead it flags the source checkpoint as unavailable so that no
// resumable checkpoint is persisted and the whole table restarts on resume.
func TestGetSourcePKCols_SubsetProjectionUnavailable(t *testing.T) {
	tvde := newTestVDiffEnv(t)
	defer tvde.close()

	ct := tvde.createController(t, 1)

	sourceTable := &tabletmanagerdatapb.TableDefinition{
		Name:              "customer",
		Columns:           []string{"cid", "name", "typ"},
		PrimaryKeyColumns: []string{"cid", "typ"},
		Fields:            sqltypes.MakeTestFields("cid|name|typ", "int64|varchar|varchar"),
	}
	tvde.tmc.schema = &tabletmanagerdatapb.SchemaDefinition{
		TableDefinitions: []*tabletmanagerdatapb.TableDefinition{sourceTable},
	}

	td := &tableDiffer{
		wd: &workflowDiffer{
			ct: ct,
		},
		table: sourceTable,
		tablePlan: &tablePlan{
			table:       sourceTable,
			sourceQuery: "select cid, name from customer order by cid asc",
			// The target has cid as its (single) PK at SELECT index 0. cid is a
			// prefix of the physical source PK (cid, typ), so the merge is valid.
			pkCols:     []int{0},
			comparePKs: []compareColInfo{{colIndex: 0, colName: "cid", isPK: true}},
		},
	}

	err := td.getSourcePKCols()
	require.NoError(t, err)
	// The source checkpoint is flagged unavailable and no partial source key is
	// built.
	require.True(t, td.tablePlan.sourceCheckpointUnavailable)
	require.Empty(t, td.tablePlan.sourcePkCols)
}

// TestGetSourcePKCols_FreshReorderedLayoutCheckpoints verifies that a fresh VDiff
// (no persisted checkpoint) on a table whose source query reorders the PK columns
// still checkpoints correctly with the SELECT-position mapping. Here the composite
// PK (c, a) is projected as b, c, a, so the corrected sourcePkCols are [1, 2] and
// lastPKFromRow pairs each PK value with the right column. The upgrade guard only
// affects a loaded checkpoint, so a fresh run is unaffected.
func TestGetSourcePKCols_FreshReorderedLayoutCheckpoints(t *testing.T) {
	tvde := newTestVDiffEnv(t)
	defer tvde.close()

	ct := tvde.createController(t, 1)

	sourceTable := &tabletmanagerdatapb.TableDefinition{
		Name:              "t",
		Columns:           []string{"a", "b", "c"},
		PrimaryKeyColumns: []string{"c", "a"},
		Fields:            sqltypes.MakeTestFields("a|b|c", "int64|int64|int64"),
	}
	tvde.tmc.schema = &tabletmanagerdatapb.SchemaDefinition{
		TableDefinitions: []*tabletmanagerdatapb.TableDefinition{sourceTable},
	}

	td := &tableDiffer{
		wd: &workflowDiffer{
			ct: ct,
		},
		table: sourceTable,
		tablePlan: &tablePlan{
			table:       sourceTable,
			sourceQuery: "select b, c, a from t order by c asc, a asc",
			compareCols: []compareColInfo{
				{colIndex: 0, colName: "b"},
				{colIndex: 1, colName: "c"},
				{colIndex: 2, colName: "a"},
			},
			pkCols: []int{2, 1},
		},
	}

	require.NoError(t, td.getSourcePKCols())
	require.False(t, td.tablePlan.sourceCheckpointUnavailable, "a fresh reordered layout must still be checkpointed")
	require.Equal(t, []int{1, 2}, td.tablePlan.sourcePkCols)

	// A streamed row [b=10, c=20, a=30] serializes the source checkpoint as
	// PK (c, a) = (20, 30) using SELECT indices [1, 2].
	row := []sqltypes.Value{sqltypes.NewInt64(10), sqltypes.NewInt64(20), sqltypes.NewInt64(30)}
	lastPK := td.lastPKFromRow(row)
	require.NotNil(t, lastPK.Source)
	sourceResult := sqltypes.Proto3ToResult(lastPK.Source)
	require.Len(t, sourceResult.Rows, 1)
	require.Equal(t, "20", sourceResult.Rows[0][0].ToString(), "first source PK value should be column c")
	require.Equal(t, "30", sourceResult.Rows[0][1].ToString(), "second source PK value should be column a")
}

// TestGetSourcePKCols_ExtendedTargetPK verifies that a target PK that is the
// source key followed by more columns, as a target partitioned by created_at
// requires, is accepted when the source key is unique: the source stream is
// ordered by that key and has no ties on it, so it is also ordered by the
// comparison key. The source checkpoint then holds the source key and the
// target checkpoint the whole target PK, so a resumed diff still reports a
// target row that shares the last source key but sorts after the checkpoint. The
// all-columns substitute key need not be unique, so it is still rejected. With
// more than one source shard the source key is unique only within each shard,
// and a single source checkpoint applied to every shard could skip rows, so the
// table restarts on resume instead.
func TestGetSourcePKCols_ExtendedTargetPK(t *testing.T) {
	targetFields := sqltypes.MakeTestFields("id|created_at|v", "int64|datetime|varchar")
	newTableDiffer := func(ct *controller, tableName string) *tableDiffer {
		targetTable := &tabletmanagerdatapb.TableDefinition{
			Name:              tableName,
			Columns:           []string{"id", "created_at", "v"},
			PrimaryKeyColumns: []string{"id", "created_at"},
			Fields:            targetFields,
		}
		return &tableDiffer{
			wd:    &workflowDiffer{ct: ct},
			table: targetTable,
			tablePlan: &tablePlan{
				table:       targetTable,
				sourceQuery: fmt.Sprintf("select id, created_at, v from %s order by id asc, created_at asc", tableName),
				compareCols: []compareColInfo{
					{colIndex: 0, colName: "id", isPK: true},
					{colIndex: 1, colName: "created_at", isPK: true},
					{colIndex: 2, colName: "v"},
				},
				comparePKs: []compareColInfo{
					{colIndex: 0, colName: "id", isPK: true},
					{colIndex: 1, colName: "created_at", isPK: true},
				},
				pkCols: []int{0, 1},
			},
		}
	}
	setSourceTable := func(tvde *testVDiffEnv, tableName string, pkColumns []string) {
		tvde.tmc.schema = &tabletmanagerdatapb.SchemaDefinition{
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{
				Name:              tableName,
				Columns:           []string{"id", "created_at", "v"},
				PrimaryKeyColumns: pkColumns,
				Fields:            targetFields,
			}},
		}
	}

	for _, tc := range []struct {
		name      string
		tableName string
		sourcePK  []string
		// pke, when set, is the source table's primary key equivalent.
		pke []string
	}{
		{name: "physical source pk", tableName: "ext_pk", sourcePK: []string{"id"}},
		{name: "source primary key equivalent", tableName: "ext_pke", pke: []string{"id"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tvde := newTestVDiffEnv(t)
			defer tvde.close()
			ct := tvde.createController(t, 1)
			setSourceTable(tvde, tc.tableName, tc.sourcePK)
			if tc.pke != nil {
				tvde.tmc.pkeResults[tc.tableName] = sqltypes.MakeTestResult(
					sqltypes.MakeTestFields("column_name|index_name", "varchar|varchar"),
					tc.pke[0]+"|uk_id",
				)
			}

			td := newTableDiffer(ct, tc.tableName)
			require.NoError(t, td.getSourcePKCols())
			require.False(t, td.tablePlan.sourceCheckpointUnavailable)
			require.Equal(t, []int{0}, td.tablePlan.sourcePkCols)

			// The source resumes after id 7 and the target after (7, created_at).
			row := []sqltypes.Value{
				sqltypes.NewInt64(7),
				sqltypes.MakeTrusted(sqltypes.Datetime, []byte("2024-01-02 03:04:05")),
				sqltypes.NewVarChar("x"),
			}
			lastPK := td.lastPKFromRow(row)
			require.NotNil(t, lastPK.Source)
			source := sqltypes.Proto3ToResult(lastPK.Source)
			require.Len(t, source.Fields, 1)
			require.Equal(t, "id", source.Fields[0].Name)
			require.Equal(t, "7", source.Rows[0][0].ToString())
			target := sqltypes.Proto3ToResult(lastPK.Target)
			require.Len(t, target.Fields, 2)
			require.Equal(t, "7", target.Rows[0][0].ToString())
			require.Equal(t, "2024-01-02 03:04:05", target.Rows[0][1].ToString())
		})
	}

	// A diff checkpointed at source row (6, earlier) is persisted, reloaded, and
	// resumed over real streams. The source resumes after id 6 and the target
	// after (6, earlier), so the target row (6, later), which has no source row,
	// is still read and reported as extra rather than skipped.
	t.Run("resume reports an extra target row that shares the last source key", func(t *testing.T) {
		tvde := newTestVDiffEnv(t)
		defer tvde.close()
		ct := tvde.createController(t, 1)
		// The controller's run loop finds no runnable vdiff and exits, closing
		// done, which diff would take as a stop; wait for it and reopen done.
		<-ct.done
		ct.done = make(chan struct{})
		ct.targetShardStreamer = &shardStreamer{tablet: tvde.vde.thisTablet, shard: tstenv.ShardName}

		const sourceName, targetName = "ext_resume_src", "ext_resume_tgt"
		for _, query := range []string{
			fmt.Sprintf("create table %s.%s (id bigint not null, created_at datetime not null, v varchar(16), primary key (id))", vdiffDBName, sourceName),
			fmt.Sprintf("create table %s.%s (id bigint not null, created_at datetime not null, v varchar(16), primary key (id, created_at))", vdiffDBName, targetName),
			fmt.Sprintf("insert into %s.%s values (5, '2024-01-01 00:00:00', 'a'), (6, '2024-01-02 00:00:00', 'b'), (7, '2024-01-03 00:00:00', 'c')", vdiffDBName, sourceName),
			fmt.Sprintf("insert into %s.%s values (5, '2024-01-01 00:00:00', 'a'), (6, '2024-01-02 00:00:00', 'b'), (6, '2024-02-01 00:00:00', 'x'), (7, '2024-01-03 00:00:00', 'c')", vdiffDBName, targetName),
		} {
			require.NoError(t, tstenv.Mysqld.ExecuteSuperQuery(t.Context(), query))
		}
		t.Cleanup(func() {
			for _, name := range []string{sourceName, targetName} {
				assert.NoError(t, tstenv.Mysqld.ExecuteSuperQuery(context.Background(), fmt.Sprintf("drop table if exists %s.%s", vdiffDBName, name)))
			}
		})
		for name, pkColumns := range map[string][]int{sourceName: {0}, targetName: {0, 1}} {
			tvde.se.SetTableForTests(&schema.Table{
				Name:      sqlparser.NewIdentifierCS(name),
				Fields:    targetFields,
				PKColumns: pkColumns,
			})
		}
		setSourceTable(tvde, sourceName, []string{"id"})

		td := newTableDiffer(ct, targetName)
		td.wd.collationEnv = collations.MySQL8()
		td.wd.opts = tvde.opts
		td.tablePlan.sourceQuery = "select id, created_at, v from " + sourceName
		td.tablePlan.targetQuery = "select id, created_at, v from " + targetName
		require.NoError(t, td.getSourcePKCols())
		require.False(t, td.tablePlan.sourceCheckpointUnavailable)

		// Persist the checkpoint taken at source row (6, earlier), then reload it
		// as a resume does.
		row := []sqltypes.Value{
			sqltypes.NewInt64(6),
			sqltypes.MakeTrusted(sqltypes.Datetime, []byte("2024-01-02 00:00:00")),
			sqltypes.NewVarChar("b"),
		}
		lastPKText, err := prototext.Marshal(td.lastPKFromRow(row))
		require.NoError(t, err)
		stateQuery, err := sqlparser.ParseAndBind(sqlGetVDiffTable,
			sqltypes.Int64BindVariable(ct.id),
			sqltypes.StringBindVariable(targetName),
		)
		require.NoError(t, err)
		// The report of the checkpointed run: rows 5 and (6, earlier) matched.
		stateResult := sqltypes.MakeTestResult(
			sqltypes.MakeTestFields("lastpk|mismatch|report", "varbinary|int64|varbinary"),
			string(lastPKText)+`|0|{"TableName":"`+targetName+`","ProcessedRows":2,"MatchingRows":2}`,
		)
		dbc := binlogplayer.NewMockDBClient(t)
		dbc.ExpectRequest(stateQuery, stateResult, nil)
		reloaded, err := td.wd.getTableLastPK(dbc, targetName)
		require.NoError(t, err)
		require.NotNil(t, reloaded)
		td.lastSourcePK = reloaded.Source
		td.lastTargetPK = reloaded.Target

		// Resume both streams from the reloaded checkpoint and diff.
		ct.dbClientFactory = func() binlogplayer.DBClient { return dbc }
		dbc.ExpectRequest(stateQuery, stateResult, nil)
		dbc.ExpectRequestRE("update _vt.vdiff_table set rows_compared = .*", &sqltypes.Result{}, nil)
		require.NoError(t, td.startTargetDataStream(t.Context()))
		require.NoError(t, td.startSourceDataStreams(t.Context()))
		td.setupRowSorters()
		dr, err := td.diff(t.Context(), &tabletmanagerdatapb.VDiffCoreOptions{MaxRows: 100, MaxExtraRowsToCompare: 100},
			&tabletmanagerdatapb.VDiffReportOptions{MaxSampleRows: 10}, nil)
		require.NoError(t, err)
		td.wgShardStreamers.Wait()

		require.Equal(t, int64(1), dr.ExtraRowsTarget, "the target row (6, later) must be reported as extra, not skipped")
		require.Len(t, dr.ExtraRowsTargetDiffs, 1)
		require.Equal(t, "6", dr.ExtraRowsTargetDiffs[0].Row["id"])
		require.Equal(t, int64(0), dr.ExtraRowsSource)
		require.Equal(t, int64(0), dr.MismatchedRows)
		require.Equal(t, int64(3), dr.MatchingRows, "rows 5 and (6, earlier) before the checkpoint and 7 after it")
		dbc.Wait()
	})

	t.Run("all-columns substitute source key is rejected", func(t *testing.T) {
		tvde := newTestVDiffEnv(t)
		defer tvde.close()
		ct := tvde.createController(t, 1)
		// With no PK and no primary key equivalent, the source key is every
		// source column, (id, created_at, v), which need not be unique. A target
		// PK over those columns and a computed ym extends it.
		setSourceTable(tvde, "ext_nokey", nil)

		td := newTableDiffer(ct, "ext_nokey")
		td.tablePlan.sourceQuery = "select id, created_at, v, date_format(created_at, '%Y%m') as ym from ext_nokey order by id asc, created_at asc, v asc, ym asc"
		td.tablePlan.comparePKs = []compareColInfo{
			{colIndex: 0, colName: "id", isPK: true},
			{colIndex: 1, colName: "created_at", isPK: true},
			{colIndex: 2, colName: "v", isPK: true},
			{colIndex: 3, colName: "ym", isPK: true},
		}
		err := td.getSourcePKCols()
		require.ErrorContains(t, err, "not unique")
		require.Empty(t, td.tablePlan.sourcePkCols)
	})

	t.Run("more than one source shard restarts on resume", func(t *testing.T) {
		tvde := newTestVDiffEnv(t)
		defer tvde.close()
		ct := tvde.createController(t, 1)
		setSourceTable(tvde, "ext_shards", []string{"id"})
		const otherShard = "80-"
		other := tvde.addTablet(101, tstenv.KeyspaceName, otherShard, topodatapb.TabletType_PRIMARY)
		t.Cleanup(func() {
			require.NoError(t, tstenv.TopoServ.DeleteShard(context.Background(), tstenv.KeyspaceName, otherShard))
		})
		ct.sources[otherShard] = &migrationSource{
			vrID:          2,
			shardStreamer: &shardStreamer{tablet: other.tablet, shard: otherShard},
		}

		td := newTableDiffer(ct, "ext_shards")
		td.lastSourcePK = &querypb.QueryResult{Fields: sqltypes.MakeTestFields("id", "int64")}
		td.lastTargetPK = &querypb.QueryResult{Fields: sqltypes.MakeTestFields("id|created_at", "int64|datetime")}
		require.NoError(t, td.getSourcePKCols())
		require.True(t, td.tablePlan.sourceCheckpointUnavailable)
		require.Empty(t, td.tablePlan.sourcePkCols)
		require.Nil(t, td.lastSourcePK, "a stale source checkpoint must be discarded")
		require.Nil(t, td.lastTargetPK, "a stale target checkpoint must be discarded")
	})
}

// TestGetSourcePKCols_DiscardsLegacyOrderedCheckpoint verifies the upgrade guard.
// A pre-fix checkpoint cannot be told apart from a current one by field names (a
// single reordered PK keeps its name; only the value differs), so any layout whose
// corrected mapping differs from the old column-ordinal mapping is treated as
// un-checkpointable: a loaded checkpoint is discarded and both streams restart. A
// layout whose mapping is unchanged keeps its checkpoint.
func TestGetSourcePKCols_DiscardsLegacyOrderedCheckpoint(t *testing.T) {
	tvde := newTestVDiffEnv(t)
	defer tvde.close()

	ct := tvde.createController(t, 1)

	t.Run("reordered single-PK layout discards a name-matching legacy checkpoint", func(t *testing.T) {
		// Columns (id, payload), PK id, filter "select payload, id": the corrected
		// index is 1 but the pre-fix code used the DDL index 0. The old checkpoint's
		// field is still named "id" (matching the corrected name) while its value
		// came from SELECT position 0 (payload) -- so a name check would wrongly
		// accept it. The mapping guard discards it.
		sourceTable := &tabletmanagerdatapb.TableDefinition{
			Name:              "t",
			Columns:           []string{"id", "payload"},
			PrimaryKeyColumns: []string{"id"},
			Fields:            sqltypes.MakeTestFields("id|payload", "int64|varchar"),
		}
		tvde.tmc.schema = &tabletmanagerdatapb.SchemaDefinition{
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{sourceTable},
		}
		td := &tableDiffer{
			wd:    &workflowDiffer{ct: ct},
			table: sourceTable,
			tablePlan: &tablePlan{
				table:       sourceTable,
				sourceQuery: "select payload, id from t order by id asc",
				compareCols: []compareColInfo{{colIndex: 0, colName: "payload"}, {colIndex: 1, colName: "id"}},
				pkCols:      []int{1},
			},
		}
		td.lastSourcePK = &querypb.QueryResult{Fields: sqltypes.MakeTestFields("id", "int64")}
		td.lastTargetPK = td.lastSourcePK

		require.NoError(t, td.getSourcePKCols())
		require.True(t, td.tablePlan.sourceCheckpointUnavailable)
		require.Nil(t, td.lastSourcePK, "a name-matching legacy checkpoint on a reordered layout must be discarded")
		require.Nil(t, td.lastTargetPK, "both streams must restart")
	})

	t.Run("unchanged layout keeps its checkpoint", func(t *testing.T) {
		// Columns (id, payload), PK id, filter "select id, payload": the corrected
		// mapping matches the old one, so the checkpoint is safe to reuse.
		sourceTable := &tabletmanagerdatapb.TableDefinition{
			Name:              "t2",
			Columns:           []string{"id", "payload"},
			PrimaryKeyColumns: []string{"id"},
			Fields:            sqltypes.MakeTestFields("id|payload", "int64|varchar"),
		}
		tvde.tmc.schema = &tabletmanagerdatapb.SchemaDefinition{
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{sourceTable},
		}
		td := &tableDiffer{
			wd:    &workflowDiffer{ct: ct},
			table: sourceTable,
			tablePlan: &tablePlan{
				table:       sourceTable,
				sourceQuery: "select id, payload from t2 order by id asc",
				compareCols: []compareColInfo{{colIndex: 0, colName: "id"}, {colIndex: 1, colName: "payload"}},
				pkCols:      []int{0},
			},
		}
		td.lastSourcePK = &querypb.QueryResult{Fields: sqltypes.MakeTestFields("id", "int64")}
		td.lastTargetPK = td.lastSourcePK

		require.NoError(t, td.getSourcePKCols())
		require.False(t, td.tablePlan.sourceCheckpointUnavailable)
		require.Equal(t, []int{0}, td.tablePlan.sourcePkCols)
		require.NotNil(t, td.lastSourcePK, "an unchanged-layout checkpoint must be kept")
	})
}

// TestGetSourcePKCols_SubsetProjectionPersistReloadResume is the persist/reload/
// resume regression test for the subset-projection case (source PK (cid, typ),
// target PK cid, filter "select cid, name from customer"). It exercises the full
// lifecycle where the failure would otherwise occur:
//
//  1. Persist: updateTableProgress runs after rows have been processed.
//  2. Reload: getTableLastPK reads the persisted state back on resume.
//
// Because the source checkpoint is unavailable for this filter, no lastpk may be
// persisted: a target-only checkpoint would resume the target mid-table while
// the source restarts from the beginning, so the merge loop would report every
// earlier source row as ExtraRowsSource. The fix persists no lastpk (an explicit
// "source checkpoint unavailable" state), so getTableLastPK returns nil on resume
// and the whole table restarts from the beginning for both the source and target
// streams.
func TestGetSourcePKCols_SubsetProjectionPersistReloadResume(t *testing.T) {
	tvde := newTestVDiffEnv(t)
	defer tvde.close()

	ct := tvde.createController(t, 1)

	sourceTable := &tabletmanagerdatapb.TableDefinition{
		Name:              "customer",
		Columns:           []string{"cid", "name", "typ"},
		PrimaryKeyColumns: []string{"cid", "typ"},
		Fields:            sqltypes.MakeTestFields("cid|name|typ", "int64|varchar|varchar"),
	}
	tvde.tmc.schema = &tabletmanagerdatapb.SchemaDefinition{
		TableDefinitions: []*tabletmanagerdatapb.TableDefinition{sourceTable},
	}

	wd := &workflowDiffer{ct: ct}
	td := &tableDiffer{
		wd:    wd,
		table: sourceTable,
		tablePlan: &tablePlan{
			table:       sourceTable,
			sourceQuery: "select cid, name from customer order by cid asc",
			// The target has cid as its (single) PK at SELECT index 0. cid is a
			// prefix of the physical source PK (cid, typ), so the merge is valid.
			pkCols:     []int{0},
			comparePKs: []compareColInfo{{colIndex: 0, colName: "cid", isPK: true}},
		},
	}

	require.NoError(t, td.getSourcePKCols())
	require.True(t, td.tablePlan.sourceCheckpointUnavailable)

	// --- Persist: even with a processed row, updateTableProgress must explicitly
	// clear lastpk (to NULL) for a source-checkpoint-unavailable table, so no
	// resumable (and unsafe) checkpoint remains, including any stale value from
	// before this fix.
	persistClient := binlogplayer.NewMockDBClient(t)
	persistClient.ExpectRequestRE(
		`^update _vt\.vdiff_table set rows_compared = 100, lastpk = null, report = '.*' where vdiff_id = 1 and table_name = 'customer'$`,
		&sqltypes.Result{}, nil)
	dr := &DiffReport{TableName: sourceTable.Name, ProcessedRows: 100}
	row := []sqltypes.Value{sqltypes.NewInt64(42), sqltypes.NewVarChar("acme")}
	require.NoError(t, td.updateTableProgress(persistClient, dr, row))
	// The in-memory retry PKs must remain unset so a same-process
	// max-diff-duration restart also restarts both streams from the beginning.
	require.Nil(t, td.lastSourcePK)
	require.Nil(t, td.lastTargetPK)

	// --- Reload: with no lastpk persisted, getTableLastPK returns nil, so on
	// resume both td.lastSourcePK and td.lastTargetPK stay nil and the whole
	// table restarts from the beginning for both streams.
	reloadClient := binlogplayer.NewMockDBClient(t)
	getQuery, err := sqlparser.ParseAndBind(sqlGetVDiffTable,
		sqltypes.Int64BindVariable(ct.id),
		sqltypes.StringBindVariable(sourceTable.Name),
	)
	require.NoError(t, err)
	reloadClient.ExpectRequest(getQuery, sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("lastpk|mismatch|report", "varbinary|int64|varbinary"),
		"|0|", // empty lastpk
	), nil)

	reloaded, err := wd.getTableLastPK(reloadClient, sourceTable.Name)
	require.NoError(t, err)
	require.Nil(t, reloaded, "no lastpk persisted, so resume must restart the whole table for both streams")
}

// TestUpdateTableProgressDropsQueryEcho confirms that updateTableProgress strips
// the echoed failing statement from any SQL error raised while persisting the
// report: the returned error names the table and keeps the SQL error's
// message/errno/sqlstate, but never carries the (potentially huge) report
// payload that the statement echoed. The stripping is unconditional (it does not
// key off the errno); max_allowed_packet (errno 1153) is the motivating case --
// the one where carrying the echo would make the error itself unpersistable --
// so it is what this test exercises.
func TestUpdateTableProgressDropsQueryEcho(t *testing.T) {
	wd := &workflowDiffer{
		ct: &controller{
			id:                 1,
			TableDiffRowCounts: stats.NewCountersWithSingleLabel("", "", "Rows"),
		},
		opts: &tabletmanagerdatapb.VDiffOptions{
			CoreOptions: &tabletmanagerdatapb.VDiffCoreOptions{},
		},
	}
	table := &tabletmanagerdatapb.TableDefinition{Name: "test"}
	td := &tableDiffer{
		wd:        wd,
		table:     table,
		tablePlan: &tablePlan{table: table},
	}
	dr := &DiffReport{TableName: table.Name, ProcessedRows: 1000}

	huge := strings.Repeat("x", 200000)
	sqlErr := &sqlerror.SQLError{
		Num:     sqlerror.ERNetPacketTooLarge,
		State:   "08S01",
		Message: "Got a packet bigger than 'max_allowed_packet' bytes",
		Query:   "update _vt.vdiff_table set rows_compared = 1000, report = '" + huge + "' where vdiff_id = 1 and table_name = 'test'",
	}

	dbc := binlogplayer.NewMockDBClient(t)
	dbc.ExpectRequestRE("update _vt.vdiff_table set rows_compared = .*", &sqltypes.Result{}, sqlErr)

	// lastRow == nil exercises the no-lastpk progress update.
	err := td.updateTableProgress(dbc, dr, nil)
	require.ErrorContains(t, err, "failed to save diff report for table test")
	require.ErrorContains(t, err, "Got a packet bigger than 'max_allowed_packet' bytes")
	require.ErrorContains(t, err, "(errno 1153)")
	require.NotContains(t, err.Error(), huge, "the report payload must not be carried in the persisted error")
	dbc.Wait()
}

// TestUpdateTableStateAndReportDropsQueryEcho is the completion-path counterpart
// of TestUpdateTableProgressDropsQueryEcho: updateTableStateAndReport also
// persists the (potentially large) report, so it likewise strips the echoed
// statement from any SQL error the report write raises. As above, the
// max_allowed_packet failure is the motivating case exercised here.
func TestUpdateTableStateAndReportDropsQueryEcho(t *testing.T) {
	wd := &workflowDiffer{
		ct: &controller{
			id:                 1,
			TableDiffRowCounts: stats.NewCountersWithSingleLabel("", "", "Rows"),
		},
		opts: &tabletmanagerdatapb.VDiffOptions{
			CoreOptions: &tabletmanagerdatapb.VDiffCoreOptions{},
		},
	}
	table := &tabletmanagerdatapb.TableDefinition{Name: "test"}
	td := &tableDiffer{
		wd:        wd,
		table:     table,
		tablePlan: &tablePlan{table: table},
	}
	dr := &DiffReport{TableName: table.Name, ProcessedRows: 1000}

	huge := strings.Repeat("x", 200000)
	sqlErr := &sqlerror.SQLError{
		Num:     sqlerror.ERNetPacketTooLarge,
		State:   "08S01",
		Message: "Got a packet bigger than 'max_allowed_packet' bytes",
		Query:   "update _vt.vdiff_table set state = 'completed', rows_compared = 1000, report = '" + huge + "' where vdiff_id = 1 and table_name = 'test'",
	}

	dbc := binlogplayer.NewMockDBClient(t)
	dbc.ExpectRequestRE("update _vt.vdiff_table set state = .*", &sqltypes.Result{}, sqlErr)

	err := td.updateTableStateAndReport(t.Context(), dbc, CompletedState, dr)
	require.ErrorContains(t, err, "failed to save diff report for table test")
	require.ErrorContains(t, err, "Got a packet bigger than 'max_allowed_packet' bytes")
	require.ErrorContains(t, err, "(errno 1153)")
	require.NotContains(t, err.Error(), huge, "the report payload must not be carried in the persisted error")
	dbc.Wait()
}

// TestInitializeSnapshotPosition verifies that a table diff parses the snapshot
// position that a source tablet reports before writing it into the target
// stream's stop_pos, so a position that does not parse fails the diff instead.
func TestInitializeSnapshotPosition(t *testing.T) {
	newInitializeDiffer := func(t *testing.T, gtid string) (*testVDiffEnv, *tableDiffer) {
		tvde := newTestVDiffEnv(t)
		t.Cleanup(tvde.close)
		ct := tvde.createController(t, 1)
		// The controller's run loop finds no runnable vdiff and exits, closing
		// done, which initialize would take as a stop; wait for it and reopen done.
		<-ct.done
		ct.done = make(chan struct{})
		ct.workflowFilter = fmt.Sprintf("where workflow = %s and db_name = %s", encodeString(tvde.workflow), encodeString(vdiffDBName))
		ct.options.CoreOptions.TimeoutSeconds = 30
		ct.options.PickerOptions = &tabletmanagerdatapb.VDiffPickerOptions{
			SourceCell:  strings.Join(tstenv.Cells, ","),
			TargetCell:  strings.Join(tstenv.Cells, ","),
			TabletTypes: "primary",
		}
		tvde.dbClient.ExpectRequest(fmt.Sprintf("select id, source, pos from _vt.vreplication where workflow = '%s' and db_name = '%s'", tvde.workflow, vdiffDBName),
			sqltypes.MakeTestResult(sqltypes.MakeTestFields("id|source|pos", "int64|varbinary|varbinary"),
				fmt.Sprintf("1|%s|%s", vreplSource, vdiffSourceGtid)), nil)

		vstreamRowsGtid = gtid
		t.Cleanup(func() { vstreamRowsGtid = "" })

		td := &tableDiffer{
			wd:    &workflowDiffer{ct: ct, opts: ct.options},
			table: testSchema.TableDefinitions[tableDefMap["t1"]],
			tablePlan: &tablePlan{
				sourceQuery: "select c1, c2 from t1 order by c1 asc",
				targetQuery: "select c1, c2 from t1 order by c1 asc",
			},
		}
		t.Cleanup(func() {
			if td.shardStreamsCancel != nil {
				td.shardStreamsCancel()
			}
			td.wgShardStreamers.Wait()
		})
		return tvde, td
	}

	t.Run("a position that does not parse fails before the target streams are synchronized", func(t *testing.T) {
		tvde, td := newInitializeDiffer(t, "MySQL56/00000000-0000-0000-0000-000000000000:1', state='Stopped' where id=id -- ")

		err := td.initialize(t.Context())
		require.ErrorContains(t, err, "invalid snapshot position from tablet")
		for _, query := range tvde.tmc.vreplicationExecQueries() {
			assert.NotContains(t, query, "synchronizing for vdiff")
		}
		tvde.dbClient.Wait()
	})
}

// TestInvalidSnapshotPositionErrorIsNonEphemeral verifies that a snapshot
// position that does not parse fails the vdiff for good. retryVDiffs persists
// last_error as a string and rebuilds it before classifying it, so the errno
// must survive that round trip, also should a caller add context on the way
// up; otherwise the engine retries the vdiff, and restarts the target workflow,
// every 30 seconds. TestUpdateStateKeepsErrnoOfLongError covers positions too
// long for last_error.
func TestInvalidSnapshotPositionErrorIsNonEphemeral(t *testing.T) {
	tablet := &topodatapb.Tablet{Alias: &topodatapb.TabletAlias{Cell: "cell1", Uid: 100}}
	_, origErr := decodeSnapshotPosition("MySQL56/not-a-gtid-set", tablet)
	require.ErrorContains(t, origErr, "invalid snapshot position from tablet cell1-0000000100")
	require.False(t, sqlerror.IsEphemeralError(origErr), "the original error must be non-ephemeral")

	for _, persisted := range []string{
		origErr.Error(),
		vterrors.Wrapf(origErr, "table %s", "t1").Error(),
	} {
		reconstructed := sqlerror.NewSQLErrorFromError(errors.New(persisted))
		require.False(t, sqlerror.IsEphemeralError(reconstructed),
			"reconstructed error must be non-ephemeral so the engine does not auto-retry it forever: %q", persisted)
	}
}

// TestSyncTargetStreamsStopPosWithQuote verifies that syncTargetStreams writes
// the snapshot position into the stop_pos UPDATE as a single escaped string
// literal. The position is set directly, so the test checks the escaping
// whatever the position parser accepts.
func TestSyncTargetStreamsStopPosWithQuote(t *testing.T) {
	tmc := newFakeTMClient()
	ct := &controller{
		vde: &Engine{thisTablet: &topodatapb.Tablet{Alias: &topodatapb.TabletAlias{Cell: "cell1", Uid: 100}}},
		tmc: tmc,
		sources: map[string]*migrationSource{
			"0": {shardStreamer: &shardStreamer{snapshotPosition: "FilePos/x', state='Stopped' where id=id -- :4"}, vrID: 1},
		},
		options: &tabletmanagerdatapb.VDiffOptions{
			CoreOptions: &tabletmanagerdatapb.VDiffCoreOptions{TimeoutSeconds: 30},
		},
		TableDiffPhaseTimings: stats.NewTimings("", "", ""),
	}
	td := &tableDiffer{wd: &workflowDiffer{ct: ct}, table: &tabletmanagerdatapb.TableDefinition{Name: "t1"}}

	// The fake has no results for this tablet, so the UPDATE fails and
	// syncTargetStreams returns before it waits for the position.
	err := td.syncTargetStreams(t.Context())
	require.ErrorContains(t, err, "not found for tablet 100")
	assert.Equal(t, []string{
		`update _vt.vreplication set state='Running', stop_pos='FilePos/x\', state=\'Stopped\' where id=id -- :4', message='synchronizing for vdiff' where id=1`,
	}, tmc.vreplicationExecQueries())
}
