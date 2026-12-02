/*
Copyright 2022 The Vitess Authors.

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
	"encoding/hex"
	"fmt"
	"log/slog"

	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"

	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
)

const (
	truncatedNotation = "...[TRUNCATED]"
)

// DiffReport is the summary of differences for one table.
type DiffReport struct {
	TableName string

	// counts
	ProcessedRows   int64
	MatchingRows    int64
	MismatchedRows  int64
	ExtraRowsSource int64
	ExtraRowsTarget int64

	// actual data for a few sample rows
	ExtraRowsSourceDiffs []*RowDiff      `json:"ExtraRowsSourceSample,omitempty"`
	ExtraRowsTargetDiffs []*RowDiff      `json:"ExtraRowsTargetSample,omitempty"`
	MismatchedRowsDiffs  []*DiffMismatch `json:"MismatchedRowsSample,omitempty"`
}

// logAttrs returns attrs followed by the report's row counts.
func (dr *DiffReport) logAttrs(attrs ...slog.Attr) []slog.Attr {
	return append(attrs,
		slog.Int64("processed_rows", dr.ProcessedRows),
		slog.Int64("matching_rows", dr.MatchingRows),
		slog.Int64("mismatched_rows", dr.MismatchedRows),
		slog.Int64("extra_rows_source", dr.ExtraRowsSource),
		slog.Int64("extra_rows_target", dr.ExtraRowsTarget),
	)
}

type ProgressReport struct {
	Percentage float64
	ETA        string `json:"ETA,omitempty"` // a formatted date
}

// DiffMismatch is a sample of row diffs between source and target.
type DiffMismatch struct {
	Source *RowDiff `json:"Source,omitempty"`
	Target *RowDiff `json:"Target,omitempty"`
}

// RowDiff is a row that didn't match as part of the comparison.
type RowDiff struct {
	Row   map[string]string `json:"Row,omitempty"`
	Query string            `json:"Query,omitempty"`
	// LosslessValues is set when the sample contains all of the row's column
	// values without truncation, meaning it can be used to prove that two
	// rows are identical during extra-row reconciliation. The marker is
	// deliberately affirmative: samples that are lossy (only-pks, truncated
	// values) -- or that were persisted by an older binary and reloaded on
	// resume -- lack it and are excluded from reconciliation.
	LosslessValues bool `json:"LosslessValues,omitempty"`
}

func (td *tableDiffer) genRowDiff(queryStmt string, row []sqltypes.Value, opts *tabletmanagerdatapb.VDiffReportOptions) (*RowDiff, error) {
	rd := &RowDiff{}
	rd.Row = make(map[string]string)
	statement, err := td.wd.ct.vde.parser.Parse(queryStmt)
	if err != nil {
		return nil, err
	}
	sel, ok := statement.(*sqlparser.Select)
	if !ok {
		return nil, fmt.Errorf("unexpected: %+v", sqlparser.String(statement))
	}

	if opts.GetDebugQuery() {
		rd.Query = td.genDebugQueryDiff(sel, row, opts.GetOnlyPks())
	}

	truncated := false
	addVal := func(index int, truncateAt int) error {
		buf := sqlparser.NewTrackedBuffer(nil)
		sel.SelectExprs.Exprs[index].Format(buf)
		col := buf.String()
		// Let's truncate if it's really worth it to avoid losing
		// value for a few chars.
		if truncateAt > 0 && row[index].Len() >= truncateAt+len(truncatedNotation)+20 {
			truncated = true
			if row[index].IsBinary() {
				rb, err := row[index].ToBytes()
				if err != nil { // Should never happen
					return vterrors.Wrapf(err, "failed to convert row value to bytes")
				}
				rb = rb[:truncateAt]
				// Print the column as a HEX string the same way the MySQL client does.
				rd.Row[col] = "0x" + hex.EncodeToString(rb) + truncatedNotation
			} else {
				rd.Row[col] = row[index].ToString()[:truncateAt] + truncatedNotation
			}
			return nil
		}
		if row[index].IsBinary() {
			rb, err := row[index].ToBytes()
			if err != nil { // Should never happen
				return vterrors.Wrapf(err, "failed to convert row value to bytes")
			}
			// Print the column as a HEX string the same way the MySQL client does.
			rd.Row[col] = "0x" + hex.EncodeToString(rb)
		} else {
			rd.Row[col] = row[index].ToString()
		}
		return nil
	}

	// Include PK columns first and do not truncate them so that
	// the user can always at a minimum identify the row for
	// further investigation.
	pks := make(map[int]struct{}, len(td.tablePlan.selectPks))
	for _, pkI := range td.tablePlan.selectPks {
		if err := addVal(pkI, 0); err != nil {
			return nil, err
		}
		pks[pkI] = struct{}{}
	}

	if opts.GetOnlyPks() {
		// A PK-only sample is still lossless when the PK columns cover the
		// entire projection, since PK values are never truncated.
		rd.LosslessValues = len(pks) == len(sel.SelectExprs.Exprs)
		return rd, nil
	}

	truncateAt := int(opts.GetRowDiffColumnTruncateAt())
	for i := range sel.SelectExprs.Exprs {
		if _, pk := pks[i]; !pk {
			if err := addVal(i, truncateAt); err != nil {
				return nil, err
			}
		}
	}

	// The sample contains all of the row's column values (this point is not
	// reached with only-pks); it is lossless if none of them were truncated.
	rd.LosslessValues = !truncated

	return rd, nil
}

func (td *tableDiffer) genDebugQueryDiff(sel *sqlparser.Select, row []sqltypes.Value, onlyPks bool) string {
	buf := sqlparser.NewTrackedBuffer(nil)
	buf.Myprintf("select ")

	if onlyPks {
		for i, pkI := range td.tablePlan.selectPks {
			pk := sel.GetColumns()[pkI]
			pk.Format(buf)
			if i != len(td.tablePlan.selectPks)-1 {
				buf.Myprintf(", ")
			}
		}
	} else {
		sel.SelectExprs.Format(buf)
	}
	buf.Myprintf(" from ")
	// The FROM clause, such as a table name, can contain '%', so it must not
	// be used as a format.
	buf.WriteString(sqlparser.ToString(sel.From))
	buf.Myprintf(" where ")
	for i, pkI := range td.tablePlan.selectPks {
		sel.SelectExprs.Exprs[pkI].Format(buf)
		buf.Myprintf("=")
		row[pkI].EncodeSQL(buf)
		if i != len(td.tablePlan.selectPks)-1 {
			buf.Myprintf(" AND ")
		}
	}
	buf.Myprintf(";")
	return buf.String()
}
