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
	"errors"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/sqlparser"
)

// rowCountKind is the kind of the test-only row-count maintainer.
const rowCountKind = "rowcount"

// rowCountSpec counts the rows of a table. It reads no column values.
type rowCountSpec struct{ table string }

func (s rowCountSpec) Key() Key                            { return Key{Kind: rowCountKind, Table: s.table} }
func (s rowCountSpec) ReferencedColumns() ([]string, bool) { return nil, false }

// rowCount is a Value that counts rows.
type rowCount struct {
	count   int64
	delta   int64
	failRow bool // OnRow fails, to test invalidation
	// rowHook, if set, sees each row change.
	rowHook func(rc *binlogdatapb.RowChange)
}

func (v *rowCount) Bind([]*querypb.Field) error { return nil }

func (v *rowCount) OnRow(rc *binlogdatapb.RowChange) error {
	if v.failRow {
		return errors.New("row failed")
	}
	if v.rowHook != nil {
		v.rowHook(rc)
	}
	if rc.Before != nil {
		v.delta--
	}
	if rc.After != nil {
		v.delta++
	}
	return nil
}

func (v *rowCount) CommitPending() error {
	v.count += v.delta
	v.delta = 0
	return nil
}

func (v *rowCount) DiscardPending() { v.delta = 0 }

func (v *rowCount) Truncate() error {
	v.count, v.delta = 0, 0
	return nil
}

func (v *rowCount) Snapshot() any { return v.count }

// rowCountMaintainer seeds rowCount values with SELECT COUNT(*).
type rowCountMaintainer struct {
	// seedHook, if set, runs inside Seed before the count, with the
	// snapshot already taken.
	seedHook func(ctx context.Context, src *SeedSource) error
	// rowHook is given to every value seeded.
	rowHook func(rc *binlogdatapb.RowChange)
}

func (m *rowCountMaintainer) Kind() string { return rowCountKind }

func (m *rowCountMaintainer) TabletTypes() []topodatapb.TabletType {
	return []topodatapb.TabletType{topodatapb.TabletType_PRIMARY, topodatapb.TabletType_REPLICA}
}

func (m *rowCountMaintainer) Seed(ctx context.Context, spec Spec, src *SeedSource) (Value, error) {
	if m.seedHook != nil {
		if err := m.seedHook(ctx, src); err != nil {
			return nil, err
		}
	}
	qr, err := src.Conn.ExecuteFetch("select count(*) from "+sqlparser.String(sqlparser.NewIdentifierCS(src.Table)), 1, false)
	if err != nil {
		return nil, err
	}
	n, err := qr.Rows[0][0].ToInt64()
	if err != nil {
		return nil, err
	}
	return &rowCount{count: n, rowHook: m.rowHook}, nil
}
