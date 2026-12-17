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

// Package maintained keeps exact derived state about tables up to date from
// the binlog, inside the tablet.
//
// Each piece of state is an instance: one value, for one definition, of one
// table. An instance is seeded from a consistent snapshot of its table, taken
// at a known GTID position, and from then on it is kept current by one
// in-process binlog stream that all instances share. Every instance knows the
// position its value reflects, so callers can wait for a position
// (WaitPosition) or capture the value at exactly a position (CaptureAt).
//
// What the value is depends on the instance's maintainer. A maintainer
// supplies the seed scan and the per-row-change update. The engine supplies
// everything else: the shared stream, positions, seeding, DDL and row-image
// handling, and the lifecycle. An instance that can't prove its value is exact
// stops serving and is reseeded; it never reports a value it can't vouch for.
package maintained

import (
	"context"
	"fmt"
	"strings"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/sqltypes"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/sqlparser"
)

// Key identifies an instance on a tablet.
type Key struct {
	// Kind is the maintainer's kind, such as "checksum".
	Kind string
	// Table is the table the instance is kept for.
	Table string
	// ID tells apart instances of one kind on one table. Many maintainers
	// keep a single instance per table and leave it empty.
	ID string
}

// String returns the key as kind/table, or kind/table/id.
func (k Key) String() string {
	if k.ID == "" {
		return k.Kind + "/" + k.Table
	}
	return fmt.Sprintf("%s/%s/%s", k.Kind, k.Table, k.ID)
}

// Spec defines one instance.
type Spec interface {
	// Key identifies the instance.
	Key() Key
	// ReferencedColumns names the columns whose values the instance reads.
	// When all is true the instance reads every column, and cols is ignored.
	// A DDL that changes a referenced column invalidates the instance.
	ReferencedColumns() (cols []string, all bool)
}

// Value is the state of one instance. The engine calls its methods from one
// goroutine at a time, with the instance's lock held, so a Value needs no
// locking of its own.
//
// Row changes arrive inside transactions. The engine calls OnRow for each row
// change of a transaction, then either CommitPending, when the transaction is
// new to the instance, or DiscardPending, when the instance's value already
// includes it. An error from any method invalidates the instance.
type Value interface {
	// Bind is called with the table's columns, as the stream describes them,
	// before the first row change and again whenever the stream describes the
	// table anew. It returns an error if the value can't be kept for them,
	// for instance because a column's type changed since the seed.
	Bind(fields []*querypb.Field) error
	// OnRow records one row change as pending.
	OnRow(rc *binlogdatapb.RowChange) error
	// CommitPending applies the pending row changes.
	CommitPending() error
	// DiscardPending drops the pending row changes.
	DiscardPending()
	// Truncate empties the value, as TRUNCATE TABLE empties its table.
	Truncate() error
	// Snapshot returns an immutable copy of the committed value, for
	// captures and for display. It must be safe to marshal as JSON.
	Snapshot() any
}

// SeedSource gives a maintainer the consistent snapshot to seed from.
type SeedSource struct {
	// Table is the table being seeded.
	Table string
	// Position is the GTID position the snapshot reflects.
	Position replication.Position
	// Conn has an open transaction on the snapshot. Its session reads UTC
	// (TIMESTAMP values match row images), and results arrive in each
	// column's own character set (character_set_results is binary), as
	// values in row images do.
	Conn *mysql.Conn

	// chunk, if set, is the chunk of a chunked seed that Scan reads.
	chunk *chunkScan
}

// Scan reads the table's rows in the snapshot, selecting exprs, and calls fn
// with each row's values, in exprs order. fn must not keep row. In a chunked
// seed (see ChunkMaintainer), Scan reads only the chunk's rows.
func (src *SeedSource) Scan(ctx context.Context, exprs []string, fn func(row []sqltypes.Value) error) error {
	if src.chunk != nil {
		return src.chunk.scan(ctx, src.Conn, src.Table, exprs, fn)
	}
	return scanQuery(ctx, src.Conn, "select "+strings.Join(exprs, ", ")+" from "+sqlparser.String(sqlparser.NewIdentifierCS(src.Table)), fn)
}

// Maintainer creates and seeds the values of one kind of instance.
type Maintainer interface {
	// Kind is the kind of instance this maintainer keeps, as in Key.Kind.
	Kind() string
	// Seed reads src and returns a value for spec that reflects
	// src.Position. ctx is cancelled if the seed must stop early; the engine
	// also kills the statement running on src.Conn when it is.
	Seed(ctx context.Context, spec Spec, src *SeedSource) (Value, error)
	// TabletTypes are the tablet types this maintainer runs on.
	TabletTypes() []topodatapb.TabletType
}

// ChunkMaintainer is a Maintainer whose instances can be seeded in chunks,
// each from its own short snapshot (see Config.SeedChunkDuration), so that a
// seed of a large table doesn't hold back InnoDB purge for the whole scan.
//
// Its Seed must read rows only through SeedSource.Scan, which reads only the
// chunk's rows, and its values must add over rows: a value of every row is
// the merge of values of disjoint sets of rows, taken at one position.
type ChunkMaintainer interface {
	Maintainer
	// Merge adds from, a value of rows disjoint from into's at the same
	// position, into into. Neither has pending row changes. It returns an
	// error if the two can't be merged, for instance because their seeds
	// chose different coverage; the instance is then seeded again.
	Merge(into, from Value) error
}
