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

// Package checksum keeps an order-independent checksum of each admitted
// table: the sum, modulo 2^128, of the canonical hash of every row (see
// rowhash). It is seeded by a scan of a consistent snapshot and kept current
// from the binlog by subtracting each changed row's old hash and adding its
// new one, so two copies of a table can be compared at one GTID position
// without reading them again.
//
// Under binlog_row_image=NOBLOB the before image of a row lacks its
// BLOB/TEXT/JSON columns, so those can't be kept. A table that has them is
// then covered partially: its checksum hashes the primary key and every other
// column, and its status names the columns left out.
package checksum

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"

	"vitess.io/vitess/go/sqltypes"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/rowhash"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/maintained"
)

// Kind is the maintained-state kind of table checksums.
const Kind = "checksum"

// Coverage says which columns a checksum hashes.
type Coverage string

const (
	// CoverageFull means every column is hashed.
	CoverageFull Coverage = "full"
	// CoveragePartial means BLOB/TEXT/JSON columns outside the primary key
	// are left out, because binlog_row_image=NOBLOB doesn't log their old
	// values. Such a checksum can't verify those columns.
	CoveragePartial Coverage = "partial"
)

// Spec is the checksum of one table.
type Spec struct {
	Table string
	// BucketWidth, if set, also keeps a checksum per range of the table's
	// leading primary key column, which must be an integer column: one per
	// [k*BucketWidth, (k+1)*BucketWidth) that holds rows, up to MaxBuckets.
	// Two checksums that differ then differ in the ranges that hold the
	// differing rows.
	BucketWidth uint64
	// HashBuckets, if set instead, also keeps a checksum per hash bucket:
	// a row is in bucket hash(primary key) mod HashBuckets, for a primary
	// key of any type. Two checksums that differ then differ in the
	// buckets that hold the differing rows, but a bucket's rows can only
	// be found by a scan. 2 to MaxBuckets.
	HashBuckets uint64
}

// Key identifies the table's checksum.
func (s Spec) Key() maintained.Key { return maintained.Key{Kind: Kind, Table: s.Table} }

// ReferencedColumns says the checksum reads every column.
func (s Spec) ReferencedColumns() ([]string, bool) { return nil, true }

// Maintainer seeds table checksums.
type Maintainer struct {
	mu sync.Mutex
	// noBlob holds the tables whose stream has shown NOBLOB row images, so
	// their next seed covers them partially whatever the server's default.
	noBlob map[string]bool
}

// NewMaintainer returns a checksum maintainer.
func NewMaintainer() *Maintainer {
	return &Maintainer{noBlob: make(map[string]bool)}
}

// Kind returns Kind.
func (m *Maintainer) Kind() string { return Kind }

// TabletTypes are every serving type: a checksum is most useful to compare a
// primary with its replicas.
func (m *Maintainer) TabletTypes() []topodatapb.TabletType {
	return []topodatapb.TabletType{topodatapb.TabletType_PRIMARY, topodatapb.TabletType_REPLICA, topodatapb.TabletType_RDONLY}
}

func (m *Maintainer) sawNoBlob(table string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.noBlob[table] = true
}

func (m *Maintainer) wantsPartial(table string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.noBlob[table]
}

// column is one column of the table, as the seed read it.
type column struct {
	rowhash.Column
	pk bool
	// covered is whether the checksum hashes the column.
	covered bool
}

// Seed scans the snapshot and sums the hash of every row.
func (m *Maintainer) Seed(ctx context.Context, spec maintained.Spec, src *maintained.SeedSource) (maintained.Value, error) {
	table := sqlparser.String(sqlparser.NewIdentifierCS(src.Table))
	qr, err := src.Conn.ExecuteFetch("select * from "+table+" where 1 != 1", 0, true)
	if err != nil {
		return nil, err
	}
	cols := make([]column, len(qr.Fields))
	blobs := false
	for i, f := range qr.Fields {
		// The fields of a SELECT made with character_set_results=binary
		// carry the binary collation, so text may read as binary; ModeExact
		// hashes both by their bytes, and Bind checks the stream agrees.
		cols[i] = column{
			Name:    f.Name,
			Type:    f.Type,
			pk:      f.Flags&uint32(querypb.MySqlFlag_PRI_KEY_FLAG) != 0,
			covered: true,
		}
		if !rowhash.Supported(f.Type) {
			return nil, maintained.UnsupportedError(vterrors.Errorf(vtrpcpb.Code_UNIMPLEMENTED, "table %s: column %s has type %v, which a checksum can't hash", src.Table, f.Name, f.Type))
		}
		blobs = blobs || (noBlobOmits(f.Type) && !cols[i].pk)
	}

	coverage := CoverageFull
	if blobs {
		partial := m.wantsPartial(src.Table)
		if !partial {
			qr, err := src.Conn.ExecuteFetch("select @@global.binlog_row_image", 1, false)
			if err != nil {
				return nil, err
			}
			partial = strings.EqualFold(qr.Rows[0][0].ToString(), "noblob")
		}
		if partial {
			coverage = CoveragePartial
			for i := range cols {
				cols[i].covered = !noBlobOmits(cols[i].Type) || cols[i].pk
			}
		}
	}

	v, err := newValue(src.Table, cols, coverage, func() { m.sawNoBlob(src.Table) })
	if err != nil {
		return nil, err
	}
	if cs, ok := spec.(Spec); ok && (cs.BucketWidth > 0 || cs.HashBuckets > 0) {
		if cs.BucketWidth > 0 && cs.HashBuckets > 0 {
			return nil, maintained.UnsupportedError(vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "table %s: both a bucket width and hash buckets", src.Table))
		}
		pk, err := primaryKeyColumns(src)
		if err != nil {
			return nil, err
		}
		if cs.HashBuckets > 0 {
			v.bk, err = newHashBucketer(src.Table, cols, pk, cs.HashBuckets)
		} else {
			v.bk, err = newBucketer(src.Table, cols, pk[0], cs.BucketWidth)
		}
		if err != nil {
			return nil, maintained.UnsupportedError(err)
		}
		v.buckets = make(map[uint64]*bucket)
		v.pendingBuckets = make(map[uint64]*bucket)
	}
	if err := v.scan(ctx, src); err != nil {
		return nil, err
	}
	return v, nil
}

// primaryKeyColumns returns the names of the table's primary key columns, in
// key order, as the field flags tell key membership but not key order.
func primaryKeyColumns(src *maintained.SeedSource) ([]string, error) {
	qr, err := src.Conn.ExecuteFetch("select column_name from information_schema.statistics where table_schema = database() and table_name = "+
		sqltypes.EncodeStringSQL(src.Table)+" and index_name = 'PRIMARY' order by seq_in_index", 1000, false)
	if err != nil {
		return nil, err
	}
	if len(qr.Rows) == 0 {
		return nil, maintained.UnsupportedError(vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "table %s: buckets need a primary key", src.Table))
	}
	names := make([]string, len(qr.Rows))
	for i, row := range qr.Rows {
		names[i] = row[0].ToString()
	}
	return names, nil
}

// noBlobOmits reports whether binlog_row_image=NOBLOB leaves columns of type
// typ out of row images when they aren't in the primary key and didn't change.
func noBlobOmits(typ querypb.Type) bool {
	return typ == sqltypes.Blob || typ == sqltypes.Text || typ == sqltypes.TypeJSON
}

// value is one table's checksum.
type value struct {
	table    string
	cols     []column
	coverage Coverage
	// hasher hashes the covered columns, in table order.
	hasher *rowhash.Hasher
	// sawNoBlob records that the stream left out a column this value
	// covers, so the next seed covers the table partially.
	sawNoBlob func()

	sum  rowhash.Sum
	rows int64

	pendingSum  rowhash.Sum
	pendingRows int64

	// bk is nil unless the checksum keeps buckets. buckets holds the
	// non-empty ones by key, pendingBuckets the current transaction's
	// changes to them.
	bk             *bucketer
	buckets        map[uint64]*bucket
	pendingBuckets map[uint64]*bucket

	// Set by Bind, from the stream's fields.
	fields []*querypb.Field
	// streamIdx is, for each column, its index in the stream's rows.
	streamIdx []int
	// scratch holds the covered values of one row, in table order.
	scratch []sqltypes.Value
}

func newValue(table string, cols []column, coverage Coverage, sawNoBlob func()) (*value, error) {
	var hashed []rowhash.Column
	for _, c := range cols {
		if c.covered {
			hashed = append(hashed, c.Column)
		}
	}
	h, err := rowhash.New(hashed, rowhash.ModeExact)
	if err != nil {
		return nil, vterrors.Wrapf(err, "table %s", table)
	}
	return &value{
		table:     table,
		cols:      cols,
		coverage:  coverage,
		hasher:    h,
		sawNoBlob: sawNoBlob,
		scratch:   make([]sqltypes.Value, len(hashed)),
	}, nil
}

// scan sums the hashes of the snapshot's rows, or, in a chunked seed, of
// the chunk's.
func (v *value) scan(ctx context.Context, src *maintained.SeedSource) error {
	return src.Scan(ctx, v.hasher.SelectExprs(), func(row []sqltypes.Value) error {
		h, err := v.hasher.Hash(row)
		if err != nil {
			return err
		}
		v.sum = v.sum.Add(h)
		v.rows++
		if v.bk == nil {
			return nil
		}
		k, err := v.bk.keyOf(func(i int) (sqltypes.Value, bool) { return row[v.hashedIndex(i)], true })
		if err != nil {
			return vterrors.Wrapf(err, "table %s: bucket column %s", v.table, v.bk.name)
		}
		b := v.buckets[k]
		if b == nil {
			if len(v.buckets) == MaxBuckets {
				// InnoDB scans a table in primary key order, so
				// this stops after about MaxBuckets*width rows.
				return maintained.UnsupportedError(v.tooManyBuckets())
			}
			b = &bucket{}
			v.buckets[k] = b
		}
		b.sum, b.rows = b.sum.Add(h), b.rows+1
		return nil
	})
}

// Merge adds from, a checksum of other rows at the same position, into into,
// for a chunked seed. The two must hash the same columns alike, and keep the
// same buckets.
func (m *Maintainer) Merge(into, from maintained.Value) error {
	a, b := into.(*value), from.(*value)
	switch {
	case a.coverage != b.coverage || !slices.Equal(a.cols, b.cols):
		return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "table %s: the chunks were seeded with different columns or coverage", a.table)
	case (a.bk == nil) != (b.bk == nil) || (a.bk != nil && !a.bk.same(b.bk)):
		return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "table %s: the chunks were seeded with different buckets", a.table)
	}
	a.sum, a.rows = a.sum.Add(b.sum), a.rows+b.rows
	for k, d := range b.buckets {
		bk := a.buckets[k]
		if bk == nil {
			bk = &bucket{}
			a.buckets[k] = bk
		}
		bk.sum, bk.rows = bk.sum.Add(d.sum), bk.rows+d.rows
		if bk.empty() {
			delete(a.buckets, k)
		}
	}
	if a.bk != nil && len(a.buckets) > MaxBuckets {
		return maintained.UnsupportedError(a.tooManyBuckets())
	}
	return nil
}

// hashClass groups types that ModeExact hashes alike. The seed reads its
// types from a SELECT and the stream from the schema, which disagree on text
// and binary types but must agree on everything else.
func hashClass(typ querypb.Type) string {
	switch {
	case sqltypes.IsText(typ), sqltypes.IsBinary(typ), typ == sqltypes.Enum, typ == sqltypes.Set, typ == sqltypes.Bit:
		return "bytes"
	}
	return typ.String()
}

// Bind maps the stream's columns to the seed's by name, and checks that each
// hashes alike from both.
func (v *value) Bind(fields []*querypb.Field) error {
	if len(fields) != len(v.cols) {
		return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "table %s: the stream has %d columns, the seed had %d", v.table, len(fields), len(v.cols))
	}
	idx := make([]int, len(v.cols))
	for i, c := range v.cols {
		j := slices.IndexFunc(fields, func(f *querypb.Field) bool { return strings.EqualFold(f.Name, c.Name) })
		if j < 0 {
			return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "table %s: column %s is not in the stream", v.table, c.Name)
		}
		if c.covered && hashClass(fields[j].Type) != hashClass(c.Type) {
			return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "table %s: column %s is %v in the stream but %v in the seed", v.table, c.Name, fields[j].Type, c.Type)
		}
		idx[i] = j
	}
	v.fields, v.streamIdx = fields, idx
	return nil
}

// OnRow subtracts the old row's hash and adds the new one's.
func (v *value) OnRow(rc *binlogdatapb.RowChange) error {
	if v.fields == nil {
		return vterrors.Errorf(vtrpcpb.Code_INTERNAL, "table %s: a row change before Bind", v.table)
	}
	var before, after *image
	if rc.Before != nil {
		before = &image{row: sqltypes.MakeRowTrusted(v.fields, rc.Before), present: rc.BeforeDataColumns}
		h, err := v.hash(before, nil)
		if err != nil {
			return err
		}
		v.pendingSum = v.pendingSum.Sub(h)
		v.pendingRows--
		if err := v.pendBucket(before, nil, h, -1); err != nil {
			return err
		}
	}
	if rc.After != nil {
		after = &image{row: sqltypes.MakeRowTrusted(v.fields, rc.After), present: rc.AfterDataColumns, partialJSON: rc.JsonPartialValues}
		h, err := v.hash(after, before)
		if err != nil {
			return err
		}
		v.pendingSum = v.pendingSum.Add(h)
		v.pendingRows++
		if err := v.pendBucket(after, before, h, 1); err != nil {
			return err
		}
	}
	return nil
}

// hashedIndex returns the index of column i among the covered columns, as
// the hasher reads them.
func (v *value) hashedIndex(i int) int {
	n := 0
	for _, c := range v.cols[:i] {
		if c.covered {
			n++
		}
	}
	return n
}

func (v *value) tooManyBuckets() error {
	return vterrors.Errorf(vtrpcpb.Code_RESOURCE_EXHAUSTED, "table %s: more than %d buckets of width %d; use a wider bucket width", v.table, MaxBuckets, v.bk.width)
}

// pendBucket adds h, with sign, to the pending change of the bucket that
// holds im's row. A column the after image im leaves out is base's.
func (v *value) pendBucket(im, base *image, h rowhash.Sum, sign int64) error {
	if v.bk == nil {
		return nil
	}
	k, err := v.bk.keyOf(func(i int) (sqltypes.Value, bool) {
		j := v.streamIdx[i]
		switch {
		case im.has(j):
			return im.row[j], true
		case base != nil && base.has(j):
			return base.row[j], true
		}
		return sqltypes.Value{}, false
	})
	if errors.Is(err, errLacksBucketColumn) {
		return maintained.RowImageError(vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "table %s: a row image lacks a bucket column of %s", v.table, v.bk.name))
	}
	if err != nil {
		return vterrors.Wrapf(err, "table %s: bucket column %s", v.table, v.bk.name)
	}
	b := v.pendingBuckets[k]
	if b == nil {
		b = &bucket{}
		v.pendingBuckets[k] = b
	}
	if sign > 0 {
		b.sum = b.sum.Add(h)
	} else {
		b.sum = b.sum.Sub(h)
	}
	b.rows += sign
	return nil
}

// image is one row image of a row change.
type image struct {
	row []sqltypes.Value
	// present has a bit set for each column the image holds, in stream
	// order. Nil means every column.
	present *binlogdatapb.RowChange_Bitmap
	// partialJSON has a bit set for each JSON column of the image whose
	// value is a diff (see binlog.DecodeBinaryJSONDiff) rather than a
	// document. Its bits count only the JSON columns the image holds.
	partialJSON *binlogdatapb.RowChange_Bitmap
}

func (im *image) has(j int) bool {
	return im.present == nil || bitSet(im.present, j)
}

func bitSet(b *binlogdatapb.RowChange_Bitmap, i int) bool {
	return i/8 < len(b.Cols) && b.Cols[i/8]&(1<<(uint(i)&7)) != 0
}

// hash hashes the covered columns of im. For an after image, base is the
// before image: a column the after image leaves out didn't change, and a
// partial JSON value is a diff to apply to the column's old document.
func (v *value) hash(im, base *image) (rowhash.Sum, error) {
	var partialJSON []bool
	if im.partialJSON != nil {
		partialJSON = make([]bool, len(v.fields))
		k := 0
		for j, f := range v.fields {
			if f.Type == sqltypes.TypeJSON && im.has(j) {
				partialJSON[j] = bitSet(im.partialJSON, k)
				k++
			}
		}
	}

	var missing []string
	allBlobs := true
	n := 0
	for i, c := range v.cols {
		if !c.covered {
			continue
		}
		j := v.streamIdx[i]
		var val sqltypes.Value
		switch {
		case !im.has(j):
			if base == nil || !base.has(j) {
				missing = append(missing, c.Name)
				allBlobs = allBlobs && noBlobOmits(v.fields[j].Type)
				continue
			}
			val = base.row[j]
		case partialJSON != nil && partialJSON[j]:
			if base == nil || !base.has(j) || base.row[j].IsNull() {
				return rowhash.Sum{}, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
					"table %s: column %s has a partial JSON update without the document it updates", v.table, c.Name)
			}
			doc, err := applyJSONDiff(base.row[j].Raw(), im.row[j].Raw())
			if err != nil {
				return rowhash.Sum{}, vterrors.Wrapf(err, "table %s: column %s", v.table, c.Name)
			}
			val = sqltypes.MakeTrusted(sqltypes.TypeJSON, doc)
		default:
			val = im.row[j]
		}
		v.scratch[n] = val
		n++
	}
	if len(missing) > 0 {
		if allBlobs && v.coverage == CoverageFull {
			// binlog_row_image=NOBLOB: the next seed covers the table
			// partially, leaving those columns out.
			v.sawNoBlob()
		}
		return rowhash.Sum{}, maintained.RowImageError(vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"table %s: a row image lacks the values of %s", v.table, strings.Join(missing, ", ")))
	}
	return v.hasher.Hash(v.scratch)
}

func (v *value) CommitPending() error {
	v.sum = v.sum.Add(v.pendingSum)
	v.rows += v.pendingRows
	for k, d := range v.pendingBuckets {
		b := v.buckets[k]
		if b == nil {
			b = &bucket{}
			v.buckets[k] = b
		}
		b.sum, b.rows = b.sum.Add(d.sum), b.rows+d.rows
		if b.empty() {
			delete(v.buckets, k)
		}
	}
	v.DiscardPending()
	if v.bk != nil && len(v.buckets) > MaxBuckets {
		return v.tooManyBuckets()
	}
	return nil
}

func (v *value) DiscardPending() {
	v.pendingSum, v.pendingRows = rowhash.Sum{}, 0
	clear(v.pendingBuckets)
}

func (v *value) Truncate() error {
	v.sum, v.rows = rowhash.Sum{}, 0
	clear(v.buckets)
	v.DiscardPending()
	return nil
}

// Snapshot is a checksum as captured and displayed.
type Snapshot struct {
	// HashVersion is the rowhash.Version the sums were computed with:
	// sums of different versions can't be compared.
	HashVersion int `json:"hash_version"`
	// Sum is the sum of the covered columns' row hashes, as 32 hex digits.
	Sum string `json:"sum"`
	// Rows is the table's row count.
	Rows int64 `json:"rows"`
	// Coverage says whether every column is hashed.
	Coverage Coverage `json:"coverage"`
	// ExcludedColumns names the columns a partial checksum leaves out.
	ExcludedColumns []string `json:"excluded_columns,omitempty"`
	// BucketColumn and BucketWidth, or HashBuckets, say how Buckets split
	// the rows, if the checksum keeps buckets: for hash buckets,
	// BucketColumn reads hash(columns) mod HashBuckets. Buckets lists those
	// that hold rows, in key order.
	BucketColumn string   `json:"bucket_column,omitempty"`
	BucketWidth  uint64   `json:"bucket_width,omitempty"`
	HashBuckets  uint64   `json:"hash_buckets,omitempty"`
	Buckets      []Bucket `json:"buckets,omitempty"`
}

func (v *value) Snapshot() any {
	s := Snapshot{HashVersion: rowhash.Version, Sum: v.sum.String(), Rows: v.rows, Coverage: v.coverage}
	for _, c := range v.cols {
		if !c.covered {
			s.ExcludedColumns = append(s.ExcludedColumns, c.Name)
		}
	}
	if v.bk != nil {
		s.BucketColumn, s.BucketWidth, s.HashBuckets = v.bk.name, v.bk.width, v.bk.n
		keys := slices.Sorted(maps.Keys(v.buckets))
		s.Buckets = make([]Bucket, len(keys))
		for i, k := range keys {
			lo, hi := v.bk.bounds(k)
			b := v.buckets[k]
			s.Buckets[i] = Bucket{Lo: lo, Hi: hi, Sum: b.sum.String(), Rows: b.rows}
		}
	}
	return s
}
