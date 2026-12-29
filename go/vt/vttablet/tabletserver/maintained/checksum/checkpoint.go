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

package checksum

import (
	"encoding/json"

	"vitess.io/vitess/go/mysql/collations"
	querypb "vitess.io/vitess/go/vt/proto/query"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/rowhash"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/maintained"
)

var _ maintained.CheckpointMaintainer = (*Maintainer)(nil)

// checkpoint is a value's committed state, and the columns it was seeded
// with, which Decode builds the hasher and bucketer from again. The stream
// then binds the value to the table's columns as it describes them, which
// fails if they changed.
type checkpoint struct {
	// HashVersion is the rowhash.Version the sums were computed with. A
	// checkpoint of another version is refused, and the value seeded anew.
	HashVersion  int                `json:"hash_version"`
	Table        string             `json:"table"`
	Coverage     Coverage           `json:"coverage"`
	Columns      []checkpointColumn `json:"columns"`
	Sum          rowhash.Sum        `json:"sum"`
	Rows         int64              `json:"rows"`
	BucketColumn string             `json:"bucket_column,omitempty"`
	BucketWidth  uint64             `json:"bucket_width,omitempty"`
	// HashBuckets and KeyColumns are a hash-bucketed checksum's.
	HashBuckets uint64             `json:"hash_buckets,omitempty"`
	KeyColumns  []string           `json:"key_columns,omitempty"`
	Buckets     []checkpointBucket `json:"buckets,omitempty"`
}

type checkpointColumn struct {
	Name      string        `json:"name"`
	Type      querypb.Type  `json:"type"`
	Collation collations.ID `json:"collation"`
	PK        bool          `json:"pk"`
	Covered   bool          `json:"covered"`
}

type checkpointBucket struct {
	Key  uint64      `json:"key"`
	Sum  rowhash.Sum `json:"sum"`
	Rows int64       `json:"rows"`
}

// Encode is maintained.CheckpointMaintainer.Encode.
func (m *Maintainer) Encode(_ maintained.Spec, mv maintained.Value) ([]byte, error) {
	v := mv.(*value)
	c := checkpoint{HashVersion: rowhash.Version, Table: v.table, Coverage: v.coverage, Sum: v.sum, Rows: v.rows}
	for _, col := range v.cols {
		c.Columns = append(c.Columns, checkpointColumn{Name: col.Name, Type: col.Type, Collation: col.Collation, PK: col.pk, Covered: col.covered})
	}
	switch {
	case v.bk != nil && v.bk.hashed():
		c.HashBuckets = v.bk.n
		for _, i := range v.bk.pk {
			c.KeyColumns = append(c.KeyColumns, v.cols[i].Name)
		}
	case v.bk != nil:
		c.BucketColumn, c.BucketWidth = v.bk.name, v.bk.width
	}
	if v.bk != nil {
		for k, b := range v.buckets {
			c.Buckets = append(c.Buckets, checkpointBucket{Key: k, Sum: b.sum, Rows: b.rows})
		}
	}
	return json.Marshal(c)
}

// Decode is maintained.CheckpointMaintainer.Decode. It refuses a checkpoint
// of another hash version, table, bucket width or number of hash buckets. A value keeps the coverage it was
// seeded with: a full one that the stream then sends partial rows to is
// invalidated, and seeded anew with partial coverage, as it would be
// without a checkpoint.
func (m *Maintainer) Decode(spec maintained.Spec, data []byte) (maintained.Value, error) {
	var c checkpoint
	if err := json.Unmarshal(data, &c); err != nil {
		return nil, err
	}
	s, ok := spec.(Spec)
	switch {
	case !ok:
		return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "not a checksum spec: %T", spec)
	case c.HashVersion != rowhash.Version:
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "a checkpoint of hash version %d, not %d", c.HashVersion, rowhash.Version)
	case c.Table != s.Table:
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "a checkpoint of table %s, not %s", c.Table, s.Table)
	case c.BucketWidth != s.BucketWidth:
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "a checkpoint with bucket width %d, not %d", c.BucketWidth, s.BucketWidth)
	case c.HashBuckets != s.HashBuckets:
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "a checkpoint with %d hash buckets, not %d", c.HashBuckets, s.HashBuckets)
	}
	cols := make([]column, len(c.Columns))
	for i, col := range c.Columns {
		cols[i] = column{pk: col.PK, covered: col.Covered}
		cols[i].Name, cols[i].Type, cols[i].Collation = col.Name, col.Type, col.Collation
	}
	v, err := newValue(c.Table, cols, c.Coverage, func() { m.sawNoBlob(c.Table) })
	if err != nil {
		return nil, err
	}
	v.sum, v.rows = c.Sum, c.Rows
	if c.BucketWidth > 0 || c.HashBuckets > 0 {
		if c.HashBuckets > 0 {
			v.bk, err = newHashBucketer(c.Table, cols, c.KeyColumns, c.HashBuckets)
		} else {
			v.bk, err = newBucketer(c.Table, cols, c.BucketColumn, c.BucketWidth)
		}
		if err != nil {
			return nil, err
		}
		v.buckets = make(map[uint64]*bucket, len(c.Buckets))
		v.pendingBuckets = make(map[uint64]*bucket)
		for _, b := range c.Buckets {
			v.buckets[b.Key] = &bucket{sum: b.Sum, rows: b.Rows}
		}
	}
	return v, nil
}
