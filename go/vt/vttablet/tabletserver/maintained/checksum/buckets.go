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
	"math"
	"strconv"
	"strings"

	"vitess.io/vitess/go/sqltypes"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/rowhash"
)

// MaxBuckets bounds the buckets of one checksum. A seed or a commit that
// would need more fails, so the checksum stops serving until it is admitted
// with a wider bucket width.
const MaxBuckets = 4096

// Bucket is the checksum of the rows whose leading primary key column is in
// [Lo, Hi], as captured and displayed.
type Bucket struct {
	Lo   string `json:"lo"`
	Hi   string `json:"hi"`
	Sum  string `json:"sum"`
	Rows int64  `json:"rows"`
}

// bucket is the running sum of one bucket.
type bucket struct {
	sum  rowhash.Sum
	rows int64
}

func (b *bucket) empty() bool { return b.rows == 0 && b.sum.IsZero() }

// bucketer splits a table's rows into ranges of its leading primary key
// column, an integer column: [k*width, (k+1)*width) for each integer k,
// clamped to the column type's range. Bucket keys are ordered like the
// ranges they name, for signed and unsigned columns alike.
type bucketer struct {
	// col is the bucket column's index in the value's columns.
	col    int
	name   string
	width  uint64
	signed bool
}

func newBucketer(table string, cols []column, name string, width uint64) (*bucketer, error) {
	for i, c := range cols {
		if !strings.EqualFold(c.Name, name) {
			continue
		}
		b := &bucketer{col: i, name: name, width: width, signed: sqltypes.IsSigned(c.Type)}
		switch {
		case !b.signed && !sqltypes.IsUnsigned(c.Type):
			return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "table %s: bucket column %s has type %v; buckets need an integer column", table, name, c.Type)
		case width == 0:
			return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "table %s: the bucket width is zero", table)
		case b.signed && width > math.MaxInt64:
			return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "table %s: bucket width %d is too wide for the signed column %s", table, width, name)
		}
		return b, nil
	}
	return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "table %s: bucket column %s is not in the table", table, name)
}

// key returns the key of the bucket that holds v.
func (b *bucketer) key(v sqltypes.Value) (uint64, error) {
	if b.signed {
		n, err := v.ToInt64()
		if err != nil {
			return 0, err
		}
		return signedKey(b.signedLo(n)), nil
	}
	u, err := v.ToUint64()
	if err != nil {
		return 0, err
	}
	return u - u%b.width, nil
}

// signedLo returns the low bound of the bucket that holds n.
func (b *bucketer) signedLo(n int64) int64 {
	w := int64(b.width)
	r := n % w
	if r >= 0 {
		return n - r
	}
	// n < 0 and not a multiple of w: the bucket starts at the multiple
	// below n, or at MinInt64 if that's out of range.
	if m := n - r; m < math.MinInt64+w {
		return math.MinInt64
	} else {
		return m - w
	}
}

func signedKey(lo int64) uint64 { return uint64(lo) ^ (1 << 63) }

// bounds returns the range, inclusive, of the bucket with key k.
func (b *bucketer) bounds(k uint64) (lo, hi string) {
	if b.signed {
		l := int64(k ^ (1 << 63))
		w := int64(b.width)
		var h int64
		switch r := l % w; {
		case r != 0:
			// The first bucket, clamped to MinInt64.
			h = l - r - 1
		case l > math.MaxInt64-(w-1):
			h = math.MaxInt64
		default:
			h = l + (w - 1)
		}
		return strconv.FormatInt(l, 10), strconv.FormatInt(h, 10)
	}
	h := uint64(math.MaxUint64)
	if k <= math.MaxUint64-(b.width-1) {
		h = k + (b.width - 1)
	}
	return strconv.FormatUint(k, 10), strconv.FormatUint(h, 10)
}
