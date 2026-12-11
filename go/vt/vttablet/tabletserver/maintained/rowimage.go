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

import binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"

// RowImageError marks err, returned by Value.OnRow, as caused by a row
// change that lacks column values the value needs, such as a MINIMAL row
// image. The instance is invalidated with ReasonRowImage rather than
// ReasonRow, and reseeded with the usual backoff after a quick invalidation,
// so a session that keeps logging such images can't keep reseeding it.
func RowImageError(err error) error {
	if err == nil {
		return nil
	}
	return &rowImageError{err}
}

type rowImageError struct{ err error }

func (e *rowImageError) Error() string { return e.err.Error() }
func (e *rowImageError) Unwrap() error { return e.err }

// Partial reports whether a row change lacks some column values: when
// binlog_row_image=NOBLOB left out BLOB/TEXT/JSON columns, when a session's
// binlog_row_image=MINIMAL logged only the key in the before image or only the
// changed columns in the after image, or when a JSON column's after value is a
// PARTIAL_JSON diff rather than a document. A maintainer that reads column
// values must not treat such a row change as whole.
func Partial(rc *binlogdatapb.RowChange) bool {
	return !covered(rc.BeforeDataColumns) || !covered(rc.AfterDataColumns) || !empty(rc.JsonPartialValues)
}

// covered reports whether b has a bit set for every column. The stream sends
// no bitmap when every column is present.
func covered(b *binlogdatapb.RowChange_Bitmap) bool {
	if b == nil {
		return true
	}
	for i := range int(b.Count) {
		if !bit(b, i) {
			return false
		}
	}
	return true
}

// empty reports whether b has no bit set.
func empty(b *binlogdatapb.RowChange_Bitmap) bool {
	if b == nil {
		return true
	}
	for i := range int(b.Count) {
		if bit(b, i) {
			return false
		}
	}
	return true
}

// bit reads bit i of b, in the layout of mysql.Bitmap. A bit beyond the bytes
// sent is unset.
func bit(b *binlogdatapb.RowChange_Bitmap, i int) bool {
	if i/8 >= len(b.Cols) {
		return false
	}
	return b.Cols[i/8]&(1<<(uint(i)&7)) != 0
}
