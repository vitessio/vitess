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
	"testing"

	"github.com/stretchr/testify/assert"

	"vitess.io/vitess/go/mysql"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
)

func bitmap(count int, set ...int) *binlogdatapb.RowChange_Bitmap {
	b := mysql.NewServerBitmap(count)
	for _, i := range set {
		b.Set(i, true)
	}
	return &binlogdatapb.RowChange_Bitmap{Count: int64(b.Count()), Cols: b.Bits()}
}

func TestPartial(t *testing.T) {
	for _, tc := range []struct {
		name string
		rc   *binlogdatapb.RowChange
		want bool
	}{
		{"no bitmaps", &binlogdatapb.RowChange{}, false},
		{"full before", &binlogdatapb.RowChange{BeforeDataColumns: bitmap(10, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9)}, false},
		{"full after", &binlogdatapb.RowChange{AfterDataColumns: bitmap(3, 0, 1, 2)}, false},
		{"before misses a column", &binlogdatapb.RowChange{BeforeDataColumns: bitmap(3, 0, 2)}, true},
		{"before misses the ninth column", &binlogdatapb.RowChange{BeforeDataColumns: bitmap(9, 0, 1, 2, 3, 4, 5, 6, 7)}, true},
		{"after misses a column", &binlogdatapb.RowChange{AfterDataColumns: bitmap(3, 1, 2)}, true},
		{"short bitmap bytes", &binlogdatapb.RowChange{AfterDataColumns: &binlogdatapb.RowChange_Bitmap{Count: 9, Cols: []byte{0xff}}}, true},
		{"json bitmap with no partial value", &binlogdatapb.RowChange{JsonPartialValues: bitmap(2)}, false},
		{"partial json value", &binlogdatapb.RowChange{JsonPartialValues: bitmap(2, 1)}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, Partial(tc.rc))
		})
	}
}
