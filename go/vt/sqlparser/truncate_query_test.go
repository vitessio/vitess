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

package sqlparser

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestTruncateQuery(t *testing.T) {
	tests := []struct {
		query string
		max   int
		want  string
	}{
		{
			query: "select 111",
			max:   2,
			want:  "select 111",
		},
		{
			query: "select 1111",
			max:   2,
			want:  " [TRUNCATED]",
		},
		{
			query: "select 11111",
			max:   2,
			want:  " [TRUNCATED]",
		},
		{
			query: "select * from test where name = 'abc'",
			max:   30,
			want:  "select * from test [TRUNCATED]",
		},
		{
			query: "select * from test where name = 'abc'",
			max:   1005,
			want:  "select * from test where name = 'abc'",
		},
		// Exercise byte limits on either side of the multibyte character.
		{
			query: "select 'éclair délicieux'",
			max:   20,
			want:  "select ' [TRUNCATED]",
		},
		{
			query: "select 'éclair délicieux'",
			max:   21,
			want:  "select ' [TRUNCATED]",
		},
		{
			query: "select 'éclair délicieux'",
			max:   22,
			want:  "select 'é [TRUNCATED]",
		},
		{
			query: "select 'éclair délicieux'",
			max:   23,
			want:  "select 'éc [TRUNCATED]",
		},
		{
			query: "select 'éclair délicieux'",
			max:   24,
			want:  "select 'écl [TRUNCATED]",
		},
		{
			query: "select _binary'\x80\x80\x80\x80\x80\x80\x80\x80 trailing bytes'",
			max:   33,
			want:  "select _binary'\x80\x80\x80 [TRUNCATED]",
		},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("%s-%d", tt.query, tt.max), func(t *testing.T) {
			assert.Equalf(t, tt.want, TruncateQuery(tt.query, tt.max), "TruncateQuery(%v, %v)", tt.query, tt.max)
		})
	}
}
