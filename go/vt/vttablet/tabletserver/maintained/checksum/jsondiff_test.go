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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/json"
)

// Binary JSON values, as a diff carries them.
var (
	binInt7    = []byte{5, 7, 0}
	binStrX    = []byte{12, 1, 'x'}
	binNull    = []byte{4, 0}
	binObjAB   = []byte{0, 1, 0, 14, 0, 11, 0, 1, 0, 12, 12, 0, 97, 1, 98}
	binArr12   = []byte{2, 2, 0, 10, 0, 5, 1, 0, 5, 2, 0}
	opReplace  = byte(0)
	opInsert   = byte(1)
	opRemove   = byte(2)
	lenPrefix  = func(b []byte) []byte { return append([]byte{byte(len(b))}, b...) }
	jsonDiffOf = func(ops ...[]byte) []byte {
		var out []byte
		for _, o := range ops {
			out = append(out, o...)
		}
		return out
	}
)

func set(op byte, path string, value []byte) []byte {
	out := append([]byte{op}, lenPrefix([]byte(path))...)
	return append(out, lenPrefix(value)...)
}

func remove(path string) []byte {
	return append([]byte{opRemove}, lenPrefix([]byte(path))...)
}

// canonical reformats a JSON document so documents compare by value.
func canonical(t *testing.T, doc string) string {
	t.Helper()
	var p json.Parser
	v, err := p.Parse(doc)
	require.NoError(t, err, doc)
	return string(v.MarshalTo(nil))
}

func TestApplyJSONDiff(t *testing.T) {
	for _, tc := range []struct {
		name   string
		before string
		diff   []byte
		want   string
	}{
		{"unchanged", `{"a": 1}`, nil, `{"a": 1}`},
		{"null document", `{"a": 1}`, binNull, `null`},
		{"replace member", `{"a": 1, "b": 2}`, set(opReplace, "$.a", binInt7), `{"a": 7, "b": 2}`},
		{"insert member", `{"a": 1}`, set(opInsert, "$.c", binStrX), `{"a": 1, "c": "x"}`},
		{"remove member", `{"a": 1, "b": 2}`, remove("$.b"), `{"a": 1}`},
		{"nested", `{"a": {"b": [1, 2, 3]}}`, set(opReplace, "$.a.b[1]", binObjAB), `{"a": {"b": [1, {"a": "b"}, 3]}}`},
		{"remove array element", `[1, 2, 3]`, remove("$[0]"), `[2, 3]`},
		{"remove one of equal literals", `{"a": [false, false, 9]}`, remove("$.a[0]"), `{"a": [false, 9]}`},
		{"replace a literal with an equal one", `{"a": true}`, set(opReplace, "$.a", []byte{4, 1}), `{"a": true}`},
		{"insert array element", `{"a": [1, 3]}`, set(opInsert, "$.a[1]", binInt7), `{"a": [1, 7, 3]}`},
		{"append array element", `{"a": [1]}`, set(opInsert, "$.a[1]", binInt7), `{"a": [1, 7]}`},
		{"insert into root array", `[1]`, set(opInsert, "$[0]", binStrX), `["x", 1]`},
		{"insert past the end appends", `{"a": [1]}`, set(opInsert, "$.a[5]", binInt7), `{"a": [1, 7]}`},
		{"replace root", `{"a": 1}`, set(opReplace, "$", binArr12), `[1, 2]`},
		{"quoted member", `{"a b": 1}`, set(opReplace, `$."a b"`, binInt7), `{"a b": 7}`},
		{"several in order", `{"a": 1, "d": [5, 6]}`, jsonDiffOf(
			set(opReplace, "$.a", binInt7), remove("$.d[0]"), set(opInsert, "$.e", binStrX), set(opInsert, "$.d[1]", binNull),
		), `{"a": 7, "d": [6, null], "e": "x"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := applyJSONDiff([]byte(tc.before), tc.diff)
			require.NoError(t, err)
			assert.Equal(t, canonical(t, tc.want), canonical(t, string(got)))
		})
	}
}

// TestApplyJSONDiffInexact checks that a diff that doesn't fit the document
// fails, rather than being applied some other way.
func TestApplyJSONDiffInexact(t *testing.T) {
	for _, tc := range []struct {
		name   string
		before string
		diff   []byte
	}{
		{"replace a missing member", `{"a": 1}`, set(opReplace, "$.b", binInt7)},
		{"remove a missing member", `{"a": 1}`, remove("$.b")},
		{"insert an existing member", `{"a": 1}`, set(opInsert, "$.a", binInt7)},
		{"insert under a missing parent", `{"a": 1}`, set(opInsert, "$.b.c", binInt7)},
		{"insert into a non-array", `{"a": 1}`, set(opInsert, "$.a[0]", binInt7)},
		{"replace through a scalar's wrapping", `{"a": 1}`, set(opReplace, "$.a[0]", binInt7)},
		{"wildcard", `{"a": 1}`, set(opReplace, "$.*", binInt7)},
		{"range", `[1, 2]`, remove("$[0 to 1]")},
		{"remove the root", `{"a": 1}`, remove("$")},
		{"insert at last", `[1]`, set(opInsert, "$[last]", binInt7)},
		{"invalid path", `{"a": 1}`, set(opReplace, "a", binInt7)},
		{"invalid document", `{"a": `, set(opReplace, "$.a", binInt7)},
		{"invalid diff", `{"a": 1}`, []byte{9}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := applyJSONDiff([]byte(tc.before), tc.diff)
			require.Error(t, err)
		})
	}
}
