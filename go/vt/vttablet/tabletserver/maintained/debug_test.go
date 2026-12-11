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
	"github.com/stretchr/testify/require"
)

func TestParseKey(t *testing.T) {
	k, err := parseKey("checksum/t1")
	require.NoError(t, err)
	assert.Equal(t, Key{Kind: "checksum", Table: "t1"}, k)
	k, err = parseKey("kind/t1/id")
	require.NoError(t, err)
	assert.Equal(t, Key{Kind: "kind", Table: "t1", ID: "id"}, k)
	for _, bad := range []string{"", "checksum", "checksum/", "/t1", "a/b/c/d"} {
		_, err := parseKey(bad)
		assert.Error(t, err, bad)
	}
}
