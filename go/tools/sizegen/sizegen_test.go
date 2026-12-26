/*
Copyright 2021 The Vitess Authors.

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

package main

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFullGeneration(t *testing.T) {
	// SharedAlias is another name for Shared, so passing either must generate the same files.
	for _, shared := range []string{"Shared", "SharedAlias"} {
		t.Run(shared, func(t *testing.T) {
			result, err := GenerateSizeHelpers([]string{"./integration/..."}, []string{"vitess.io/vitess/go/tools/sizegen/integration.*"}, []string{"vitess.io/vitess/go/tools/sizegen/integration." + shared})
			require.NoError(t, err)

			verifyErrors := VerifyFilesOnDisk(result)
			require.Empty(t, verifyErrors)

			for _, file := range result {
				contents := fmt.Sprintf("%#v", file)
				require.Contains(t, contents, "http://www.apache.org/licenses/LICENSE-2.0")
				require.Contains(t, contents, "type cachedObject interface")
				require.Contains(t, contents, "//go:nocheckptr")
			}
		})
	}
}

// TestSharedTypesExtendDefaults checks that the shared types given to sizegen add to the default shared types
// rather than replace them, so that passing --shared doesn't charge the default ones to every holder again.
func TestSharedTypesExtendDefaults(t *testing.T) {
	sizegen := newSizegen(nil, nil, []string{"vitess.io/vitess/go/tools/sizegen/integration.Shared"})
	for _, name := range defaultSharedTypes {
		require.True(t, sizegen.shared[name], name)
	}
	require.True(t, sizegen.shared["vitess.io/vitess/go/tools/sizegen/integration.Shared"])
}
