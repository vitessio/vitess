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

package vttest

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestTearDownAfterFailedSetup checks that TearDown can be called on a
// cluster whose Setup failed before it created the environment and the MySQL
// manager, as a caller that tears down whether Setup succeeded or not does.
func TestTearDownAfterFailedSetup(t *testing.T) {
	oldNewDefaultEnv := NewDefaultEnv
	t.Cleanup(func() { NewDefaultEnv = oldNewDefaultEnv })
	envErr := errors.New("no environment")
	// As defaultEnvFactory returns a failed NewLocalTestEnv: a nil
	// *LocalTestEnv in a non-nil Environment.
	NewDefaultEnv = func() (Environment, error) {
		var env *LocalTestEnv
		return env, envErr
	}

	db := &LocalCluster{}
	require.ErrorIs(t, db.Setup(), envErr)
	assert.NoError(t, db.TearDown())
}
