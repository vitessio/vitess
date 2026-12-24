/*
Copyright 2023 The Vitess Authors.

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

package cli

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestVtcomboMysqldReadSemiSyncEnabledDoesNotConsultSharedMySQL(t *testing.T) {
	// Leave the embedded daemon nil so an accidental delegation fails the test.
	mysqld := &vtcomboMysqld{}
	source, replica, err := mysqld.ReadSemiSyncEnabled(t.Context())
	require.NoError(t, err)
	assert.False(t, source)
	assert.False(t, replica)
}
