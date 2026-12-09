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

package engine

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"

	"vitess.io/vitess/go/mysql/sqlerror"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vterrors"
)

// TestIsSettingRejection checks each MySQL code that refuses a setting, as a
// tablet reports it, and errors that leave the outcome unknown.
func TestIsSettingRejection(t *testing.T) {
	for _, code := range []sqlerror.ErrorCode{
		sqlerror.ERUnknownSystemVariable,
		sqlerror.ERWrongValueForVar,
		sqlerror.ERWrongTypeForVar,
		sqlerror.ERUnknownTimeZone,
		sqlerror.ERVariableNotSettableInTransaction,
	} {
		err := vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "target: ks.-80.primary: refused (errno %d) (sqlstate HY000)", code)
		assert.True(t, IsSettingRejection(err), "%d", code)
		assert.False(t, mayHaveApplied(err), "%d", code)
	}
	for _, err := range []error{
		vterrors.New(vtrpcpb.Code_DEADLINE_EXCEEDED, "context deadline exceeded"),
		errors.New("some error"),
		sqlerror.NewSQLError(sqlerror.ERDupEntry, sqlerror.SSUnknownSQLState, "duplicate"),
	} {
		assert.False(t, IsSettingRejection(err), "%v", err)
		assert.True(t, mayHaveApplied(err), "%v", err)
	}
	lost := sqlerror.NewSQLError(sqlerror.CRServerLost, sqlerror.SSUnknownSQLState, "lost connection")
	assert.False(t, mayHaveApplied(lost))
	assert.False(t, IsSettingRejection(nil))
}
