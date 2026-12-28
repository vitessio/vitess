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

// TestIsSettingRejection checks that any error MySQL returns, as a tablet
// reports it, refuses a setting, and that errors that never came back from
// MySQL leave the outcome unknown.
func TestIsSettingRejection(t *testing.T) {
	for _, code := range []sqlerror.ErrorCode{
		sqlerror.ERUnknownSystemVariable,
		sqlerror.ERWrongValueForVar,
		sqlerror.ERWrongTypeForVar,
		sqlerror.ERUnknownTimeZone,
		sqlerror.ERVariableNotSettableInTransaction,
		sqlerror.ERSpecifiedAccessDenied,
	} {
		err := vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "target: ks.-80.primary: refused (errno %d) (sqlstate HY000)", code)
		assert.True(t, IsSettingRejection(err), "%d", code)
		assert.False(t, mayHaveApplied(err), "%d", code)
	}
	assert.True(t, IsSettingRejection(sqlerror.NewSQLError(sqlerror.ERDupEntry, sqlerror.SSUnknownSQLState, "duplicate")))
	for _, err := range []error{
		vterrors.New(vtrpcpb.Code_DEADLINE_EXCEEDED, "context deadline exceeded"),
		vterrors.New(vtrpcpb.Code_PERMISSION_DENIED, "table acl error"),
		vterrors.New(vtrpcpb.Code_RESOURCE_EXHAUSTED, "resource pool timed out"),
		vterrors.New(vtrpcpb.Code_CANCELED, "(errno 3024) (sqlstate HY000): Query execution was interrupted, maximum statement execution time exceeded before execution started"),
		vterrors.New(vtrpcpb.Code_CANCELED, "(errno 1317) (sqlstate 70100): Query execution was interrupted, elapsed time: 1s, killing connection ID 7"),
		vterrors.New(vtrpcpb.Code_UNAVAILABLE, "server shutdown in progress (errno 1053) (sqlstate 08S01)"),
		vterrors.New(vtrpcpb.Code_UNKNOWN, "unknown (errno 1105) (sqlstate HY000)"),
		errors.New("some error"),
	} {
		assert.False(t, IsSettingRejection(err), "%v", err)
		assert.True(t, mayHaveApplied(err), "%v", err)
	}
	for _, code := range []sqlerror.ErrorCode{sqlerror.CRServerLost, sqlerror.CRServerGone, sqlerror.CRMalformedPacket} {
		err := vterrors.Errorf(vtrpcpb.Code_UNAVAILABLE, "conn error (errno %d) (sqlstate HY000)", code)
		assert.False(t, IsSettingRejection(err), "%d", code)
	}
	// MySQL's own 1317 and 3024, as vttablet writes them, when vttablet kills
	// the query or MySQL's statement time limit stops it
	for _, err := range []error{
		vterrors.New(vtrpcpb.Code_CANCELED, `target: ks.-80.primary: vttablet: Query execution was interrupted (errno 1317) (sqlstate 70100) (CallerID: user): Sql: "set time_zone = '+01:00'", BindVars: {}`),
		vterrors.New(vtrpcpb.Code_DEADLINE_EXCEEDED, `target: ks.-80.primary: vttablet: Query execution was interrupted, maximum statement execution time exceeded (errno 3024) (sqlstate HY000) (CallerID: user): Sql: "set time_zone = '+01:00'", BindVars: {}`),
	} {
		assert.False(t, IsSettingRejection(err), "%v", err)
		assert.True(t, mayHaveApplied(err), "%v", err)
	}
	lost := sqlerror.NewSQLError(sqlerror.CRServerLost, sqlerror.SSUnknownSQLState, "lost connection")
	assert.False(t, mayHaveApplied(lost))
	assert.False(t, IsSettingRejection(nil))

	// MySQL's message quotes the refused value, so a number in it isn't the
	// error's
	echoed := vterrors.New(vtrpcpb.Code_INVALID_ARGUMENT, `target: ks.-80.primary: vttablet: Unknown or incorrect time zone: '(errno 2013) (sqlstate HY000)' (errno 1298) (sqlstate HY000) (CallerID: user): Sql: "set time_zone = '(errno 2013) (sqlstate HY000)'", BindVars: {}`)
	assert.True(t, IsSettingRejection(echoed))
	assert.Equal(t, sqlerror.ERUnknownTimeZone, SettingErrorCode(echoed))
	assert.False(t, wasConnectionClosed(echoed))
	assert.False(t, mayHaveApplied(echoed))
	lostAfterEcho := vterrors.New(vtrpcpb.Code_UNAVAILABLE, `target: ks.-80.primary: vttablet: Lost connection to MySQL server during query '(errno 1298) (sqlstate HY000)' (errno 2013) (sqlstate HY000) (CallerID: user): Sql: "set time_zone = '(errno 1298) (sqlstate HY000)'", BindVars: {}`)
	assert.False(t, IsSettingRejection(lostAfterEcho))
	assert.True(t, wasConnectionClosed(lostAfterEcho))
}
