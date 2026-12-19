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
	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/vt/vterrors"
)

// IsSettingRejection reports whether err is MySQL refusing a variable's
// value or the variable itself: an unknown variable, a wrong value or type,
// an unknown time zone, or a variable it refuses inside a transaction.
// Any other error leaves the outcome of a set unknown.
func IsSettingRejection(err error) bool {
	if err == nil {
		return false
	}
	switch SettingErrorCode(err) {
	case sqlerror.ERUnknownSystemVariable, sqlerror.ERWrongValueForVar, sqlerror.ERWrongTypeForVar,
		sqlerror.ERUnknownTimeZone, sqlerror.ERVariableNotSettableInTransaction:
		return true
	}
	return false
}

// SettingErrorCode returns the MySQL error code err carries.
func SettingErrorCode(err error) sqlerror.ErrorCode {
	return sqlerror.NewSQLErrorFromError(err).(*sqlerror.SQLError).Number()
}

// wasConnectionClosed reports whether err means the tablet lost the
// connection, so vtgate never uses it again. It is the same check as
// wasConnectionClosed in the vtgate package.
func wasConnectionClosed(err error) bool {
	sqlErr := sqlerror.NewSQLErrorFromError(err).(*sqlerror.SQLError)
	message := sqlErr.Error()

	switch sqlErr.Number() {
	case sqlerror.CRServerGone, sqlerror.CRServerLost:
		return true
	case sqlerror.ERQueryInterrupted:
		return vterrors.TxClosed.MatchString(message)
	default:
		return false
	}
}
