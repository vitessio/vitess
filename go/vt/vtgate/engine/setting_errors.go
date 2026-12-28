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

// IsSettingRejection reports whether MySQL refused a set with err. MySQL
// checks every assignment of a set before it applies any, and an error in
// that check applies none, which is how MySQL refuses a variable or its
// value. So an error MySQL returns is a refusal, except these, which leave
// the outcome of the set unknown:
//   - a client error, 2000 to 2999, such as a lost connection;
//   - an interrupted or timed-out query, which vttablet also reports when it
//     kills a query or gives up on one before it runs;
//   - a server shutdown, and an unknown error.
//
// An error with no MySQL error number, such as one vtgate or vttablet makes
// itself, never reached MySQL, so its outcome is unknown too.
func IsSettingRejection(err error) bool {
	if err == nil {
		return false
	}
	code, ok := sqlerror.ErrorNumber(err)
	switch {
	case !ok:
		return false
	case code >= sqlerror.CRUnknownError && code < sqlerror.CRUnknownError+1000:
		return false
	case code == sqlerror.ERQueryInterrupted, code == sqlerror.ERQueryTimeout,
		code == sqlerror.ERServerShutdown, code == sqlerror.ERUnknownError:
		return false
	}
	return true
}

// SettingErrorCode returns the MySQL error number err carries, read so that
// a number quoted in MySQL's message, such as from a refused value, doesn't
// count, or ERUnknownError when it carries none.
func SettingErrorCode(err error) sqlerror.ErrorCode {
	if code, ok := sqlerror.ErrorNumber(err); ok {
		return code
	}
	return sqlerror.ERUnknownError
}

// wasConnectionClosed reports whether err means the tablet lost the
// connection, so vtgate never uses it again. It is the check of
// wasConnectionClosed in the vtgate package, except that a MySQL error
// number in err's text is read as SettingErrorCode reads it.
func wasConnectionClosed(err error) bool {
	code, ok := sqlerror.ErrorNumber(err)
	if !ok {
		code = sqlerror.NewSQLErrorFromError(err).(*sqlerror.SQLError).Number()
	}
	switch code {
	case sqlerror.CRServerGone, sqlerror.CRServerLost:
		return true
	case sqlerror.ERQueryInterrupted:
		return vterrors.TxClosed.MatchString(err.Error())
	default:
		return false
	}
}
