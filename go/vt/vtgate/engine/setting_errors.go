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
	"regexp"

	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/vt/vterrors"
)

// mysqlErrno matches the errno and SQLSTATE that vttablet writes into an
// error that MySQL returned. vtgate's and vttablet's own errors don't carry
// it, so they never reached MySQL.
var mysqlErrno = regexp.MustCompile(`\(errno [0-9]+\) \(sqlstate [0-9a-zA-Z]{5}\)`)

// IsSettingRejection reports whether MySQL refused a set with err. MySQL
// applies none of a set's assignments when it returns an error, so any error
// it returns is a refusal, except these, which leave the outcome of the set
// unknown:
//   - a client error, 2000 to 2999, such as a lost connection;
//   - an interrupted or timed-out query, which vttablet also reports when it
//     kills a query or gives up on one before it runs;
//   - a server shutdown, and an unknown error.
func IsSettingRejection(err error) bool {
	if err == nil || !mysqlErrno.MatchString(err.Error()) {
		return false
	}
	switch code := SettingErrorCode(err); {
	case code >= sqlerror.CRUnknownError && code < sqlerror.CRUnknownError+1000:
		return false
	case code == sqlerror.ERQueryInterrupted, code == sqlerror.ERQueryTimeout,
		code == sqlerror.ERServerShutdown, code == sqlerror.ERUnknownError:
		return false
	}
	return true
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
