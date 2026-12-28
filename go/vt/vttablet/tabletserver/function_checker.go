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

package tabletserver

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"time"

	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/vt/dbconnpool"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/planbuilder"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/tabletenv"

	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

const (
	// functionCheckTimeout bounds one check: the wait for a slot, the connection and
	// its queries.
	functionCheckTimeout = 5 * time.Second

	// maxFunctionCheckConnections bounds the connections that checks hold at a time,
	// so that many new queries at once can't use up MySQL's connections.
	maxFunctionCheckConnections = 2

	// maxFunctionNameLength is MySQL's limit for an identifier, in characters. It also
	// bounds a client's function name in an error or a log.
	maxFunctionNameLength = 64

	// functionCheckSetupQuery runs before a check. Nobody can create a function in
	// information_schema, so with it as the default database MySQL finds no stored
	// function. In another database MySQL could find one, and the check would take it
	// for a function that MySQL has built in.
	functionCheckSetupQuery = "use information_schema"
)

// functionChecker tells stored functions from the functions that MySQL has built in or
// loaded. A stored function can read and write any table that its definer can, so table
// ACL can't tell what a statement that calls one accesses.
type functionChecker struct {
	env tabletenv.Env
	// enabled is false when neither strict table ACL nor its dry run is on. Nothing
	// uses the answers then, so MySQL isn't asked.
	enabled bool
	timeout time.Duration
	// connections holds an element for each connection in use.
	connections chan struct{}
	logger      *logutil.ThrottledLogger

	// mu is never held while MySQL is asked: forget runs under the schema engine's lock.
	mu sync.Mutex
	// builtIn holds the lowercase spellings of the names that MySQL has built in or
	// loaded, or that its grammar reserves. A client can't add to those names, and each
	// has three spellings at most, which bounds the map.
	builtIn map[string]struct{}
	// storedSeen is whether MySQL reported a stored function since the last forget.
	storedSeen bool
}

func newFunctionChecker(env tabletenv.Env) *functionChecker {
	config := env.Config()
	return &functionChecker{
		env:         env,
		enabled:     config.StrictTableACL || config.EnableTableACLDryRun,
		timeout:     functionCheckTimeout,
		connections: make(chan struct{}, maxFunctionCheckConnections),
		logger:      logutil.NewThrottledLogger("functionChecker", time.Second),
		builtIn:     make(map[string]struct{}),
	}
}

// firstStored returns the name of a stored function among the calls, or "" when there is
// none. A function that MySQL doesn't know counts as stored, since it can be created
// before the statement runs. The error means that MySQL gave no answer.
func (fc *functionChecker) firstStored(
	ctx context.Context, calls []planbuilder.FunctionCall,
) (string, error) {
	if !fc.enabled {
		return "", nil
	}
	for _, call := range calls {
		// Only a stored function can be called with a database name.
		if call.Qualifier != "" {
			return truncateFunctionName(call.Qualifier + "." + call.Name), nil
		}
		if !canBeBuiltIn(call.Name) {
			return truncateFunctionName(call.Name), nil
		}
	}
	calls = fc.skipBuiltIn(calls)
	if len(calls) == 0 {
		return "", nil
	}

	// Others can be waiting for the plan that this caller builds, so its cancellation
	// must not fail them. The timeout bounds the check instead.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), fc.timeout)
	defer cancel()
	select {
	case fc.connections <- struct{}{}:
		defer func() { <-fc.connections }()
	case <-ctx.Done():
		return "", fc.noAnswer(ctx.Err(), calls[0].Name)
	}

	// An earlier check can have answered during the wait.
	calls = fc.skipBuiltIn(calls)
	if len(calls) == 0 {
		return "", nil
	}
	return fc.askMySQL(ctx, calls)
}

// logSettingFunctionDryRun logs the settings that only a dry run lets through.
var logSettingFunctionDryRun = logutil.NewThrottledLogger("SettingFunctionDryRun", time.Minute)

// checkSettings returns an error when a connection setting calls a stored function, or
// when MySQL can't tell. No caller may set one: settings are applied with no table ACL
// check. A dry run only logs the error, which holds none of the settings' values.
func (fc *functionChecker) checkSettings(
	ctx context.Context, settings []string, parser *sqlparser.Parser,
) error {
	if !fc.enabled {
		return nil
	}
	stored, err := fc.firstStored(ctx, planbuilder.SettingFunctionsCalled(settings, parser))
	if stored != "" {
		err = vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT,
			"connection setting must not call function '%s', which is not built into MySQL", stored)
	}
	if err != nil && fc.env.Config().EnableTableACLDryRun {
		logSettingFunctionDryRun.Warn("table ACL dry run: allowing a connection setting that "+
			"strict table ACL rejects", slog.Any("error", err))
		return nil
	}
	return err
}

// askMySQL is firstStored for calls whose names MySQL can have built in, over a new
// connection.
func (fc *functionChecker) askMySQL(
	ctx context.Context, calls []planbuilder.FunctionCall,
) (string, error) {
	conn, err := dbconnpool.NewDBConnection(ctx, fc.env.Config().DB.AppWithDB())
	if err != nil {
		return "", fc.noAnswer(err, calls[0].Name)
	}
	defer conn.Close()
	// ExecuteFetch takes no context, so closing the connection is what ends it.
	defer context.AfterFunc(ctx, conn.Close)()

	if _, err := conn.ExecuteFetch(functionCheckSetupQuery, 1, false); err != nil {
		return "", fc.noAnswer(err, calls[0].Name)
	}
	// Skipping on each pass keeps a statement that repeats a name to one query for it.
	for ; len(calls) > 0; calls = fc.skipBuiltIn(calls[1:]) {
		name, spelled := calls[0].Name, spelling(calls[0])
		_, err := conn.ExecuteFetch("select "+spelled+"() limit 0", 1, false)
		stored, err := isStoredFunction(err)
		if err != nil {
			return "", fc.noAnswer(err, name)
		}
		fc.remember(spelled, stored)
		if stored {
			return name, nil
		}
	}
	return "", nil
}

// spelling returns the call's name as the check must write it before the parenthesis: as
// MySQL gets it from the client. With quotes or a space, MySQL takes the name of a
// function in its grammar, such as now, for a stored function. The name must have passed
// canBeBuiltIn, so it needs no escapes.
func spelling(call planbuilder.FunctionCall) string {
	switch {
	case call.Quoted:
		return "`" + call.Name + "`"
	case call.Spaced:
		return call.Name + " "
	default:
		return call.Name
	}
}

// isStoredFunction reads MySQL's reply to a call with no arguments, made with
// information_schema as the default database. It returns the reply as the error when
// that isn't an answer.
func isStoredFunction(reply error) (bool, error) {
	if reply == nil {
		return false, nil
	}
	var sqlErr *sqlerror.SQLError
	if !errors.As(reply, &sqlErr) {
		return false, reply
	}
	switch sqlErr.Number() {
	case sqlerror.ERSPDoesNotExist,
		sqlerror.ERFuncInexistentNameCollision, // The same, for a name in MySQL's grammar.
		sqlerror.ERDBAccessDenied:              // The user can't execute functions in every database.
		return true, nil
	case sqlerror.ERParseError, // MySQL's grammar has the name, and wants arguments.
		sqlerror.ERCantInitializeUDF,
		sqlerror.ERWrongParamcountToNativeFct,
		sqlerror.ERWrongParametersToNativeFct,
		sqlerror.ERNoAccessToNativeFct,
		sqlerror.ERSpecifiedAccessDenied: // A loadable function that needs a privilege.
		return false, nil
	default:
		return false, reply
	}
}

// noAnswer returns the error for a check that failed. The cause goes to the log only,
// since it can name the server. The code isn't UNAVAILABLE, because VTGate would take the
// tablet for gone, and drop a reserved connection that still works.
func (fc *functionChecker) noAnswer(cause error, name string) error {
	fc.logger.Error("cannot tell whether a function is built into MySQL",
		slog.String("function", name), slog.Any("error", cause))
	return vterrors.Errorf(vtrpcpb.Code_INTERNAL,
		"cannot tell whether function '%s' is built into MySQL", name)
}

// skipBuiltIn returns the calls from the first one that isn't known to be built in.
func (fc *functionChecker) skipBuiltIn(
	calls []planbuilder.FunctionCall,
) []planbuilder.FunctionCall {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	for i, call := range calls {
		if _, ok := fc.builtIn[strings.ToLower(spelling(call))]; !ok {
			return calls[i:]
		}
	}
	return nil
}

// remember records MySQL's answer. It doesn't keep the name of a stored function, since
// clients can make up any number of those.
func (fc *functionChecker) remember(spelled string, stored bool) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	if stored {
		fc.storedSeen = true
		return
	}
	fc.builtIn[strings.ToLower(spelled)] = struct{}{}
}

// forget drops what the checker knows, since functions can have been loaded or dropped.
// It returns whether MySQL reported a stored function since the last call: a plan that
// was built on that can be out of date.
func (fc *functionChecker) forget() bool {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	storedSeen := fc.storedSeen
	fc.storedSeen = false
	clear(fc.builtIn)
	return storedSeen
}

// canBeBuiltIn returns whether MySQL can have a function with this name built in or
// loaded. It takes a C identifier: the names that MySQL has built in are, and so are the
// names of loadable functions, which come from C symbols, plugins and components.
func canBeBuiltIn(name string) bool {
	if name == "" || len(name) > maxFunctionNameLength {
		return false
	}
	for i := range len(name) {
		c := name[i]
		letter := 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || c == '_'
		digit := '0' <= c && c <= '9'
		if !letter && (!digit || i == 0) {
			return false
		}
	}
	return true
}

// truncateFunctionName cuts a client's function name to maxFunctionNameLength.
func truncateFunctionName(name string) string {
	runes := 0
	for i := range name {
		if runes == maxFunctionNameLength {
			return name[:i]
		}
		runes++
	}
	return name
}
