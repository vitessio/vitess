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
	"sync/atomic"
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

	// maxStoredNames bounds the names of stored functions that are remembered, since
	// clients can make up any number of them.
	maxStoredNames = 1000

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

	// mu is never held while MySQL is asked: the schema engine's lock can be held by a
	// caller that waits for it.
	mu sync.Mutex
	// builtIn holds the lowercase spellings of the names that MySQL has built in or
	// loaded, or that its grammar reserves. A client can't add to those names, and each
	// has three spellings at most, which bounds the map. A name stays until MySQL says
	// that it is a stored function's, so that queries don't depend on a new connection.
	builtIn map[string]struct{}
	// stored holds the lowercase spellings of the names that MySQL reported to a caller as
	// a stored function's since the last forgetStored. A statement whose plan isn't cached
	// would ask again each time without it. An old entry can only deny, and a name that is
	// in builtIn too counts as built in.
	stored map[string]struct{}
	// reloads counts the schema reloads. It goes up under mu only.
	reloads atomic.Uint64
	// refreshing is closed when the refresh that runs ends. It is nil when none runs.
	refreshing chan struct{}
	// refreshAgain is whether a refresh was asked for while one ran.
	refreshAgain bool
	// refreshed is whether a refresh has got through all the names.
	refreshed bool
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
		stored:      make(map[string]struct{}),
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
	calls, stored := fc.skipKnown(calls)
	if len(calls) == 0 {
		return stored, nil
	}

	// Others can be waiting for the plan that this caller builds, so its cancellation
	// must not fail them. The timeout bounds the check instead.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), fc.timeout)
	defer cancel()
	if err := fc.takeSlot(ctx); err != nil {
		return "", fc.noAnswer(err, calls[0].Name)
	}
	defer fc.returnSlot()

	// An earlier check can have answered during the wait.
	calls, stored = fc.skipKnown(calls)
	if len(calls) == 0 {
		return stored, nil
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
// connection. The caller must hold a slot.
func (fc *functionChecker) askMySQL(
	ctx context.Context, calls []planbuilder.FunctionCall,
) (string, error) {
	conn, err := fc.connect(ctx)
	if err != nil {
		return "", fc.noAnswer(err, calls[0].Name)
	}
	defer conn.Close()
	// ExecuteFetch takes no context, so closing the connection is what ends it.
	defer context.AfterFunc(ctx, conn.Close)()

	// Skipping on each pass keeps a statement that repeats a name to one query for it.
	known := ""
	for ; len(calls) > 0; calls, known = fc.skipKnown(calls[1:]) {
		name := calls[0].Name
		stored, err := fc.askAndRemember(conn, spelling(calls[0]))
		if err != nil {
			return "", fc.noAnswer(err, name)
		}
		if stored {
			return name, nil
		}
	}
	return known, nil
}

// askAndRemember is askWhetherStored for a caller, and remembers the answer. When a schema
// reload ran meanwhile, it asks again: the answer can be from before a change that the
// reload is for, and the refresh after the reload doesn't ask about a name that wasn't
// known yet. To forget the old answer isn't enough, since the caller would cache a plan or
// a setting with it. The check's timeout bounds this, since it closes the connection.
func (fc *functionChecker) askAndRemember(
	conn *dbconnpool.DBConnection, spelled string,
) (bool, error) {
	for {
		reloads := fc.reloads.Load()
		stored, err := askWhetherStored(conn, spelled)
		if err != nil {
			return false, err
		}
		if fc.remember(spelled, stored, reloads) {
			return stored, nil
		}
	}
}

// takeSlot waits until a check may connect. returnSlot must follow when it returns nil.
func (fc *functionChecker) takeSlot(ctx context.Context) error {
	select {
	case fc.connections <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (fc *functionChecker) returnSlot() {
	<-fc.connections
}

// connect returns a new connection that askWhetherStored can use.
func (fc *functionChecker) connect(ctx context.Context) (*dbconnpool.DBConnection, error) {
	conn, err := dbconnpool.NewDBConnection(ctx, fc.env.Config().DB.AppWithDB())
	if err != nil {
		return nil, err
	}
	defer context.AfterFunc(ctx, conn.Close)()
	if _, err := conn.ExecuteFetch(functionCheckSetupQuery, 1, false); err != nil {
		conn.Close()
		return nil, err
	}
	return conn, nil
}

// askWhetherStored asks MySQL about one spelling of a name, over a connection from
// connect. The error means that MySQL gave no answer.
func askWhetherStored(conn *dbconnpool.DBConnection, spelled string) (bool, error) {
	_, err := conn.ExecuteFetch("select "+spelled+"() limit 0", 1, false)
	return isStoredFunction(err)
}

// startRefresh asks MySQL again, in the background, about the names that it had built in
// and about the common ones. A name goes only when MySQL says that it is a stored
// function's: without an answer, the last one stands. onDropped runs after names went,
// since a cached plan can allow a statement for them. startRefresh doesn't wait, so it
// can run under the schema engine's lock.
func (fc *functionChecker) startRefresh(onDropped func()) {
	if !fc.enabled {
		return
	}
	fc.mu.Lock()
	defer fc.mu.Unlock()
	if fc.refreshing != nil {
		// The one that runs can be past a name that has changed since.
		fc.refreshAgain = true
		return
	}
	done := make(chan struct{})
	fc.refreshing = done
	go func() {
		defer close(done)
		for again := true; again; again = fc.endRefresh() {
			if fc.refresh() {
				onDropped()
			}
		}
	}()
}

// endRefresh returns whether another refresh was asked for while the last one ran.
func (fc *functionChecker) endRefresh() bool {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	if fc.refreshAgain {
		fc.refreshAgain = false
		return true
	}
	fc.refreshing = nil
	return false
}

// waitForFirstRefresh waits for the refresh that runs, unless an earlier one got through
// all the names. It returns after the timeout at the latest, since a tablet can serve
// without the answers.
func (fc *functionChecker) waitForFirstRefresh() {
	fc.mu.Lock()
	refreshing, refreshed := fc.refreshing, fc.refreshed
	fc.mu.Unlock()
	if refreshing == nil || refreshed {
		return
	}
	select {
	case <-refreshing:
	case <-time.After(fc.timeout):
	}
}

// refresh is one round of startRefresh. It returns whether a name went.
func (fc *functionChecker) refresh() bool {
	ctx, cancel := context.WithTimeout(tabletenv.LocalContext(), fc.timeout)
	defer cancel()
	if err := fc.takeSlot(ctx); err != nil {
		fc.logFailedRefresh(err)
		return false
	}
	defer fc.returnSlot()
	conn, err := fc.connect(ctx)
	if err != nil {
		fc.logFailedRefresh(err)
		return false
	}
	defer conn.Close()
	defer context.AfterFunc(ctx, conn.Close)()

	dropped := false
	var firstErr error
	for _, spelled := range fc.spellingsToRefresh() {
		stored, err := askWhetherStored(conn, spelled)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			if conn.IsClosed() {
				break
			}
			continue
		}
		dropped = fc.rememberRefreshed(spelled, stored) || dropped
	}
	if firstErr != nil {
		fc.logFailedRefresh(firstErr)
		return dropped
	}
	fc.mu.Lock()
	defer fc.mu.Unlock()
	fc.refreshed = true
	return dropped
}

// spellingsToRefresh returns the spellings of the names that MySQL had built in, then
// the common names that aren't among them.
func (fc *functionChecker) spellingsToRefresh() []string {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	spellings := make([]string, 0, len(fc.builtIn)+len(commonFunctions))
	for spelled := range fc.builtIn {
		spellings = append(spellings, spelled)
	}
	for _, name := range commonFunctions {
		if _, ok := fc.builtIn[name]; !ok {
			spellings = append(spellings, name)
		}
	}
	return spellings
}

// rememberRefreshed records MySQL's answer to a refresh, and returns whether it takes
// away a name that was built in. It leaves fc.stored alone: nobody has a plan that was
// denied for the answer.
func (fc *functionChecker) rememberRefreshed(spelled string, stored bool) bool {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	if !stored {
		fc.builtIn[spelled] = struct{}{}
		return false
	}
	_, known := fc.builtIn[spelled]
	delete(fc.builtIn, spelled)
	return known
}

func (fc *functionChecker) logFailedRefresh(cause error) {
	fc.logger.Warn("cannot ask MySQL which functions it has built in; keeping what is known",
		slog.Any("error", cause))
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

// skipKnown returns the calls from the first one that MySQL has to be asked about. When it
// finds a call to a known stored function before that, it returns that name and no calls.
func (fc *functionChecker) skipKnown(
	calls []planbuilder.FunctionCall,
) ([]planbuilder.FunctionCall, string) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	for i, call := range calls {
		key := strings.ToLower(spelling(call))
		if _, ok := fc.builtIn[key]; ok {
			continue
		}
		if _, ok := fc.stored[key]; ok {
			return nil, call.Name
		}
		return calls[i:], ""
	}
	return nil, ""
}

// remember records MySQL's answer to a caller, who read fc.reloads before asking. It
// returns false, and records nothing, when there was a schema reload since. When there is
// no room for the name of another stored function, it forgets the others, so that made-up
// names can't keep out the ones in use.
func (fc *functionChecker) remember(spelled string, stored bool, reloads uint64) bool {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	if reloads != fc.reloads.Load() {
		return false
	}
	// Without the clone, the key can be a part of the client's query, and keep all of it in
	// memory.
	key := strings.Clone(strings.ToLower(spelled))
	if !stored {
		fc.builtIn[key] = struct{}{}
		return true
	}
	if len(fc.stored) >= maxStoredNames {
		clear(fc.stored)
	}
	fc.stored[key] = struct{}{}
	return true
}

// forgetStored forgets the names of stored functions, and returns whether there were any.
// A plan that was built on one can be out of date after a schema reload, since a loadable
// function can have been created. It must run on each reload, before startRefresh: the
// refresh then asks again about each built-in name that remember accepted before the reload.
func (fc *functionChecker) forgetStored() bool {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	fc.reloads.Add(1)
	found := len(fc.stored) > 0
	clear(fc.stored)
	return found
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
