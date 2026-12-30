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
	"fmt"
	"net"
	"slices"
	"strings"
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/fakesqldb"
	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/dbconfigs"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/planbuilder"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/tabletenv"

	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

func newTestFunctionChecker(db *fakesqldb.DB, strict, dryRun bool) *functionChecker {
	db.AddQuery(functionCheckSetupQuery, &sqltypes.Result{})
	cfg := tabletenv.NewDefaultConfig()
	cfg.DB = newDBConfigs(db)
	cfg.StrictTableACL = strict
	cfg.EnableTableACLDryRun = dryRun
	return newFunctionChecker(tabletenv.NewEnv(vtenv.NewTestEnv(), cfg, "FunctionCheckerTest"))
}

// functionCheckQuery is the query that asks MySQL about a function.
func functionCheckQuery(name string) string {
	return fmt.Sprintf("select %s() limit 0", name)
}

func functionCalls(names ...string) []planbuilder.FunctionCall {
	calls := make([]planbuilder.FunctionCall, 0, len(names))
	for _, name := range names {
		calls = append(calls, planbuilder.FunctionCall{Name: name})
	}
	return calls
}

func TestFunctionChecker(t *testing.T) {
	reject := func(db *fakesqldb.DB, name string, code sqlerror.ErrorCode) {
		err := sqlerror.NewSQLError(code, sqlerror.SSUnknownSQLState, "rejected by the test")
		db.AddRejectedQuery(functionCheckQuery(name), err)
	}

	t.Run("a built-in function is remembered", func(t *testing.T) {
		db := fakesqldb.New(t)
		t.Cleanup(db.Close)
		fc := newTestFunctionChecker(db, true, false)

		db.AddQuery(functionCheckQuery("f0"), &sqltypes.Result{})
		names := []string{"f0"}
		for _, code := range []sqlerror.ErrorCode{1064, 1123, 1227, 1582, 1583, 3566} {
			name := fmt.Sprintf("f%d", code)
			reject(db, name, code)
			names = append(names, name)
		}
		for range 2 {
			stored, err := fc.firstStored(t.Context(), functionCalls(names...))
			require.NoError(t, err)
			assert.Empty(t, stored)
		}
		for _, name := range names {
			assert.Equal(t, 1, db.GetQueryCalledNum(functionCheckQuery(name)), name)
		}
	})

	t.Run("a stored function is remembered until it is forgotten", func(t *testing.T) {
		db := fakesqldb.New(t)
		t.Cleanup(db.Close)
		fc := newTestFunctionChecker(db, true, false)

		for _, code := range []sqlerror.ErrorCode{1044, 1305, 1630} {
			name := fmt.Sprintf("f%d", code)
			reject(db, name, code)
			setups := db.GetQueryCalledNum(functionCheckSetupQuery)
			for round := range 2 {
				for _, spelled := range []string{name, strings.ToUpper(name)} {
					stored, err := fc.firstStored(t.Context(), functionCalls(spelled))
					require.NoError(t, err)
					assert.Equal(t, spelled, stored)
				}
				assert.Equal(t, round+1, db.GetQueryCalledNum(functionCheckQuery(name)))
				assert.Equal(t, setups+round+1, db.GetQueryCalledNum(functionCheckSetupQuery))
				assert.True(t, fc.forgetStored())
			}
		}

		// The known name is found behind one that MySQL still has to be asked about, and
		// behind one that is built in.
		reject(db, "f", sqlerror.ERSPDoesNotExist)
		db.AddQuery(functionCheckQuery("upper"), &sqltypes.Result{})
		_, err := fc.firstStored(t.Context(), functionCalls("f"))
		require.NoError(t, err)
		for range 2 {
			stored, err := fc.firstStored(t.Context(), functionCalls("upper", "f"))
			require.NoError(t, err)
			assert.Equal(t, "f", stored)
		}
		assert.Equal(t, 1, db.GetQueryCalledNum(functionCheckQuery("f")))
		assert.Equal(t, 1, db.GetQueryCalledNum(functionCheckQuery("upper")))

		// An answer that the name is built in wins.
		fc.builtIn["f"] = struct{}{}
		stored, err := fc.firstStored(t.Context(), functionCalls("f"))
		require.NoError(t, err)
		assert.Empty(t, stored)
	})

	t.Run("a bounded number of stored functions is remembered", func(t *testing.T) {
		db := fakesqldb.New(t)
		t.Cleanup(db.Close)
		fc := newTestFunctionChecker(db, true, false)

		for i := range maxStoredNames {
			fc.remember(fmt.Sprintf("f%d", i), true, 0)
		}
		assert.Len(t, fc.stored, maxStoredNames)
		fc.remember("g", true, 0)
		assert.Equal(t, map[string]struct{}{"g": {}}, fc.stored)
		assert.True(t, fc.forgetStored())
		assert.Empty(t, fc.stored)

		// A name is a part of the client's query, which must not stay in memory with it.
		query := "select f()"
		name := query[7:8]
		for _, stored := range []bool{true, false} {
			assert.True(t, fc.remember(name, stored, fc.reloads.Load()))
		}
		for _, names := range []map[string]struct{}{fc.stored, fc.builtIn} {
			require.Len(t, names, 1)
			for key := range names {
				assert.Equal(t, name, key)
				assert.NotSame(t, unsafe.StringData(name), unsafe.StringData(key))
			}
		}
	})

	// Twice, a schema reload runs after MySQL has decided on an answer and before the
	// caller gets it. A refresh doesn't ask about a name that nobody knows yet, so an old
	// answer would stay until the next reload.
	t.Run("an answer from before a schema reload is not kept", func(t *testing.T) {
		db := fakesqldb.New(t)
		t.Cleanup(db.Close)
		fc := newTestFunctionChecker(db, true, false)

		query := functionCheckQuery("udf")
		db.AddQuery(query, &sqltypes.Result{})
		db.SetBeforeFunc(query, func() {
			if db.GetQueryCalledNum(query) == 2 {
				reject(db, "udf", sqlerror.ERSPDoesNotExist)
			}
			fc.forgetStored()
		})
		for range 2 {
			stored, err := fc.firstStored(t.Context(), functionCalls("udf"))
			require.NoError(t, err)
			assert.Equal(t, "udf", stored)
		}
		assert.Equal(t, 3, db.GetQueryCalledNum(query), "once more for each reload")
		assert.Equal(t, 1, db.GetQueryCalledNum(functionCheckSetupQuery))
		assert.Empty(t, fc.builtIn)

		// The same goes for an answer that the function is a stored one.
		reloads := fc.reloads.Load()
		fc.forgetStored()
		assert.False(t, fc.remember("udf", true, reloads))
		assert.Empty(t, fc.stored)
	})

	t.Run("an unexpected error is not an answer", func(t *testing.T) {
		db := fakesqldb.New(t)
		t.Cleanup(db.Close)
		fc := newTestFunctionChecker(db, true, false)

		reject(db, "upper", sqlerror.ERServerShutdown)
		_, err := fc.firstStored(t.Context(), functionCalls("upper"))
		require.EqualError(t, err, "cannot tell whether function 'upper' is built into MySQL")
		assert.Equal(t, vtrpcpb.Code_INTERNAL, vterrors.Code(err))

		reject(db, "upper", sqlerror.ERWrongParamcountToNativeFct)
		stored, err := fc.firstStored(t.Context(), functionCalls("upper"))
		require.NoError(t, err)
		assert.Empty(t, stored)
	})

	// Without the setup query, the check could find a stored function in the
	// connection's default database and take it for a built-in one.
	t.Run("a failed setup is not an answer", func(t *testing.T) {
		db := fakesqldb.New(t)
		t.Cleanup(db.Close)
		fc := newTestFunctionChecker(db, true, false)

		db.AddQuery(functionCheckQuery("f"), &sqltypes.Result{})
		shutdown := sqlerror.NewSQLError(sqlerror.ERServerShutdown, sqlerror.SSNetError, "")
		db.AddRejectedQuery(functionCheckSetupQuery, shutdown)
		_, err := fc.firstStored(t.Context(), functionCalls("f"))
		require.EqualError(t, err, "cannot tell whether function 'f' is built into MySQL")
		assert.Zero(t, db.GetQueryCalledNum(functionCheckQuery("f")))
	})

	t.Run("a failed connection is not an answer", func(t *testing.T) {
		db := fakesqldb.New(t)
		t.Cleanup(db.Close)
		fc := newTestFunctionChecker(db, true, false)

		db.EnableConnFail()
		_, err := fc.firstStored(t.Context(), functionCalls("upper"))
		require.EqualError(t, err, "cannot tell whether function 'upper' is built into MySQL")
		assert.Equal(t, vtrpcpb.Code_INTERNAL, vterrors.Code(err))
	})

	t.Run("spellings of a name share one entry", func(t *testing.T) {
		db := fakesqldb.New(t)
		t.Cleanup(db.Close)
		fc := newTestFunctionChecker(db, true, false)

		reject(db, "upper", sqlerror.ERWrongParamcountToNativeFct)
		stored, err := fc.firstStored(t.Context(), functionCalls("UPPER", "Upper", "uPPer"))
		require.NoError(t, err)
		assert.Empty(t, stored)
		assert.Equal(t, 1, db.GetQueryCalledNum(functionCheckQuery("upper")))
		assert.Len(t, fc.builtIn, 1)
	})

	// MySQL has no built-in function with such a name, and strings.ToLower turns some of
	// them into one that it has: the third name holds a dotted capital I, the fourth a
	// Kelvin sign.
	t.Run("a name that no built-in function can have needs no check", func(t *testing.T) {
		db := fakesqldb.New(t)
		t.Cleanup(db.Close)
		fc := newTestFunctionChecker(db, true, false)

		fc.builtIn = map[string]struct{}{"bin": {}, "mask": {}}
		names := []string{
			"résu", "$x$", "b\u0130n", "mas\u212a", "a b", "1a", "a\x00", "a\xff", "a`b",
			strings.Repeat("a", 65),
		}
		for _, name := range names {
			stored, err := fc.firstStored(t.Context(), functionCalls("bin", name))
			require.NoError(t, err)
			assert.Equal(t, truncateFunctionName(name), stored)
		}
		assert.False(t, canBeBuiltIn(""))
		assert.True(t, canBeBuiltIn("json_extract"))
		assert.True(t, canBeBuiltIn(strings.Repeat("a", 64)))
		assert.Empty(t, db.QueryLog())
		assert.False(t, fc.forgetStored(), "such a denial can't be out of date")
	})

	// MySQL takes a name of its grammar for a stored function when it is quoted, or when
	// something is between it and the parenthesis.
	t.Run("each spelling of a name has its own answer", func(t *testing.T) {
		db := fakesqldb.New(t)
		t.Cleanup(db.Close)
		fc := newTestFunctionChecker(db, true, false)

		db.AddQuery("select now() limit 0", &sqltypes.Result{})
		reply := sqlerror.NewSQLError(sqlerror.ERFuncInexistentNameCollision, sqlerror.SSClientError, "")
		db.AddRejectedQuery("select now () limit 0", reply)
		db.AddRejectedQuery("select `now`() limit 0", reply)
		plain := planbuilder.FunctionCall{Name: "now"}
		stored, err := fc.firstStored(t.Context(), []planbuilder.FunctionCall{plain})
		require.NoError(t, err)
		assert.Empty(t, stored)
		for _, call := range []planbuilder.FunctionCall{
			{Name: "now", Spaced: true},
			{Name: "now", Quoted: true},
		} {
			stored, err := fc.firstStored(t.Context(), []planbuilder.FunctionCall{plain, call})
			require.NoError(t, err)
			assert.Equal(t, "now", stored)
		}
		assert.Equal(t, 1, db.GetQueryCalledNum("select now() limit 0"))

		// A quoted name can be built in too, and is remembered as such.
		quoted := []planbuilder.FunctionCall{{Name: "abs", Quoted: true}}
		db.AddQuery("select `abs`() limit 0", &sqltypes.Result{})
		for range 2 {
			stored, err := fc.firstStored(t.Context(), quoted)
			require.NoError(t, err)
			assert.Empty(t, stored)
		}
		assert.Equal(t, 1, db.GetQueryCalledNum("select `abs`() limit 0"))
	})

	t.Run("a qualified call needs no check", func(t *testing.T) {
		db := fakesqldb.New(t)
		t.Cleanup(db.Close)
		fc := newTestFunctionChecker(db, true, false)

		calls := []planbuilder.FunctionCall{{Name: "upper"}, {Qualifier: "p", Name: "f"}}
		stored, err := fc.firstStored(t.Context(), calls)
		require.NoError(t, err)
		assert.Equal(t, "p.f", stored)
		assert.Empty(t, db.QueryLog())

		calls = []planbuilder.FunctionCall{{Qualifier: "p", Name: strings.Repeat("é", 200)}}
		stored, err = fc.firstStored(t.Context(), calls)
		require.NoError(t, err)
		assert.Equal(t, "p."+strings.Repeat("é", 62), stored)
	})

	t.Run("no check with strict table ACL and its dry run off", func(t *testing.T) {
		db := fakesqldb.New(t)
		t.Cleanup(db.Close)
		fc := newTestFunctionChecker(db, false, false)

		calls := []planbuilder.FunctionCall{{Name: "f"}, {Qualifier: "p", Name: "f"}}
		stored, err := fc.firstStored(t.Context(), calls)
		require.NoError(t, err)
		assert.Empty(t, stored)
		assert.False(t, fc.forgetStored())
		assert.Empty(t, db.QueryLog())
	})

	t.Run("the dry run checks too", func(t *testing.T) {
		db := fakesqldb.New(t)
		t.Cleanup(db.Close)
		fc := newTestFunctionChecker(db, false, true)

		reject(db, "f", sqlerror.ERSPDoesNotExist)
		stored, err := fc.firstStored(t.Context(), functionCalls("f"))
		require.NoError(t, err)
		assert.Equal(t, "f", stored)
	})

	t.Run("a stored function is reported once", func(t *testing.T) {
		db := fakesqldb.New(t)
		t.Cleanup(db.Close)
		fc := newTestFunctionChecker(db, true, false)

		reject(db, "upper", sqlerror.ERWrongParamcountToNativeFct)
		reject(db, "f", sqlerror.ERSPDoesNotExist)
		_, err := fc.firstStored(t.Context(), functionCalls("upper"))
		require.NoError(t, err)
		assert.False(t, fc.forgetStored(), "a built-in function's plan can't be out of date")

		_, err = fc.firstStored(t.Context(), functionCalls("upper", "f"))
		require.NoError(t, err)
		assert.Equal(t, 1, db.GetQueryCalledNum(functionCheckQuery("upper")))
		assert.True(t, fc.forgetStored())
		assert.False(t, fc.forgetStored())
	})

	t.Run("a canceled caller still gets the answer", func(t *testing.T) {
		db := fakesqldb.New(t)
		t.Cleanup(db.Close)
		fc := newTestFunctionChecker(db, true, false)

		// The caller builds a plan that others wait for, so its own cancellation
		// must not fail them.
		reject(db, "f", sqlerror.ERSPDoesNotExist)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		stored, err := fc.firstStored(ctx, functionCalls("f"))
		require.NoError(t, err)
		assert.Equal(t, "f", stored)
	})
}

func TestFunctionCheckerRefresh(t *testing.T) {
	const anyCheck = `select [a-z0-9_]+\(\) limit 0`
	notFound := sqlerror.NewSQLError(sqlerror.ERSPDoesNotExist, sqlerror.SSClientError, "")
	shutdown := sqlerror.NewSQLError(sqlerror.ERServerShutdown, sqlerror.SSNetError, "")
	// running returns the channel that the refresh that runs closes at its end.
	running := func(fc *functionChecker) chan struct{} {
		fc.mu.Lock()
		defer fc.mu.Unlock()
		return fc.refreshing
	}
	// refresh runs one to its end, and returns how often it reported dropped names.
	refresh := func(t *testing.T, fc *functionChecker) int {
		t.Helper()
		dropped := 0
		fc.startRefresh(func() { dropped++ })
		done := running(fc)
		if done == nil {
			return dropped
		}
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			require.Fail(t, "the refresh didn't end")
		}
		assert.Empty(t, fc.connections)
		return dropped
	}
	requireBuiltIn := func(t *testing.T, fc *functionChecker, names ...string) {
		t.Helper()
		stored, err := fc.firstStored(t.Context(), functionCalls(names...))
		require.NoError(t, err)
		require.Empty(t, stored)
	}

	t.Run("the common functions are known after one connection", func(t *testing.T) {
		db := fakesqldb.New(t)
		t.Cleanup(db.Close)
		fc := newTestFunctionChecker(db, true, false)

		db.AddQueryPattern(anyCheck, &sqltypes.Result{})
		assert.Zero(t, refresh(t, fc))
		assert.Equal(t, 1, db.GetQueryCalledNum(functionCheckSetupQuery))
		db.EnableConnFail()
		requireBuiltIn(t, fc, commonFunctions...)
		assert.False(t, fc.forgetStored())
		assert.True(t, fc.refreshed)
	})

	t.Run("a common name that MySQL doesn't have is not built in", func(t *testing.T) {
		db := fakesqldb.New(t)
		t.Cleanup(db.Close)
		fc := newTestFunctionChecker(db, true, false)

		db.AddQueryPattern(anyCheck, &sqltypes.Result{})
		db.AddRejectedQuery(functionCheckQuery("upper"), notFound)
		assert.Zero(t, refresh(t, fc), "no plan was built on it")
		assert.False(t, fc.forgetStored())
		stored, err := fc.firstStored(t.Context(), functionCalls("upper"))
		require.NoError(t, err)
		assert.Equal(t, "upper", stored)
	})

	t.Run("a name that a stored function has taken goes", func(t *testing.T) {
		db := fakesqldb.New(t)
		t.Cleanup(db.Close)
		fc := newTestFunctionChecker(db, true, false)

		db.AddQueryPattern(anyCheck, &sqltypes.Result{})
		requireBuiltIn(t, fc, "udf", "udf2", "upper")
		db.AddRejectedQuery(functionCheckQuery("udf"), notFound)
		assert.Equal(t, 1, refresh(t, fc))
		assert.Equal(t, 2, db.GetQueryCalledNum(functionCheckQuery("upper")), "once each time")
		assert.Zero(t, refresh(t, fc), "it went the last time")
		requireBuiltIn(t, fc, "udf2")
		stored, err := fc.firstStored(t.Context(), functionCalls("udf"))
		require.NoError(t, err)
		assert.Equal(t, "udf", stored)
	})

	t.Run("without an answer a name stays", func(t *testing.T) {
		db := fakesqldb.New(t)
		t.Cleanup(db.Close)
		fc := newTestFunctionChecker(db, true, false)

		db.AddQueryPattern(anyCheck, &sqltypes.Result{})
		requireBuiltIn(t, fc, "udf")
		db.EnableConnFail()
		assert.Zero(t, refresh(t, fc))
		requireBuiltIn(t, fc, "udf")
		assert.False(t, fc.refreshed)

		// One unclear reply doesn't keep the refresh from the other names.
		db.DisableConnFail()
		db.AddRejectedQuery(functionCheckQuery("udf"), shutdown)
		assert.Zero(t, refresh(t, fc))
		db.EnableConnFail()
		requireBuiltIn(t, fc, append([]string{"udf"}, commonFunctions...)...)
		assert.False(t, fc.refreshed)
	})

	t.Run("a change during a refresh is not missed", func(t *testing.T) {
		db := fakesqldb.New(t)
		t.Cleanup(db.Close)
		fc := newTestFunctionChecker(db, true, false)

		db.AddQueryPattern(anyCheck, &sqltypes.Result{})
		db.AddQuery(functionCheckSetupQuery, &sqltypes.Result{})
		started, release := make(chan struct{}, 1), make(chan struct{})
		db.SetBeforeFunc(functionCheckSetupQuery, func() {
			select {
			case started <- struct{}{}:
			default:
			}
			<-release
		})
		fc.timeout = 30 * time.Second
		fc.startRefresh(func() {})
		<-started
		done := running(fc)
		for range 3 {
			fc.startRefresh(func() {})
		}
		close(release)
		<-done
		assert.Equal(t, 2, db.GetQueryCalledNum(functionCheckSetupQuery))
		assert.Nil(t, running(fc))
	})

	t.Run("a tablet waits for the first refresh only, for a bounded time", func(t *testing.T) {
		db := fakesqldb.New(t)
		t.Cleanup(db.Close)
		fc := newTestFunctionChecker(db, true, false)
		fc.waitForFirstRefresh() // Nothing runs.

		wait := func() chan struct{} {
			returned := make(chan struct{})
			go func() {
				defer close(returned)
				fc.waitForFirstRefresh()
			}()
			return returned
		}
		done := make(chan struct{})
		fc.refreshing = done
		fc.timeout = 30 * time.Second
		returned := wait()
		select {
		case <-returned:
			require.Fail(t, "it didn't wait")
		case <-time.After(50 * time.Millisecond):
		}
		close(done)
		<-returned

		fc.refreshing = make(chan struct{})
		fc.timeout = 10 * time.Millisecond
		<-wait()
		fc.timeout = time.Hour
		fc.refreshed = true
		<-wait()
	})

	t.Run("nothing runs with strict table ACL and its dry run off", func(t *testing.T) {
		db := fakesqldb.New(t)
		t.Cleanup(db.Close)
		fc := newTestFunctionChecker(db, false, false)

		assert.Zero(t, refresh(t, fc))
		assert.Nil(t, running(fc))
		assert.Empty(t, db.QueryLog())
	})

	t.Run("a refresh that MySQL doesn't answer ends", func(t *testing.T) {
		db := fakesqldb.New(t)
		t.Cleanup(db.Close)
		fc := newTestFunctionChecker(db, true, false)

		release := make(chan struct{})
		t.Cleanup(func() { close(release) })
		db.SetBeforeFunc(functionCheckSetupQuery, func() { <-release })
		fc.timeout = 100 * time.Millisecond
		assert.Zero(t, refresh(t, fc))

		for range maxFunctionCheckConnections {
			fc.connections <- struct{}{}
		}
		setups := db.GetQueryCalledNum(functionCheckSetupQuery)
		fc.startRefresh(func() {})
		if done := running(fc); done != nil {
			<-done
		}
		assert.Len(t, fc.connections, maxFunctionCheckConnections)
		assert.Equal(t, setups, db.GetQueryCalledNum(functionCheckSetupQuery), "it had no slot")
	})
}

// TestCommonFunctions checks that each name is one that the checker can look up.
func TestCommonFunctions(t *testing.T) {
	assert.True(t, slices.IsSorted(commonFunctions))
	assert.Len(t, slices.Compact(slices.Clone(commonFunctions)), len(commonFunctions))
	for _, name := range commonFunctions {
		assert.True(t, canBeBuiltIn(name), name)
		assert.Equal(t, strings.ToLower(name), name)
	}
}

func TestIsStoredFunction(t *testing.T) {
	_, err := isStoredFunction(errors.New("not a reply from MySQL"))
	require.Error(t, err)
	_, err = isStoredFunction(sqlerror.NewSQLError(sqlerror.ERNoDb, sqlerror.SSNoDB, ""))
	require.Error(t, err, "the check always has a default database")
}

// TestFunctionCheckerBounds checks that a caller waits for a bounded time, whatever
// MySQL doesn't answer, and that it leaves no slot behind.
func TestFunctionCheckerBounds(t *testing.T) {
	requireTimeout := func(t *testing.T, fc *functionChecker) {
		t.Helper()
		fc.timeout = 100 * time.Millisecond
		errs := make(chan error, 1)
		go func() {
			_, err := fc.firstStored(t.Context(), functionCalls("upper"))
			errs <- err
		}()
		select {
		case err := <-errs:
			require.EqualError(t, err, "cannot tell whether function 'upper' is built into MySQL")
			assert.Equal(t, vtrpcpb.Code_INTERNAL, vterrors.Code(err))
		case <-time.After(30 * time.Second):
			require.Fail(t, "the check outlived its timeout")
		}
	}

	t.Run("a query", func(t *testing.T) {
		db := fakesqldb.New(t)
		t.Cleanup(db.Close)
		fc := newTestFunctionChecker(db, true, false)

		release := make(chan struct{})
		t.Cleanup(func() { close(release) })
		query := functionCheckQuery("upper")
		db.AddQuery(query, &sqltypes.Result{})
		db.SetBeforeFunc(query, func() { <-release })
		requireTimeout(t, fc)
		assert.Empty(t, fc.connections)
	})

	t.Run("a schema reload during each query", func(t *testing.T) {
		db := fakesqldb.New(t)
		t.Cleanup(db.Close)
		fc := newTestFunctionChecker(db, true, false)

		query := functionCheckQuery("upper")
		db.AddQuery(query, &sqltypes.Result{})
		db.SetBeforeFunc(query, func() { fc.forgetStored() })
		requireTimeout(t, fc)
		assert.Empty(t, fc.connections)
		assert.Empty(t, fc.builtIn)
	})

	t.Run("a connection", func(t *testing.T) {
		db := fakesqldb.New(t)
		t.Cleanup(db.Close)
		fc := newTestFunctionChecker(db, true, false)

		// The listener accepts connections and never greets the client.
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		t.Cleanup(func() { listener.Close() })
		addr := listener.Addr().(*net.TCPAddr)
		params := mysql.ConnParams{Host: addr.IP.String(), Port: addr.Port}
		fc.env.Config().DB = dbconfigs.NewTestDBConfigs(params, params, "")
		requireTimeout(t, fc)
		assert.Empty(t, fc.connections)
	})

	t.Run("a slot", func(t *testing.T) {
		db := fakesqldb.New(t)
		t.Cleanup(db.Close)
		fc := newTestFunctionChecker(db, true, false)

		for range maxFunctionCheckConnections {
			fc.connections <- struct{}{}
		}
		requireTimeout(t, fc)
		assert.Empty(t, db.QueryLog(), "a caller without a slot must not connect")
		assert.Len(t, fc.connections, maxFunctionCheckConnections)
	})
}

// TestFunctionCheckerConnections checks how many connections a cold start costs.
func TestFunctionCheckerConnections(t *testing.T) {
	db := fakesqldb.New(t)
	t.Cleanup(db.Close)
	fc := newTestFunctionChecker(db, true, false)
	fc.timeout = 30 * time.Second

	// Every caller needs the same three functions, so the first one to get a slot
	// answers for all that waited, and all of them hear that f is a stored one.
	for range maxFunctionCheckConnections {
		fc.connections <- struct{}{}
	}
	const callers = 10
	type answer struct {
		stored string
		err    error
	}
	answers := make(chan answer, callers)
	for range callers {
		go func() {
			stored, err := fc.firstStored(t.Context(), functionCalls("lower", "upper", "f"))
			answers <- answer{stored, err}
		}()
	}
	db.AddQuery(functionCheckQuery("lower"), &sqltypes.Result{})
	db.AddQuery(functionCheckQuery("upper"), &sqltypes.Result{})
	notFound := sqlerror.NewSQLError(sqlerror.ERSPDoesNotExist, sqlerror.SSClientError, "")
	db.AddRejectedQuery(functionCheckQuery("f"), notFound)
	// With one slot free, the callers go one at a time.
	<-fc.connections
	for range callers {
		got := <-answers
		require.NoError(t, got.err)
		assert.Equal(t, "f", got.stored)
	}
	assert.Equal(t, 1, db.GetQueryCalledNum(functionCheckQuery("lower")))
	assert.Equal(t, 1, db.GetQueryCalledNum(functionCheckQuery("upper")))
	assert.Equal(t, 1, db.GetQueryCalledNum(functionCheckQuery("f")))
	connIDs := db.QueryConnIDs(functionCheckQuery("lower"))
	assert.Equal(t, connIDs, db.QueryConnIDs(functionCheckQuery("upper")))
	require.Len(t, connIDs, 1)
	closed := func() bool { return !db.IsConnectionOpen(connIDs[0]) }
	assert.Eventually(t, closed, 30*time.Second, 10*time.Millisecond)
}
