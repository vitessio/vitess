/*
Copyright 2019 The Vitess Authors.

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

package vtgate

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"vitess.io/vitess/go/test/utils"
	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"

	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/discovery"
	"vitess.io/vitess/go/vt/log/logtest"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/binlogacl"
	"vitess.io/vitess/go/vt/vttablet/sandboxconn"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtgatepb "vitess.io/vitess/go/vt/proto/vtgate"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

// This file uses the sandbox_test framework.

var executeOptions = &querypb.ExecuteOptions{
	IncludedFields: querypb.ExecuteOptions_TYPE_ONLY,
}

func TestVTGateExecute(t *testing.T) {
	vtg, sbc, ctx := createVtgateEnv(t)
	counts := vtg.timings.Counts()

	_, qr, err := vtg.Execute(
		ctx,
		nil,
		&vtgatepb.Session{
			Autocommit:   true,
			TargetString: KsTestUnsharded + "@primary",
			Options:      executeOptions,
		},
		"select id from t1",
		nil,
		false,
	)
	require.NoError(t, err)

	want := *sandboxconn.SingleRowResult
	want.StatusFlags = 0 // VTGate result set does not contain status flags in sqltypes.Result
	utils.MustMatch(t, &want, qr)
	assert.Truef(t, proto.Equal(sbc.Options[0], executeOptions), "got ExecuteOptions \n%+v, want \n%+v", sbc.Options[0], executeOptions)

	newCounts := vtg.timings.Counts()
	require.Contains(t, newCounts, "All")
	require.Equal(t, counts["All"]+1, newCounts["All"])
	require.Contains(t, newCounts, "Execute.TestUnsharded.primary")
	require.Equal(t, counts["Execute.TestUnsharded.primary"]+1, newCounts["Execute.TestUnsharded.primary"])

	for k, v := range newCounts {
		if strings.HasPrefix(k, "Prepare") {
			require.Equal(t, v, counts[k])
		}
	}
}

func TestVTGateExecuteError(t *testing.T) {
	vtg, _, ctx := createVtgateEnv(t)

	counts := vtg.timings.Counts()

	_, qr, err := vtg.Execute(
		ctx,
		nil,
		&vtgatepb.Session{
			Autocommit:   true,
			TargetString: KsTestUnsharded + "@primary",
			Options:      executeOptions,
		},
		"bad select id from t1",
		nil,
		false,
	)
	require.Error(t, err)
	require.Nil(t, qr)

	newCounts := errorCounts.Counts()
	require.Contains(t, newCounts, "Execute.TestUnsharded.primary.INVALID_ARGUMENT")
	require.Equal(t, counts["Execute.TestUnsharded.primary.INVALID_ARGUMENT"]+1, newCounts["Execute.TestUnsharded.primary.INVALID_ARGUMENT"])

	for k, v := range newCounts {
		if strings.HasPrefix(k, "Prepare") {
			require.Equal(t, v, counts[k])
		}
	}
}

func TestVTGatePrepare(t *testing.T) {
	vtg, sbc, ctx := createVtgateEnv(t)

	counts := vtg.timings.Counts()
	_, qr, paramsCount, err := vtg.Prepare(
		ctx,
		&vtgatepb.Session{
			Autocommit:   true,
			TargetString: KsTestUnsharded + "@primary",
			Options:      executeOptions,
		},
		"select id from t1 where id = ? and name = ?",
	)
	require.NoError(t, err)
	assert.EqualValues(t, 2, paramsCount)

	want := sandboxconn.SingleRowResult.Fields
	utils.MustMatch(t, want, qr)
	assert.Truef(t, proto.Equal(sbc.Options[0], executeOptions), "got ExecuteOptions \n%+v, want \n%+v", sbc.Options[0], executeOptions)

	newCounts := vtg.timings.Counts()
	require.Contains(t, newCounts, "All")
	require.Equal(t, counts["All"]+1, newCounts["All"])
	require.Contains(t, newCounts, "Prepare.TestUnsharded.primary")
	require.Equal(t, counts["Prepare.TestUnsharded.primary"]+1, newCounts["Prepare.TestUnsharded.primary"])

	for k, v := range newCounts {
		if strings.HasPrefix(k, "Execute") {
			require.Equal(t, v, counts[k])
		}
	}
}

func TestVTGatePrepareError(t *testing.T) {
	vtg, _, ctx := createVtgateEnv(t)

	counts := errorCounts.Counts()

	_, qr, _, err := vtg.Prepare(
		ctx,
		&vtgatepb.Session{
			Autocommit:   true,
			TargetString: KsTestUnsharded + "@primary",
			Options:      executeOptions,
		},
		"bad select id from t1",
	)
	require.Error(t, err)
	require.Nil(t, qr)

	newCounts := errorCounts.Counts()
	require.Contains(t, newCounts, "Prepare.TestUnsharded.primary.INVALID_ARGUMENT")
	require.Equal(t, counts["Prepare.TestUnsharded.primary.INVALID_ARGUMENT"]+1, newCounts["Prepare.TestUnsharded.primary.INVALID_ARGUMENT"])

	for k, v := range newCounts {
		if strings.HasPrefix(k, "Execute") {
			require.Equal(t, v, counts[k])
		}
	}
}

func TestVTGateExecuteWithKeyspaceShard(t *testing.T) {
	vtg, _, ctx := createVtgateEnv(t)

	// Valid keyspace.
	_, qr, err := vtg.Execute(
		ctx,
		nil,
		&vtgatepb.Session{
			TargetString: KsTestSharded + ":-20@primary",
		},
		"select id from none",
		nil,
		false,
	)
	require.NoError(t, err)
	wantQr := *sandboxconn.SingleRowResult
	wantQr.StatusFlags = 0 // VTGate result set does not contain status flags in sqltypes.Result
	utils.MustMatch(t, &wantQr, qr)

	// Invalid keyspace.
	_, _, err = vtg.Execute(
		ctx,
		nil,
		&vtgatepb.Session{
			TargetString: "invalid_keyspace",
		},
		"select id from none",
		nil,
		false,
	)
	want := "VT05003: unknown database 'invalid_keyspace' in vschema"
	require.EqualError(t, err, want)

	// Valid keyspace/shard.
	_, qr, err = vtg.Execute(
		ctx,
		nil,
		&vtgatepb.Session{
			TargetString: KsTestSharded + ":-20@primary",
		},
		"select id from none",
		nil,
		false,
	)
	require.NoError(t, err)
	utils.MustMatch(t, &wantQr, qr)

	// Invalid keyspace/shard.
	_, _, err = vtg.Execute(
		ctx,
		nil,
		&vtgatepb.Session{
			TargetString: KsTestSharded + ":noshard@primary",
		},
		"select id from none",
		nil,
		false,
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), `no healthy tablet available for 'keyspace:"TestExecutor" shard:"noshard" tablet_type:PRIMARY`)
}

func TestVTGateStreamExecute(t *testing.T) {
	vtg, sbc, ctx := createVtgateEnv(t)

	var qrs []*sqltypes.Result
	_, err := vtg.StreamExecute(
		ctx,
		nil,
		&vtgatepb.Session{
			TargetString: KsTestUnsharded + "@primary",
			Options:      executeOptions,
		},
		"select id from t1",
		nil,
		false,
		func(r *sqltypes.Result) error {
			qrs = append(qrs, r)
			return nil
		},
	)
	require.NoError(t, err)
	want := []*sqltypes.Result{{
		Fields: sandboxconn.StreamRowResult.Fields,
	}, {
		Fields: sandboxconn.StreamRowResult.Fields,
		Rows:   sandboxconn.StreamRowResult.Rows,
	}}
	utils.MustMatch(t, want, qrs)
	assert.Truef(t, proto.Equal(sbc.Options[0], executeOptions), "got ExecuteOptions \n%+v, want \n%+v", sbc.Options[0], executeOptions)
}

func TestVTGateBindVarError(t *testing.T) {
	vtg, _, ctx := createVtgateEnv(t)

	session := &vtgatepb.Session{}
	bindVars := map[string]*querypb.BindVariable{
		"v": {
			Type:  querypb.Type_EXPRESSION,
			Value: []byte("1"),
		},
	}
	want := "v: invalid type specified for MakeValue: EXPRESSION"

	tcases := []struct {
		name string
		f    func() error
	}{{
		name: "Execute",
		f: func() error {
			_, _, err := vtg.Execute(ctx, nil, session, "", bindVars, false)
			return err
		},
	}, {
		name: "ExecuteBatch",
		f: func() error {
			_, _, err := vtg.ExecuteBatch(ctx, session, []string{""}, []map[string]*querypb.BindVariable{bindVars})
			return err
		},
	}, {
		name: "StreamExecute",
		f: func() error {
			_, err := vtg.StreamExecute(ctx, nil, session, "", bindVars, false, func(_ *sqltypes.Result) error { return nil })
			return err
		},
	}}
	for _, tcase := range tcases {
		err := tcase.f()
		assert.ErrorContainsf(t, err, want, "%v error", tcase.name)
	}
}

// TestVTGateJSONBindVariables verifies that client-supplied Type_JSON bind
// variables (scalar and tuple elements) are normalized to VARCHAR at VTGate
// ingress so comparisons and JSON functions match MySQL semantics across
// Execute, ExecuteBatch, and StreamExecute without mutating caller inputs.
func TestVTGateJSONBindVariables(t *testing.T) {
	vtg, _, ctx := createVtgateEnv(t)

	jsonStr := &querypb.BindVariable{Type: querypb.Type_JSON, Value: []byte(`"abc"`)}
	jsonStr2 := &querypb.BindVariable{Type: querypb.Type_JSON, Value: []byte(`"def"`)}
	jsonNum := &querypb.BindVariable{Type: querypb.Type_JSON, Value: []byte(`1.50`)}
	jsonObj := &querypb.BindVariable{Type: querypb.Type_JSON, Value: []byte(`{"a":1}`)}
	jsonTuple := &querypb.BindVariable{
		Type: querypb.Type_TUPLE,
		Values: []*querypb.Value{
			{Type: querypb.Type_JSON, Value: []byte(`"abc"`)},
			{Type: querypb.Type_INT64, Value: []byte(`1`)},
		},
	}
	multiJSONTuple := &querypb.BindVariable{
		Type: querypb.Type_TUPLE,
		Values: []*querypb.Value{
			{Type: querypb.Type_INT64, Value: []byte(`1`)},
			{Type: querypb.Type_JSON, Value: []byte(`"a"`)},
			{Type: querypb.Type_JSON, Value: []byte(`"b"`)},
		},
	}
	jsonThenIntTuple := &querypb.BindVariable{
		Type: querypb.Type_TUPLE,
		Values: []*querypb.Value{
			{Type: querypb.Type_JSON, Value: []byte(`"a"`)},
			{Type: querypb.Type_INT64, Value: []byte(`1`)},
		},
	}

	tcases := []struct {
		name     string
		sql      string
		bindVars map[string]*querypb.BindVariable
		want     string
	}{
		{
			name: "json string vs unquoted varchar",
			sql:  "SELECT :j = :s",
			bindVars: map[string]*querypb.BindVariable{
				"j": jsonStr,
				"s": sqltypes.StringBindVariable("abc"),
			},
			want: "[[INT64(0)]]",
		},
		{
			name: "json string vs quoted varchar",
			sql:  "SELECT :j = :s",
			bindVars: map[string]*querypb.BindVariable{
				"j": jsonStr,
				"s": sqltypes.StringBindVariable(`"abc"`),
			},
			want: "[[INT64(1)]]",
		},
		{
			name: "json numeric vs varchar preserves formatting",
			sql:  "SELECT :j = :s",
			bindVars: map[string]*querypb.BindVariable{
				"j": jsonNum,
				"s": sqltypes.StringBindVariable("1.50"),
			},
			want: "[[INT64(1)]]",
		},
		{
			name: "json tuple with literal lhs (compiled path)",
			sql:  "SELECT 'abc' IN ::vals",
			bindVars: map[string]*querypb.BindVariable{
				"vals": jsonTuple,
			},
			want: "[[INT64(0)]]",
		},
		{
			name: "json tuple with bindvar lhs (interpreted path)",
			sql:  "SELECT :s IN ::vals",
			bindVars: map[string]*querypb.BindVariable{
				"s":    sqltypes.StringBindVariable("abc"),
				"vals": jsonTuple,
			},
			want: "[[INT64(0)]]",
		},
		{
			name: "json tuple matches quoted string",
			sql:  "SELECT :s IN ::vals",
			bindVars: map[string]*querypb.BindVariable{
				"s":    sqltypes.StringBindVariable(`"abc"`),
				"vals": jsonTuple,
			},
			want: "[[INT64(1)]]",
		},
		{
			name: "json_extract parses client json parameter",
			sql:  "SELECT JSON_EXTRACT(:j, '$.a')",
			bindVars: map[string]*querypb.BindVariable{
				"j": jsonObj,
			},
			want: `[[JSON("1")]]`,
		},
		{
			name: "json_array treats client json parameter as text",
			sql:  "SELECT JSON_ARRAY(:j)",
			bindVars: map[string]*querypb.BindVariable{
				"j": jsonStr,
			},
			want: `[[JSON("[\"\\\"abc\\\"\"]")]]`,
		},
		{
			name: "json_array with multiple client json parameters",
			sql:  "SELECT JSON_ARRAY(:a, :b)",
			bindVars: map[string]*querypb.BindVariable{
				"a": jsonStr,
				"b": jsonStr2,
			},
			want: `[[JSON("[\"\\\"abc\\\"\", \"\\\"def\\\"\"]")]]`,
		},
		{
			name: "json tuple converts json elements after non-json prefix",
			sql:  `SELECT '"b"' IN ::vals`,
			bindVars: map[string]*querypb.BindVariable{
				"vals": multiJSONTuple,
			},
			want: "[[INT64(1)]]",
		},
		{
			name: "json tuple preserves non-json elements",
			sql:  "SELECT '1a' IN ::vals",
			bindVars: map[string]*querypb.BindVariable{
				"vals": jsonThenIntTuple,
			},
			want: "[[INT64(1)]]",
		},
	}

	for _, tc := range tcases {
		t.Run(tc.name, func(t *testing.T) {
			session := &vtgatepb.Session{}
			_, qr, err := vtg.Execute(ctx, nil, session, tc.sql, tc.bindVars, false)
			require.NoError(t, err)
			require.Equal(t, tc.want, fmt.Sprintf("%v", qr.Rows))

			_, qrs, err := vtg.ExecuteBatch(ctx, &vtgatepb.Session{}, []string{tc.sql}, []map[string]*querypb.BindVariable{tc.bindVars})
			require.NoError(t, err)
			require.Len(t, qrs, 1)
			require.NoError(t, qrs[0].QueryError)
			require.Equal(t, tc.want, fmt.Sprintf("%v", qrs[0].QueryResult.Rows))

			var streamed *sqltypes.Result
			_, err = vtg.StreamExecute(ctx, nil, &vtgatepb.Session{}, tc.sql, tc.bindVars, false, func(r *sqltypes.Result) error {
				if len(r.Rows) > 0 {
					streamed = r
				}
				return nil
			})
			require.NoError(t, err)
			require.NotNil(t, streamed)
			require.Equal(t, tc.want, fmt.Sprintf("%v", streamed.Rows))
		})
	}

	// Caller-owned bind variable protos must not be mutated in place.
	assert.Equal(t, querypb.Type_JSON, jsonStr.Type)
	assert.Equal(t, querypb.Type_JSON, jsonStr2.Type)
	assert.Equal(t, querypb.Type_JSON, jsonNum.Type)
	assert.Equal(t, querypb.Type_JSON, jsonObj.Type)
	assert.Equal(t, querypb.Type_JSON, jsonTuple.Values[0].Type)
	assert.Equal(t, querypb.Type_INT64, multiJSONTuple.Values[0].Type)
	assert.Equal(t, querypb.Type_JSON, multiJSONTuple.Values[1].Type)
	assert.Equal(t, querypb.Type_JSON, multiJSONTuple.Values[2].Type)
	assert.Equal(t, querypb.Type_JSON, jsonThenIntTuple.Values[0].Type)
	assert.Equal(t, querypb.Type_INT64, jsonThenIntTuple.Values[1].Type)
}

// TestVTGateMalformedJSONBindVariables verifies that malformed client JSON and
// VARCHAR bind variables return INVALID_ARGUMENT across Execute, ExecuteBatch,
// and StreamExecute so VTGate does not downgrade them to UNKNOWN and log bind
// variable payloads.
func TestVTGateMalformedJSONBindVariables(t *testing.T) {
	vtg, _, ctx := createVtgateEnv(t)

	jsonBad := &querypb.BindVariable{Type: querypb.Type_JSON, Value: []byte("{")}
	varcharBad := sqltypes.StringBindVariable("{")

	tcases := []struct {
		name string
		sql  string
		bv   *querypb.BindVariable
	}{
		{name: "json_extract with json param", sql: "SELECT JSON_EXTRACT(:j, '$.a')", bv: jsonBad},
		{name: "json_extract with varchar param", sql: "SELECT JSON_EXTRACT(:j, '$.a')", bv: varcharBad},
		{name: "cast as json with json param", sql: "SELECT CAST(:j AS JSON)", bv: jsonBad},
		{name: "cast as json with varchar param", sql: "SELECT CAST(:j AS JSON)", bv: varcharBad},
	}

	for _, tc := range tcases {
		t.Run(tc.name, func(t *testing.T) {
			bindVars := map[string]*querypb.BindVariable{"j": tc.bv}

			_, _, err := vtg.Execute(ctx, nil, &vtgatepb.Session{}, tc.sql, bindVars, false)
			require.Error(t, err)
			assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err), "Execute error: %v", err)

			_, qrs, err := vtg.ExecuteBatch(ctx, &vtgatepb.Session{}, []string{tc.sql}, []map[string]*querypb.BindVariable{bindVars})
			require.NoError(t, err)
			require.Len(t, qrs, 1)
			require.Error(t, qrs[0].QueryError)
			assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(qrs[0].QueryError), "ExecuteBatch error: %v", qrs[0].QueryError)

			_, err = vtg.StreamExecute(ctx, nil, &vtgatepb.Session{}, tc.sql, bindVars, false, func(_ *sqltypes.Result) error {
				return nil
			})
			require.Error(t, err)
			assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err), "StreamExecute error: %v", err)
		})
	}

	assert.Equal(t, querypb.Type_JSON, jsonBad.Type)
}

// TestNormalizeClientBindVariables verifies that normalizeClientBindVariables
// rewrites client JSON scalar and tuple elements to VARCHAR without mutating
// caller inputs and without copying payload byte slices.
func TestNormalizeClientBindVariables(t *testing.T) {
	scalarJSON := &querypb.BindVariable{Type: querypb.Type_JSON, Value: []byte(`{"a":1}`)}
	intBV := sqltypes.Int64BindVariable(42)
	intElem := &querypb.Value{Type: querypb.Type_INT64, Value: []byte(`1`)}
	jsonElemA := &querypb.Value{Type: querypb.Type_JSON, Value: []byte(`"a"`)}
	jsonElemB := &querypb.Value{Type: querypb.Type_JSON, Value: []byte(`"b"`)}
	origTuple := &querypb.BindVariable{
		Type:   querypb.Type_TUPLE,
		Values: []*querypb.Value{intElem, nil, jsonElemA, jsonElemB},
	}

	orig := map[string]*querypb.BindVariable{
		"nil":    nil,
		"int":    intBV,
		"scalar": scalarJSON,
		"tuple":  origTuple,
	}

	got := normalizeClientBindVariables(orig)

	assert.Same(t, scalarJSON, orig["scalar"])
	assert.Same(t, origTuple, orig["tuple"])

	assert.Nil(t, got["nil"])
	assert.Same(t, intBV, got["int"])

	require.NotSame(t, scalarJSON, got["scalar"])
	assert.Equal(t, querypb.Type_VARCHAR, got["scalar"].Type)
	assert.Equal(t, querypb.Type_JSON, scalarJSON.Type)
	assert.Same(t, unsafe.SliceData(scalarJSON.Value), unsafe.SliceData(got["scalar"].Value))

	require.NotSame(t, origTuple, got["tuple"])
	assert.Equal(t, querypb.Type_TUPLE, got["tuple"].Type)
	require.Len(t, got["tuple"].Values, 4)
	assert.NotSame(t, unsafe.SliceData(origTuple.Values), unsafe.SliceData(got["tuple"].Values))
	assert.Same(t, intElem, got["tuple"].Values[0])
	assert.Nil(t, got["tuple"].Values[1])

	require.NotSame(t, jsonElemA, got["tuple"].Values[2])
	assert.Equal(t, querypb.Type_VARCHAR, got["tuple"].Values[2].Type)
	assert.Equal(t, querypb.Type_JSON, jsonElemA.Type)
	assert.Same(t, unsafe.SliceData(jsonElemA.Value), unsafe.SliceData(got["tuple"].Values[2].Value))

	require.NotSame(t, jsonElemB, got["tuple"].Values[3])
	assert.Equal(t, querypb.Type_VARCHAR, got["tuple"].Values[3].Type)
	assert.Equal(t, querypb.Type_JSON, jsonElemB.Type)
	assert.Same(t, unsafe.SliceData(jsonElemB.Value), unsafe.SliceData(got["tuple"].Values[3].Value))

	// Inputs without JSON scalars or tuple elements are returned unchanged.
	nonJSON := map[string]*querypb.BindVariable{
		"int": intBV,
		"tuple": {
			Type:   querypb.Type_TUPLE,
			Values: []*querypb.Value{intElem},
		},
	}
	gotNonJSON := normalizeClientBindVariables(nonJSON)
	assert.Same(t, nonJSON["int"], gotNonJSON["int"])
	assert.Same(t, nonJSON["tuple"], gotNonJSON["tuple"])
}

func testErrorPropagation(t *testing.T, ctx context.Context, vtg *VTGate, sbcs []*sandboxconn.SandboxConn, before func(sbc *sandboxconn.SandboxConn), after func(sbc *sandboxconn.SandboxConn), expected vtrpcpb.Code) {
	// Execute
	for _, sbc := range sbcs {
		before(sbc)
	}
	session := &vtgatepb.Session{
		TargetString: KsTestUnsharded + "@primary",
	}

	_, _, err := vtg.Execute(
		ctx,
		nil,
		session,
		"select id from t1",
		nil,
		false,
	)
	if assert.Errorf(t, err, "error %v not propagated for Execute", expected) {
		assert.Equalf(t, expected, vterrors.Code(err), "unexpected error code, err %v", err)
	}
	for _, sbc := range sbcs {
		after(sbc)
	}

	// StreamExecute
	for _, sbc := range sbcs {
		before(sbc)
	}
	_, err = vtg.StreamExecute(
		ctx,
		nil,
		session,
		"select id from t1",
		nil,
		false,
		func(r *sqltypes.Result) error {
			return nil
		},
	)
	if assert.Errorf(t, err, "error %v not propagated for StreamExecute", expected) {
		assert.Equalf(t, expected, vterrors.Code(err), "unexpected error code, err %v", err)
	}
	for _, sbc := range sbcs {
		after(sbc)
	}
}

// TestErrorPropagation tests an error returned by sandboxconn is
// properly propagated through vtgate layers.  We need both a primary
// tablet and a rdonly tablet because we don't control the routing of
// Commit.
func TestErrorPropagation(t *testing.T) {
	vtg, sbc, ctx := createVtgateEnv(t)

	sbcs := []*sandboxconn.SandboxConn{
		sbc,
	}

	testErrorPropagation(t, ctx, vtg, sbcs, func(sbc *sandboxconn.SandboxConn) {
		sbc.MustFailCodes[vtrpcpb.Code_CANCELED] = 20
	}, func(sbc *sandboxconn.SandboxConn) {
		sbc.MustFailCodes[vtrpcpb.Code_CANCELED] = 0
	}, vtrpcpb.Code_CANCELED)

	testErrorPropagation(t, ctx, vtg, sbcs, func(sbc *sandboxconn.SandboxConn) {
		sbc.MustFailCodes[vtrpcpb.Code_UNKNOWN] = 20
	}, func(sbc *sandboxconn.SandboxConn) {
		sbc.MustFailCodes[vtrpcpb.Code_UNKNOWN] = 0
	}, vtrpcpb.Code_UNKNOWN)

	testErrorPropagation(t, ctx, vtg, sbcs, func(sbc *sandboxconn.SandboxConn) {
		sbc.MustFailCodes[vtrpcpb.Code_INVALID_ARGUMENT] = 20
	}, func(sbc *sandboxconn.SandboxConn) {
		sbc.MustFailCodes[vtrpcpb.Code_INVALID_ARGUMENT] = 0
	}, vtrpcpb.Code_INVALID_ARGUMENT)

	testErrorPropagation(t, ctx, vtg, sbcs, func(sbc *sandboxconn.SandboxConn) {
		sbc.MustFailCodes[vtrpcpb.Code_DEADLINE_EXCEEDED] = 20
	}, func(sbc *sandboxconn.SandboxConn) {
		sbc.MustFailCodes[vtrpcpb.Code_DEADLINE_EXCEEDED] = 0
	}, vtrpcpb.Code_DEADLINE_EXCEEDED)

	testErrorPropagation(t, ctx, vtg, sbcs, func(sbc *sandboxconn.SandboxConn) {
		sbc.MustFailCodes[vtrpcpb.Code_ALREADY_EXISTS] = 20
	}, func(sbc *sandboxconn.SandboxConn) {
		sbc.MustFailCodes[vtrpcpb.Code_ALREADY_EXISTS] = 0
	}, vtrpcpb.Code_ALREADY_EXISTS)

	testErrorPropagation(t, ctx, vtg, sbcs, func(sbc *sandboxconn.SandboxConn) {
		sbc.MustFailCodes[vtrpcpb.Code_PERMISSION_DENIED] = 20
	}, func(sbc *sandboxconn.SandboxConn) {
		sbc.MustFailCodes[vtrpcpb.Code_PERMISSION_DENIED] = 0
	}, vtrpcpb.Code_PERMISSION_DENIED)

	testErrorPropagation(t, ctx, vtg, sbcs, func(sbc *sandboxconn.SandboxConn) {
		sbc.MustFailCodes[vtrpcpb.Code_RESOURCE_EXHAUSTED] = 20
	}, func(sbc *sandboxconn.SandboxConn) {
		sbc.MustFailCodes[vtrpcpb.Code_RESOURCE_EXHAUSTED] = 0
	}, vtrpcpb.Code_RESOURCE_EXHAUSTED)

	testErrorPropagation(t, ctx, vtg, sbcs, func(sbc *sandboxconn.SandboxConn) {
		sbc.MustFailCodes[vtrpcpb.Code_FAILED_PRECONDITION] = 20
	}, func(sbc *sandboxconn.SandboxConn) {
		sbc.MustFailCodes[vtrpcpb.Code_FAILED_PRECONDITION] = 0
	}, vtrpcpb.Code_FAILED_PRECONDITION)

	testErrorPropagation(t, ctx, vtg, sbcs, func(sbc *sandboxconn.SandboxConn) {
		sbc.MustFailCodes[vtrpcpb.Code_ABORTED] = 20
	}, func(sbc *sandboxconn.SandboxConn) {
		sbc.MustFailCodes[vtrpcpb.Code_ABORTED] = 0
	}, vtrpcpb.Code_ABORTED)

	testErrorPropagation(t, ctx, vtg, sbcs, func(sbc *sandboxconn.SandboxConn) {
		sbc.MustFailCodes[vtrpcpb.Code_INTERNAL] = 20
	}, func(sbc *sandboxconn.SandboxConn) {
		sbc.MustFailCodes[vtrpcpb.Code_INTERNAL] = 0
	}, vtrpcpb.Code_INTERNAL)

	testErrorPropagation(t, ctx, vtg, sbcs, func(sbc *sandboxconn.SandboxConn) {
		sbc.MustFailCodes[vtrpcpb.Code_UNAVAILABLE] = 20
	}, func(sbc *sandboxconn.SandboxConn) {
		sbc.MustFailCodes[vtrpcpb.Code_UNAVAILABLE] = 0
	}, vtrpcpb.Code_UNAVAILABLE)

	testErrorPropagation(t, ctx, vtg, sbcs, func(sbc *sandboxconn.SandboxConn) {
		sbc.MustFailCodes[vtrpcpb.Code_UNAUTHENTICATED] = 20
	}, func(sbc *sandboxconn.SandboxConn) {
		sbc.MustFailCodes[vtrpcpb.Code_UNAUTHENTICATED] = 0
	}, vtrpcpb.Code_UNAUTHENTICATED)
}

// This test makes sure that if we start a transaction and hit a critical
// error, a rollback is issued.
func TestErrorIssuesRollback(t *testing.T) {
	vtg, sbc, ctx := createVtgateEnv(t)

	// Start a transaction, send one statement.
	// Simulate an error that should trigger a rollback:
	// vtrpcpb.Code_ABORTED case.
	session, _, err := vtg.Execute(ctx, nil, &vtgatepb.Session{TargetString: KsTestUnsharded + "@primary"}, "begin", nil, false)
	require.NoError(t, err)
	session, _, err = vtg.Execute(ctx, nil, session, "select id from t1", nil, false)
	require.NoError(t, err)
	assert.EqualValues(t, 0, sbc.RollbackCount.Load())
	sbc.MustFailCodes[vtrpcpb.Code_ABORTED] = 20
	_, _, err = vtg.Execute(ctx, nil, session, "select id from t1", nil, false)
	require.Error(t, err, "want error but got nil")
	assert.EqualValues(t, 1, sbc.RollbackCount.Load())
	sbc.RollbackCount.Store(0)
	sbc.MustFailCodes[vtrpcpb.Code_ABORTED] = 0

	// Start a transaction, send one statement.
	// Simulate an error that should trigger a rollback:
	// vtrpcpb.ErrorCode_RESOURCE_EXHAUSTED case.
	session, _, err = vtg.Execute(ctx, nil, &vtgatepb.Session{TargetString: KsTestUnsharded + "@primary"}, "begin", nil, false)
	require.NoError(t, err)
	session, _, err = vtg.Execute(ctx, nil, session, "select id from t1", nil, false)
	require.NoError(t, err)
	assert.EqualValues(t, 0, sbc.RollbackCount.Load())
	sbc.MustFailCodes[vtrpcpb.Code_RESOURCE_EXHAUSTED] = 20
	_, _, err = vtg.Execute(ctx, nil, session, "select id from t1", nil, false)
	require.Error(t, err, "want error but got nil")
	assert.EqualValues(t, 1, sbc.RollbackCount.Load())
	sbc.RollbackCount.Store(0)
	sbc.MustFailCodes[vtrpcpb.Code_RESOURCE_EXHAUSTED] = 0

	// Start a transaction, send one statement.
	// Simulate an error that should *not* trigger a rollback:
	// vtrpcpb.Code_ALREADY_EXISTS case.
	session, _, err = vtg.Execute(ctx, nil, &vtgatepb.Session{TargetString: KsTestUnsharded + "@primary"}, "begin", nil, false)
	require.NoError(t, err)
	session, _, err = vtg.Execute(ctx, nil, session, "select id from t1", nil, false)
	require.NoError(t, err)
	assert.EqualValues(t, 0, sbc.RollbackCount.Load())
	sbc.MustFailCodes[vtrpcpb.Code_ALREADY_EXISTS] = 20
	_, _, err = vtg.Execute(ctx, nil, session, "select id from t1", nil, false)
	require.Error(t, err, "want error but got nil")
	assert.EqualValues(t, 0, sbc.RollbackCount.Load())
	sbc.MustFailCodes[vtrpcpb.Code_ALREADY_EXISTS] = 0
}

var shardedVSchema = `
{
	"sharded": true,
	"vindexes": {
		"hash_index": {
			"type": "hash"
		}
	},
	"tables": {
		"sp_tbl": {
			"column_vindexes": [
				{
					"column": "user_id",
					"name": "hash_index"
				}
			]
		}
	}
}
`

var shardedVSchemaUnknownParams = `
{
	"sharded": true,
	"vindexes": {
		"hash_index": {
			"type": "hash",
			"params": {
				"hello": "world",
				"goodbye": "world"
			}
		},
		"binary_index": {
			"type": "binary",
			"params": {
				"foo": "bar"
			}
		}
	},
	"tables": {
		"sp_tbl": {
			"column_vindexes": [
				{
					"column": "user_id",
					"name": "hash_index"
				}
			]
		}
	}
}
`

func TestMultiInternalSavepointVtGate(t *testing.T) {
	vtg, _, ctx := createVtgateEnv(t)

	const customKeyspace = "CustomSharding"
	s := createSandbox(customKeyspace)
	s.ShardSpec = "-40-80-"
	s.VSchema = shardedVSchema
	srvSchema := getSandboxSrvVSchema()
	vtg.executor.vm.VSchemaUpdate(srvSchema, nil)

	hc := vtg.resolver.scatterConn.gateway.hc.(*discovery.FakeHealthCheck)

	sbc1 := hc.AddTestTablet("aa", "-40", 1, customKeyspace, "-40", topodatapb.TabletType_PRIMARY, true, 1, nil)
	sbc2 := hc.AddTestTablet("aa", "40-80", 1, customKeyspace, "40-80", topodatapb.TabletType_PRIMARY, true, 1, nil)
	sbc3 := hc.AddTestTablet("aa", "80-", 1, customKeyspace, "80-", topodatapb.TabletType_PRIMARY, true, 1, nil)

	logChan := vtg.executor.queryLogger.Subscribe("Test")
	defer vtg.executor.queryLogger.Unsubscribe(logChan)

	session := &vtgatepb.Session{Autocommit: true, TargetString: customKeyspace + "@primary"}
	require.True(t, session.GetAutocommit())
	require.False(t, session.InTransaction)

	var err error
	session, _, err = vtg.Execute(ctx, nil, session, "begin", nil, false)
	require.NoError(t, err)
	require.True(t, session.GetAutocommit())
	require.True(t, session.InTransaction)

	// this query goes to multiple shards so internal savepoint will be created.
	session, _, err = vtg.Execute(ctx, nil, session, "insert into sp_tbl(user_id) values (1), (3)", nil, false)
	require.NoError(t, err)
	require.True(t, session.GetAutocommit())
	require.True(t, session.InTransaction)

	wantQ := []*querypb.BoundQuery{{
		Sql:           "savepoint x",
		BindVariables: map[string]*querypb.BindVariable{},
	}, {
		Sql: "insert into sp_tbl(user_id) values (:_user_id_0)",
		BindVariables: map[string]*querypb.BindVariable{
			"_user_id_0": sqltypes.Int64BindVariable(1),
		},
	}}

	assertQueriesWithSavepoint(t, sbc1, wantQ)
	wantQ[1].Sql = "insert into sp_tbl(user_id) values (:_user_id_1)"
	wantQ[1].BindVariables = map[string]*querypb.BindVariable{
		"_user_id_1": sqltypes.Int64BindVariable(3),
	}
	assertQueriesWithSavepoint(t, sbc2, wantQ)
	assert.Empty(t, sbc3.Queries)
	// internal savepoint should be removed.
	assert.Empty(t, session.Savepoints)
	sbc1.Queries = nil
	sbc2.Queries = nil

	// multi shard so new savepoint will be created.
	session, _, err = vtg.Execute(ctx, nil, session, "insert into sp_tbl(user_id) values (2), (4)", nil, false)
	require.NoError(t, err)
	wantQ = []*querypb.BoundQuery{{
		Sql:           "savepoint x",
		BindVariables: map[string]*querypb.BindVariable{},
	}, {
		Sql: "insert into sp_tbl(user_id) values (:_user_id_1)",
		BindVariables: map[string]*querypb.BindVariable{
			"_user_id_1": sqltypes.Int64BindVariable(4),
		},
	}}
	assertQueriesWithSavepoint(t, sbc3, wantQ)
	// internal savepoint should be removed.
	assert.Empty(t, session.Savepoints)
	sbc2.Queries = nil
	sbc3.Queries = nil

	// single shard so no savepoint will be created and neither any old savepoint will be executed
	_, _, err = vtg.Execute(ctx, nil, session, "insert into sp_tbl(user_id) values (5)", nil, false)
	require.NoError(t, err)
	wantQ = []*querypb.BoundQuery{{
		Sql: "insert into sp_tbl(user_id) values (:_user_id_0)",
		BindVariables: map[string]*querypb.BindVariable{
			"_user_id_0": sqltypes.Int64BindVariable(5),
		},
	}}
	assertQueriesWithSavepoint(t, sbc2, wantQ)

	testQueryLog(t, vtg.executor, logChan, "Execute", "BEGIN", "begin", 0)
	testQueryLog(t, vtg.executor, logChan, "MarkSavepoint", "SAVEPOINT", "savepoint x", 0)
	testQueryLog(t, vtg.executor, logChan, "Execute", "INSERT", "insert into sp_tbl(user_id) values (:vtg1 /* INT64 */), (:vtg2 /* INT64 */)", 2)
	testQueryLog(t, vtg.executor, logChan, "MarkSavepoint", "SAVEPOINT", "savepoint y", 2)
	testQueryLog(t, vtg.executor, logChan, "Execute", "INSERT", "insert into sp_tbl(user_id) values (:vtg1 /* INT64 */), (:vtg2 /* INT64 */)", 2)
	testQueryLog(t, vtg.executor, logChan, "Execute", "INSERT", "insert into sp_tbl(user_id) values (:vtg1 /* INT64 */)", 1)
}

func TestVSchemaVindexUnknownParams(t *testing.T) {
	vtg, _, _ := createVtgateEnv(t)

	const customKeyspace = "CustomSharding"
	s := createSandbox(customKeyspace)
	s.ShardSpec = "-40-80-"
	s.VSchema = shardedVSchema
	srvSchema := getSandboxSrvVSchema()
	vtg.executor.vm.VSchemaUpdate(srvSchema, nil)

	hc := vtg.resolver.scatterConn.gateway.hc.(*discovery.FakeHealthCheck)
	_ = hc.AddTestTablet("aa", "-40", 1, customKeyspace, "-40", topodatapb.TabletType_PRIMARY, true, 1, nil)
	_ = hc.AddTestTablet("aa", "40-80", 1, customKeyspace, "40-80", topodatapb.TabletType_PRIMARY, true, 1, nil)
	_ = hc.AddTestTablet("aa", "80-", 1, customKeyspace, "80-", topodatapb.TabletType_PRIMARY, true, 1, nil)

	unknownParams := vindexUnknownParams.Get()
	require.Equal(t, int64(0), unknownParams)

	s.VSchema = shardedVSchemaUnknownParams
	srvSchema = getSandboxSrvVSchema()
	vtg.executor.vm.VSchemaUpdate(srvSchema, nil)

	unknownParams = vindexUnknownParams.Get()
	require.Equal(t, int64(3), unknownParams)

	s.VSchema = shardedVSchema
	srvSchema = getSandboxSrvVSchema()
	vtg.executor.vm.VSchemaUpdate(srvSchema, nil)

	unknownParams = vindexUnknownParams.Get()
	require.Equal(t, int64(0), unknownParams)
}

func createVtgateEnv(t testing.TB) (*VTGate, *sandboxconn.SandboxConn, context.Context) {
	cell := "aa"
	sb := createSandbox(KsTestSharded)
	sb.ShardSpec = "-"
	executor, _, _, sbc, ctx := createExecutorEnvWithConfig(t, createExecutorConfigWithNormalizer())

	vsm := newVStreamManager(executor.resolver.resolver, executor.serv, cell)
	vtg := newVTGate(executor, executor.resolver, vsm, nil, executor.scatterConn.gateway)

	return vtg, sbc, ctx
}

func TestRebuildTopoGraphs(t *testing.T) {
	cell := "cell1"
	tests := []struct {
		name      string
		keyspaces []string
		setupFunc func(ctx context.Context, ts *topo.Server, factory *memorytopo.Factory) error
		wantErr   string
		checkFunc func(t *testing.T, ctx context.Context, ts *topo.Server, factory *memorytopo.Factory)
	}{
		{
			name:      "Rebuild one srving keyspace only",
			keyspaces: []string{"ks1"},
			setupFunc: func(ctx context.Context, ts *topo.Server, factory *memorytopo.Factory) error {
				// Initially we'll create the keyspace record and the srving vschema that has the keyspace.
				_, err := ts.GetOrCreateShard(ctx, "ks1", "-")
				if err != nil {
					return err
				}
				err = ts.UpdateSrvVSchema(ctx, cell, &vschemapb.SrvVSchema{
					Keyspaces: map[string]*vschemapb.Keyspace{
						"ks1": {
							// We mark the keyspace as sharded to know if the srving vschema is rebuilt.
							// If it is rebuilt, the keyspace will be marked as unsharded.
							Sharded: true,
						},
					},
				})
				return err
			},
			checkFunc: func(t *testing.T, ctx context.Context, ts *topo.Server, factory *memorytopo.Factory) {
				// We expect the srving keyspace to be created.
				// However, the srving vschema shouldn't be rebuilt, because it exists for that keyspace.
				_, err := ts.GetSrvKeyspace(ctx, cell, "ks1")
				require.NoError(t, err)
				srvVSchema, err := ts.GetSrvVSchema(ctx, cell)
				require.NoError(t, err)
				require.Len(t, srvVSchema.Keyspaces, 1)
				require.Contains(t, srvVSchema.Keyspaces, "ks1")
				require.True(t, srvVSchema.Keyspaces["ks1"].Sharded)
			},
		},
		{
			name:      "Error in reading srving keyspace",
			keyspaces: []string{"ks1"},
			setupFunc: func(ctx context.Context, ts *topo.Server, factory *memorytopo.Factory) error {
				// Add an error for reading the srving keyspace file
				factory.AddOperationError(memorytopo.Get, ".*/"+topo.SrvKeyspaceFile, errors.New("simulated topo error"))
				return nil
			},
			wantErr: "vtgate Init: failed to read SrvKeyspace: simulated topo error",
		},
		{
			name:      "Error in writing srving keyspace",
			keyspaces: []string{"ks1"},
			setupFunc: func(ctx context.Context, ts *topo.Server, factory *memorytopo.Factory) error {
				// Add an error for writing the srving keyspace file
				_, err := ts.GetOrCreateShard(ctx, "ks1", "-")
				if err != nil {
					return err
				}
				factory.AddOperationError(memorytopo.Update, ".*/"+topo.SrvKeyspaceFile, errors.New("simulated topo error"))
				return nil
			},
			wantErr: "vtgate Init: failed to RebuildKeyspace: writing serving data failed: simulated topo error",
		},
		{
			name:      "Rebuild srving vschema only",
			keyspaces: []string{"ks1"},
			setupFunc: func(ctx context.Context, ts *topo.Server, factory *memorytopo.Factory) error {
				// Initially we'll create the keyspace record and the srving keyspace.
				_, err := ts.GetOrCreateShard(ctx, "ks1", "-")
				if err != nil {
					return err
				}
				err = ts.UpdateSrvKeyspace(ctx, cell, "ks1", &topodatapb.SrvKeyspace{
					ThrottlerConfig: &topodatapb.ThrottlerConfig{
						// We set this field to know if the srving vschema is rebuilt.
						// If it is rebuilt, then this field will be cleared.
						CustomQuery: "custom query test",
					},
				})
				return err
			},
			checkFunc: func(t *testing.T, ctx context.Context, ts *topo.Server, factory *memorytopo.Factory) {
				// We expect the srving keyspace to not be updated.
				// However, the srving vschema should be built.
				srvKs, err := ts.GetSrvKeyspace(ctx, cell, "ks1")
				require.NoError(t, err)
				require.Equal(t, "custom query test", srvKs.ThrottlerConfig.CustomQuery)
				srvVSchema, err := ts.GetSrvVSchema(ctx, cell)
				require.NoError(t, err)
				require.Len(t, srvVSchema.Keyspaces, 1)
				require.Contains(t, srvVSchema.Keyspaces, "ks1")
				require.False(t, srvVSchema.Keyspaces["ks1"].Sharded)
			},
		},
		{
			name:      "Multiple keyspaces, one requiring rebuilding srving keyspace and vschema",
			keyspaces: []string{"ks1", "ks2"},
			setupFunc: func(ctx context.Context, ts *topo.Server, factory *memorytopo.Factory) error {
				// Initially we'll create the keyspace record and the srving keyspace for the first keyspace.
				_, err := ts.GetOrCreateShard(ctx, "ks1", "-")
				if err != nil {
					return err
				}
				err = ts.UpdateSrvKeyspace(ctx, cell, "ks1", &topodatapb.SrvKeyspace{
					ThrottlerConfig: &topodatapb.ThrottlerConfig{
						// We set this field to know if the srving vschema is rebuilt.
						// If it is rebuilt, then this field will be cleared.
						CustomQuery: "custom query test",
					},
				})
				if err != nil {
					return err
				}
				// Next we'll create the keyspace record and the srving vschema that has the second keyspace.
				_, err = ts.GetOrCreateShard(ctx, "ks2", "-")
				if err != nil {
					return err
				}
				err = ts.UpdateSrvVSchema(ctx, cell, &vschemapb.SrvVSchema{
					Keyspaces: map[string]*vschemapb.Keyspace{
						"ks2": {
							// We mark the keyspace as sharded to know if the srving vschema is rebuilt.
							// If it is rebuilt, the keyspace will be marked as unsharded.
							Sharded: true,
						},
					},
				})
				return err
			},
			checkFunc: func(t *testing.T, ctx context.Context, ts *topo.Server, factory *memorytopo.Factory) {
				// We expect the srving keyspace to not be updated for ks1, but built for ks2.
				// However, the srving vschema should be built again.
				srvKs, err := ts.GetSrvKeyspace(ctx, cell, "ks1")
				require.NoError(t, err)
				require.Equal(t, "custom query test", srvKs.ThrottlerConfig.CustomQuery)
				_, err = ts.GetSrvKeyspace(ctx, cell, "ks2")
				require.NoError(t, err)
				srvVSchema, err := ts.GetSrvVSchema(ctx, cell)
				require.NoError(t, err)
				require.Len(t, srvVSchema.Keyspaces, 2)
				require.Contains(t, srvVSchema.Keyspaces, "ks1")
				require.Contains(t, srvVSchema.Keyspaces, "ks2")
				require.False(t, srvVSchema.Keyspaces["ks1"].Sharded)
				require.False(t, srvVSchema.Keyspaces["ks2"].Sharded)
			},
		},
		{
			name:      "Error in reading srving vschema",
			keyspaces: []string{},
			setupFunc: func(ctx context.Context, ts *topo.Server, factory *memorytopo.Factory) error {
				// Add an error for reading the srving vschema file
				factory.AddOperationError(memorytopo.Get, topo.SrvVSchemaFile, errors.New("simulated topo error"))
				return nil
			},
			wantErr: "vtgate Init: failed to read SrvVSchema: simulated topo error",
		},
		{
			name:      "Error in updating srving vschema",
			keyspaces: []string{},
			setupFunc: func(ctx context.Context, ts *topo.Server, factory *memorytopo.Factory) error {
				// Add an error for writing the srving vschema file
				factory.AddOperationError(memorytopo.Update, topo.SrvVSchemaFile, errors.New("simulated topo error"))
				return nil
			},
			wantErr: "vtgate Init: failed to RebuildSrvVSchema: simulated topo error",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			ts, factory := memorytopo.NewServerAndFactory(ctx, cell)
			err := tt.setupFunc(ctx, ts, factory)
			require.NoError(t, err)

			err = rebuildTopoGraphs(ctx, ts, cell, tt.keyspaces)
			if tt.wantErr != "" {
				require.EqualError(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			tt.checkFunc(t, ctx, ts, factory)
		})
	}
}

func TestBinlogDumpGTID(t *testing.T) {
	origEnableBinlogDump := enableBinlogDump.Get()
	enableBinlogDump.Set(true)
	t.Cleanup(func() {
		enableBinlogDump.Set(origEnableBinlogDump)
	})

	origAuthorizedBinlogUsers := binlogacl.AuthorizedBinlogUsers.Get()
	binlogacl.AuthorizedBinlogUsers.Set(binlogacl.NewAuthorizedBinlogUsers("%"))
	t.Cleanup(func() {
		binlogacl.AuthorizedBinlogUsers.Set(origAuthorizedBinlogUsers)
	})

	executor, sbc1, _, _, ctx := createExecutorEnv(t)
	vtg := newVTGate(executor, executor.resolver, nil, nil, executor.scatterConn.gateway)

	tabletAlias := sbc1.Tablet().Alias

	noopSend := func(*vtgatepb.BinlogDumpResponse) error { return nil }

	t.Run("filename is rejected", func(t *testing.T) {
		err := vtg.BinlogDumpGTID(ctx, &vtgatepb.BinlogDumpGTIDRequest{
			Keyspace:       "TestExecutor",
			Shard:          "-20",
			BinlogFilename: "binlog.000003",
		}, noopSend)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "binlog filename is not supported")
	})

	t.Run("filename is rejected even with tablet alias", func(t *testing.T) {
		err := vtg.BinlogDumpGTID(ctx, &vtgatepb.BinlogDumpGTIDRequest{
			Keyspace:       "TestExecutor",
			Shard:          "-20",
			BinlogFilename: "binlog.000003",
			TabletAlias:    tabletAlias,
		}, noopSend)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "binlog filename is not supported")
	})

	t.Run("position below minimum is rejected", func(t *testing.T) {
		err := vtg.BinlogDumpGTID(ctx, &vtgatepb.BinlogDumpGTIDRequest{
			Keyspace:       "TestExecutor",
			Shard:          "-20",
			BinlogPosition: 3,
		}, noopSend)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "Client requested source to start replication from position < 4")
	})

	t.Run("non-default position is rejected", func(t *testing.T) {
		err := vtg.BinlogDumpGTID(ctx, &vtgatepb.BinlogDumpGTIDRequest{
			Keyspace:       "TestExecutor",
			Shard:          "-20",
			BinlogPosition: 1234,
		}, noopSend)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "only binlog position 4 is supported")
	})

	t.Run("non-default position is rejected even with tablet alias", func(t *testing.T) {
		err := vtg.BinlogDumpGTID(ctx, &vtgatepb.BinlogDumpGTIDRequest{
			Keyspace:       "TestExecutor",
			Shard:          "-20",
			BinlogPosition: 5,
			TabletAlias:    tabletAlias,
		}, noopSend)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "only binlog position 4 is supported")
	})

	t.Run("flags exceeding uint16 rejected", func(t *testing.T) {
		err := vtg.BinlogDumpGTID(ctx, &vtgatepb.BinlogDumpGTIDRequest{
			Keyspace:       "TestExecutor",
			Shard:          "-20",
			BinlogPosition: 4,
			Flags:          0x10000,
		}, noopSend)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "exceeds the 2-byte MySQL protocol field")
	})

	t.Run("zero-value tablet alias routes via gateway", func(t *testing.T) {
		sbc1.BinlogDumpResponses = []*binlogdatapb.BinlogDumpResponse{}

		err := vtg.BinlogDumpGTID(ctx, &vtgatepb.BinlogDumpGTIDRequest{
			Keyspace:       "TestExecutor",
			Shard:          "-20",
			BinlogPosition: 4,
			TabletAlias:    &topodatapb.TabletAlias{},
		}, noopSend)
		require.NoError(t, err)
	})

	t.Run("valid tablet alias routes via QueryServiceByAlias", func(t *testing.T) {
		sbc1.BinlogDumpResponses = []*binlogdatapb.BinlogDumpResponse{}

		err := vtg.BinlogDumpGTID(ctx, &vtgatepb.BinlogDumpGTIDRequest{
			Keyspace:       "TestExecutor",
			Shard:          "-20",
			BinlogPosition: 4,
			TabletAlias:    tabletAlias,
		}, noopSend)
		require.NoError(t, err)
	})
}

func TestRecordAndAnnotateErrorLogs(t *testing.T) {
	logs := logtest.Capture(t, slog.LevelInfo)
	parser := sqlparser.NewTestParser()
	request := map[string]any{"Sql": "select 'request-sentinel'"}

	err := recordAndAnnotateError(vterrors.New(vtrpcpb.Code_INTERNAL, "internal error"), []string{"Execute", "ks", "primary"}, request, logutil.NewThrottledLogger("Execute", time.Minute), parser)
	require.EqualError(t, err, "internal error")
	record := logs.Record(t, "Request failed")
	assert.Equal(t, "ERROR", record["level"])
	assert.Equal(t, "Execute", record["logger"])
	assert.Equal(t, "internal error", record["error"])
	assert.Equal(t, "INTERNAL", record["error_code"])
	assert.Equal(t, "map[Sql:select 'request-sentinel']", record["request"])

	logs.Reset()
	err = recordAndAnnotateError(vterrors.New(vtrpcpb.Code_UNAVAILABLE, "unavailable"), []string{"StreamExecute", "ks", "primary"}, request, logutil.NewThrottledLogger("StreamExecute", time.Minute), parser)
	require.EqualError(t, err, "unavailable")
	record = logs.Record(t, "Request failed")
	assert.Equal(t, "INFO", record["level"])
	assert.Equal(t, "StreamExecute", record["logger"])
	assert.Equal(t, "UNAVAILABLE", record["error_code"])

	for _, record := range logs.Records(t) {
		assert.NotContains(t, record["msg"], "sentinel")
	}
}

// TestExecuteErrorWithTerseErrorsLogsNoClientData checks that with terse
// errors, a failed Execute logs none of the client's SQL, bind variables or
// session, nor the bind variables quoted in the tablet's error.
func TestExecuteErrorWithTerseErrorsLogsNoClientData(t *testing.T) {
	saved := terseErrors
	t.Cleanup(func() { terseErrors = saved })
	terseErrors = true

	vtg, sbc, ctx := createVtgateEnv(t)
	logs := logtest.Capture(t, slog.LevelInfo)
	// The tablet's error quotes the bound query, as vttablet's does.
	sbc.EphemeralShardErr = vterrors.New(vtrpcpb.Code_INTERNAL,
		`internal error: Sql: "select id from t1 where name = :name and val = :vtg1", BindVars: {name: "type:VARCHAR value:\"bv-sentinel\""vtg1: "type:VARCHAR value:\"sql-sentinel\""}`)
	session := &vtgatepb.Session{
		TargetString:         KsTestUnsharded + "@primary",
		UserDefinedVariables: map[string]*querypb.BindVariable{"v": sqltypes.StringBindVariable("session-sentinel")},
	}
	bindVars := map[string]*querypb.BindVariable{"name": sqltypes.StringBindVariable("bv-sentinel")}
	_, _, err := vtg.Execute(ctx, nil, session, "select id from t1 where name = :name and val = 'sql-sentinel'", bindVars, false)
	require.Error(t, err)

	record := logs.Record(t, "Request failed")
	assert.Equal(t, "ERROR", record["level"])
	assert.Equal(t, "map[]", record["request"])
	assert.NotContains(t, logs.String(), "sentinel")
}

func TestHandlePanicLogsPanicValue(t *testing.T) {
	type panicValue struct {
		code   int
		reason string
	}
	tests := []struct {
		name  string
		value any
		want  string
	}{
		{name: "string", value: "panic-string", want: "panic-string"},
		{name: "error", value: errors.New("panic-error"), want: "panic-error"},
		{name: "struct with unexported fields", value: panicValue{code: 7, reason: "panic-struct"}, want: "{7 panic-struct}"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := logtest.Capture(t, slog.LevelInfo)
			err := func() (err error) {
				defer (&VTGate{}).HandlePanic(&err)
				panic(tt.value)
			}()
			require.ErrorContains(t, err, "uncaught panic: "+tt.want)
			assert.Equal(t, tt.want, logs.Record(t, "Uncaught panic")["panic"])
		})
	}
}

func TestHTTPErrorfDoesNotLogTheRequest(t *testing.T) {
	logs := logtest.Capture(t, slog.LevelInfo)
	r := httptest.NewRequest(http.MethodGet, "/api/keyspaces/?token=query-sentinel", nil)
	r.Header.Set("Authorization", "Basic header-sentinel")

	httpErrorf(httptest.NewRecorder(), r, "cannot marshal data: %v", errors.New("boom"))

	record := logs.Record(t, "HTTP error")
	assert.Equal(t, "ERROR", record["level"])
	assert.Equal(t, "/api/keyspaces/", record["url"])
	assert.Equal(t, "cannot marshal data: boom", record["error"])
	// The old line printed the whole request with %#v, headers included.
	assert.NotContains(t, logs.String(), "sentinel")
}
