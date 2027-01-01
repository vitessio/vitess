/*
Copyright 2024 The Vitess Authors.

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

package executorcontext

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/streamlog"

	"vitess.io/vitess/go/sqltypes"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vtgate/engine"
	"vitess.io/vitess/go/vt/vtgate/vtgateservice"

	"vitess.io/vitess/go/vt/key"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/srvtopo"
	"vitess.io/vitess/go/vt/vtgate/logstats"
	"vitess.io/vitess/go/vt/vtgate/vindexes"

	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
	vtgatepb "vitess.io/vitess/go/vt/proto/vtgate"
)

var _ VSchemaOperator = (*fakeVSchemaOperator)(nil)

type fakeVSchemaOperator struct {
	vschema *vindexes.VSchema
}

func (f fakeVSchemaOperator) GetCurrentSrvVschema() *vschemapb.SrvVSchema {
	panic("implement me")
}

func (f fakeVSchemaOperator) UpdateVSchema(ctx context.Context, ksvs *topo.KeyspaceVSchemaInfo, srvvs *vschemapb.SrvVSchema) error {
	panic("implement me")
}

func TestDestinationKeyspace(t *testing.T) {
	ks1 := &vindexes.Keyspace{
		Name:    "ks1",
		Sharded: false,
	}
	ks1Schema := &vindexes.KeyspaceSchema{
		Keyspace: ks1,
		Tables:   nil,
		Vindexes: nil,
		Error:    nil,
	}
	ks2 := &vindexes.Keyspace{
		Name:    "ks2",
		Sharded: false,
	}
	ks2Schema := &vindexes.KeyspaceSchema{
		Keyspace: ks2,
		Tables:   nil,
		Vindexes: nil,
		Error:    nil,
	}
	vschemaWith2KS := &vindexes.VSchema{
		Keyspaces: map[string]*vindexes.KeyspaceSchema{
			ks1.Name: ks1Schema,
			ks2.Name: ks2Schema,
		},
	}

	vschemaWith1KS := &vindexes.VSchema{
		Keyspaces: map[string]*vindexes.KeyspaceSchema{
			ks1.Name: ks1Schema,
		},
	}

	type testCase struct {
		vschema                 *vindexes.VSchema
		targetString, qualifier string
		expectedError           string
		expectedKeyspace        string
		expectedDest            key.ShardDestination
		expectedTabletType      topodatapb.TabletType
	}

	tests := []testCase{{
		vschema:            vschemaWith1KS,
		targetString:       "",
		qualifier:          "",
		expectedKeyspace:   ks1.Name,
		expectedDest:       nil,
		expectedTabletType: topodatapb.TabletType_PRIMARY,
	}, {
		vschema:            vschemaWith1KS,
		targetString:       "ks1",
		qualifier:          "",
		expectedKeyspace:   ks1.Name,
		expectedDest:       nil,
		expectedTabletType: topodatapb.TabletType_PRIMARY,
	}, {
		vschema:            vschemaWith1KS,
		targetString:       "ks1:-80",
		qualifier:          "",
		expectedKeyspace:   ks1.Name,
		expectedDest:       key.DestinationShard("-80"),
		expectedTabletType: topodatapb.TabletType_PRIMARY,
	}, {
		vschema:            vschemaWith1KS,
		targetString:       "ks1@replica",
		qualifier:          "",
		expectedKeyspace:   ks1.Name,
		expectedDest:       nil,
		expectedTabletType: topodatapb.TabletType_REPLICA,
	}, {
		vschema:            vschemaWith1KS,
		targetString:       "ks1:-80@replica",
		qualifier:          "",
		expectedKeyspace:   ks1.Name,
		expectedDest:       key.DestinationShard("-80"),
		expectedTabletType: topodatapb.TabletType_REPLICA,
	}, {
		vschema:            vschemaWith1KS,
		targetString:       "",
		qualifier:          "ks1",
		expectedKeyspace:   ks1.Name,
		expectedDest:       nil,
		expectedTabletType: topodatapb.TabletType_PRIMARY,
	}, {
		vschema:       vschemaWith1KS,
		targetString:  "ks2",
		qualifier:     "",
		expectedError: "VT05003: unknown database 'ks2' in vschema",
	}, {
		vschema:       vschemaWith1KS,
		targetString:  "ks2:-80",
		qualifier:     "",
		expectedError: "VT05003: unknown database 'ks2' in vschema",
	}, {
		vschema:       vschemaWith1KS,
		targetString:  "",
		qualifier:     "ks2",
		expectedError: "VT05003: unknown database 'ks2' in vschema",
	}, {
		vschema:       vschemaWith2KS,
		targetString:  "",
		expectedError: ErrNoKeyspace.Error(),
	}}

	for i, tc := range tests {
		t.Run(strconv.Itoa(i)+tc.targetString, func(t *testing.T) {
			session := NewSafeSession(&vtgatepb.Session{TargetString: tc.targetString})
			impl, _ := NewVCursorImpl(session, sqlparser.MarginComments{}, nil, nil,
				&fakeVSchemaOperator{vschema: tc.vschema}, tc.vschema, nil, nil,
				fakeObserver{}, VCursorConfig{
					DefaultTabletType: topodatapb.TabletType_PRIMARY,
				}, nil)
			impl.vschema = tc.vschema
			dest, keyspace, tabletType, err := impl.TargetDestination(tc.qualifier)
			if tc.expectedError == "" {
				require.NoError(t, err)
				require.Equal(t, tc.expectedDest, dest)
				require.Equal(t, tc.expectedKeyspace, keyspace.Name)
				require.Equal(t, tc.expectedTabletType, tabletType)
			} else {
				require.EqualError(t, err, tc.expectedError)
			}
		})
	}
}

func TestFindViewTarget(t *testing.T) {
	ks1 := &vindexes.Keyspace{
		Name:    "ks1",
		Sharded: false,
	}
	ks1Schema := &vindexes.KeyspaceSchema{
		Keyspace: ks1,
		Tables:   nil,
		Vindexes: nil,
		Error:    nil,
	}
	vschemaWith1KS := &vindexes.VSchema{
		Keyspaces: map[string]*vindexes.KeyspaceSchema{
			ks1.Name: ks1Schema,
		},
	}

	tests := []struct {
		name             string
		tableName        sqlparser.TableName
		expectedDest     key.ShardDestination
		expectedKeyspace string
		expectedNilKS    bool
		expectedError    string
	}{
		{
			name: "shard destination",
			tableName: sqlparser.TableName{
				Qualifier: sqlparser.NewIdentifierCS("ks1:-80"),
				Name:      sqlparser.NewIdentifierCS("v1"),
			},
			expectedDest:     key.DestinationShard("-80"),
			expectedKeyspace: "ks1",
		},
		{
			name: "key range destination",
			tableName: sqlparser.TableName{
				Qualifier: sqlparser.NewIdentifierCS("ks1[-80]"),
				Name:      sqlparser.NewIdentifierCS("v1"),
			},
			expectedDest:     key.DestinationExactKeyRange{KeyRange: &topodatapb.KeyRange{End: []byte{0x80}}},
			expectedKeyspace: "ks1",
		},
		{
			name: "keyspace id destination",
			tableName: sqlparser.TableName{
				Qualifier: sqlparser.NewIdentifierCS("ks1[80]"),
				Name:      sqlparser.NewIdentifierCS("v1"),
			},
			expectedDest:     key.DestinationKeyspaceID([]byte{0x80}),
			expectedKeyspace: "ks1",
		},
		{
			name: "keyspace only",
			tableName: sqlparser.TableName{
				Qualifier: sqlparser.NewIdentifierCS("ks1"),
				Name:      sqlparser.NewIdentifierCS("v1"),
			},
			expectedDest:     nil,
			expectedKeyspace: "ks1",
		},
		{
			name: "unqualified name",
			tableName: sqlparser.TableName{
				Name: sqlparser.NewIdentifierCS("v1"),
			},
			expectedDest:     nil,
			expectedKeyspace: "ks1",
		},
		{
			name: "unknown keyspace",
			tableName: sqlparser.TableName{
				Qualifier: sqlparser.NewIdentifierCS("unknown_ks"),
				Name:      sqlparser.NewIdentifierCS("v1"),
			},
			expectedNilKS: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			session := NewSafeSession(&vtgatepb.Session{})
			impl, _ := NewVCursorImpl(session, sqlparser.MarginComments{}, nil, nil,
				&fakeVSchemaOperator{vschema: vschemaWith1KS}, vschemaWith1KS, nil, nil,
				fakeObserver{}, VCursorConfig{
					DefaultTabletType: topodatapb.TabletType_PRIMARY,
				}, nil)
			impl.vschema = vschemaWith1KS
			dest, ks, err := impl.FindViewTarget(tc.tableName)
			if tc.expectedError != "" {
				require.ErrorContains(t, err, tc.expectedError)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.expectedDest, dest)
			if tc.expectedNilKS {
				require.Nil(t, ks)
			} else {
				require.NotNil(t, ks)
				require.Equal(t, tc.expectedKeyspace, ks.Name)
			}
		})
	}
}

var (
	ks1       = &vindexes.Keyspace{Name: "ks1"}
	ks1Schema = &vindexes.KeyspaceSchema{Keyspace: ks1}
	ks2       = &vindexes.Keyspace{Name: "ks2"}
	ks2Schema = &vindexes.KeyspaceSchema{Keyspace: ks2}
)

var vschemaWith2KS = &vindexes.VSchema{
	Keyspaces: map[string]*vindexes.KeyspaceSchema{
		ks1.Name: ks1Schema,
		ks2.Name: ks2Schema,
	},
}

func TestSetTarget(t *testing.T) {
	type testCase struct {
		vschema       *vindexes.VSchema
		targetString  string
		expectedError string
	}

	tests := []testCase{{
		vschema:      vschemaWith2KS,
		targetString: "",
	}, {
		vschema:      vschemaWith2KS,
		targetString: "ks1",
	}, {
		vschema:      vschemaWith2KS,
		targetString: "ks2",
	}, {
		vschema:       vschemaWith2KS,
		targetString:  "ks3",
		expectedError: "VT05003: unknown database 'ks3' in vschema",
	}, {
		vschema:       vschemaWith2KS,
		targetString:  "ks2@replica",
		expectedError: "can't execute the given command because you have an active transaction",
	}}

	for i, tc := range tests {
		t.Run(fmt.Sprintf("%d#%s", i, tc.targetString), func(t *testing.T) {
			cfg := VCursorConfig{DefaultTabletType: topodatapb.TabletType_PRIMARY}
			vc, _ := NewVCursorImpl(NewSafeSession(&vtgatepb.Session{InTransaction: true}), sqlparser.MarginComments{}, nil, nil, &fakeVSchemaOperator{vschema: tc.vschema}, tc.vschema, nil, nil, fakeObserver{}, cfg, nil)
			vc.vschema = tc.vschema
			err := vc.SetTarget(tc.targetString)
			if tc.expectedError == "" {
				require.NoError(t, err)
				require.Equal(t, vc.SafeSession.TargetString, tc.targetString)
			} else {
				require.EqualError(t, err, tc.expectedError)
			}
		})
	}
}

func TestFirstSortedKeyspace(t *testing.T) {
	ks1Schema := &vindexes.KeyspaceSchema{Keyspace: &vindexes.Keyspace{Name: "xks1"}}
	ks2Schema := &vindexes.KeyspaceSchema{Keyspace: &vindexes.Keyspace{Name: "aks2"}}
	ks3Schema := &vindexes.KeyspaceSchema{Keyspace: &vindexes.Keyspace{Name: "aks1"}}
	vschemaWith2KS := &vindexes.VSchema{
		Keyspaces: map[string]*vindexes.KeyspaceSchema{
			ks1Schema.Keyspace.Name: ks1Schema,
			ks2Schema.Keyspace.Name: ks2Schema,
			ks3Schema.Keyspace.Name: ks3Schema,
		},
	}

	vc, err := NewVCursorImpl(NewSafeSession(nil), sqlparser.MarginComments{}, nil, nil, &fakeVSchemaOperator{vschema: vschemaWith2KS}, vschemaWith2KS, srvtopo.NewResolver(&FakeTopoServer{}, nil, ""), nil, fakeObserver{}, VCursorConfig{}, nil)
	require.NoError(t, err)
	ks, err := vc.FirstSortedKeyspace()
	require.NoError(t, err)
	require.Equal(t, ks3Schema.Keyspace, ks)
}

// TestSetExecQueryTimeout checks that the statement's timeout is the
// QUERY_TIMEOUT_MS directive, otherwise the session's or the default query
// timeout, and that the calls to vttablet send it without the session keeping
// it. A statement that VTGate runs on another statement's behalf takes the
// other statement's timeout, or none, instead.
func TestSetExecQueryTimeout(t *testing.T) {
	safeSession := NewSafeSession(nil)
	vc, err := NewVCursorImpl(safeSession, sqlparser.MarginComments{}, nil, nil, nil, &vindexes.VSchema{}, nil, nil, fakeObserver{}, VCursorConfig{
		// flag timeout
		QueryTimeout: 20,
	}, nil)
	require.NoError(t, err)

	// sentTimeout applies the directive to the statement and returns the
	// timeout that its calls to vttablet send.
	sentTimeout := func(timeout *int) *querypb.ExecuteOptions_AuthoritativeTimeout {
		t.Helper()
		vc.SetExecQueryTimeout(timeout)
		vc.SetStatementOptions(t.Context(), sqlparser.QueryHints{Timeout: timeout})
		require.Nil(t, safeSession.GetOptions().GetTimeout(), "the session kept the timeout")
		options := ExecuteOptions(WithStatementOptions(t.Context(), vc.StatementOptions()), safeSession)
		if options.GetTimeout() == nil {
			return nil
		}
		return options.Timeout.(*querypb.ExecuteOptions_AuthoritativeTimeout)
	}

	timeout := sentTimeout(nil)
	require.Equal(t, 20*time.Millisecond, vc.queryTimeout)
	require.NotNil(t, timeout)
	require.EqualValues(t, 20, timeout.AuthoritativeTimeout)

	// session timeout
	safeSession.SetQueryTimeout(40)
	timeout = sentTimeout(nil)
	require.Equal(t, 40*time.Millisecond, vc.queryTimeout)
	require.NotNil(t, timeout)
	require.EqualValues(t, 40, timeout.AuthoritativeTimeout)

	// query hint timeout
	timeoutQueryHint := 60
	timeout = sentTimeout(&timeoutQueryHint)
	require.Equal(t, 60*time.Millisecond, vc.queryTimeout)
	require.NotNil(t, timeout)
	require.EqualValues(t, 60, timeout.AuthoritativeTimeout)

	// query hint timeout - infinite
	timeoutQueryHint = 0
	timeout = sentTimeout(&timeoutQueryHint)
	require.Equal(t, 0*time.Millisecond, vc.queryTimeout)
	require.NotNil(t, timeout)
	require.EqualValues(t, 0, timeout.AuthoritativeTimeout)

	// reset flag timeout
	vc.config.QueryTimeout = 0
	safeSession.SetQueryTimeout(0)
	timeout = sentTimeout(nil)
	require.Equal(t, 0*time.Millisecond, vc.queryTimeout)
	require.Nil(t, timeout)

	// A statement that VTGate runs on another statement's behalf, such as a
	// lookup vindex query, runs with the other statement's timeout rather
	// than a shorter default.
	vc.config.QueryTimeout = 20
	outerTimeout := int64(1000)
	outer := &StatementOptions{timeout: &outerTimeout}
	vc.SetExecQueryTimeout(nil)
	require.Equal(t, 20*time.Millisecond, vc.queryTimeout)
	vc.SetStatementOptions(WithStatementOptions(t.Context(), outer), sqlparser.QueryHints{})
	require.Equal(t, time.Second, vc.queryTimeout)

	// The revert of a statement whose context is done runs without the
	// statement's timeout, and without the default.
	vc.SetExecQueryTimeout(nil)
	require.Equal(t, 20*time.Millisecond, vc.queryTimeout)
	vc.SetStatementOptions(WithStatementOptions(t.Context(), outer.WithoutTimeout()), sqlparser.QueryHints{})
	require.Equal(t, 0*time.Millisecond, vc.queryTimeout)
}

func TestRecordMirrorStats(t *testing.T) {
	safeSession := NewSafeSession(nil)
	logStats := logstats.NewLogStats(t.Context(), t.Name(), "select 1", "", nil, streamlog.NewQueryLogConfigForTest())
	vc, err := NewVCursorImpl(safeSession, sqlparser.MarginComments{}, nil, logStats, nil, &vindexes.VSchema{}, nil, nil, fakeObserver{}, VCursorConfig{}, nil)
	require.NoError(t, err)

	require.Zero(t, logStats.MirrorSourceExecuteTime)
	require.Zero(t, logStats.MirrorTargetExecuteTime)
	require.NoError(t, logStats.MirrorTargetError)

	vc.RecordMirrorStats(10*time.Millisecond, 20*time.Millisecond, errors.New("test error"))

	require.Equal(t, 10*time.Millisecond, logStats.MirrorSourceExecuteTime)
	require.Equal(t, 20*time.Millisecond, logStats.MirrorTargetExecuteTime)
	require.ErrorContains(t, logStats.MirrorTargetError, "test error")
}

type fakeExecutor struct{}

func (f fakeExecutor) Execute(ctx context.Context, mysqlCtx vtgateservice.MySQLConnection, method string, session *SafeSession, s string, vars map[string]*querypb.BindVariable, prepared bool) (*sqltypes.Result, error) {
	// TODO implement me
	panic("implement me")
}

func (f fakeExecutor) ExecuteMultiShard(ctx context.Context, primitive engine.Primitive, rss []*srvtopo.ResolvedShard, queries []*querypb.BoundQuery, session *SafeSession, autocommit bool, ignoreMaxMemoryRows bool, resultsObserver ResultsObserver, fetchLastInsertID bool) (qr *sqltypes.Result, errs []error) {
	// TODO implement me
	panic("implement me")
}

func (f fakeExecutor) ExecuteMultiShardPerShard(ctx context.Context, primitive engine.Primitive, rss []*srvtopo.ResolvedShard, queries []*querypb.BoundQuery, session *SafeSession, autocommit bool, resultsObserver ResultsObserver, fetchLastInsertID bool) (results []*sqltypes.Result, errs []error) {
	// TODO implement me
	panic("implement me")
}

func (f fakeExecutor) StreamExecuteMulti(ctx context.Context, primitive engine.Primitive, query string, rss []*srvtopo.ResolvedShard, vars []map[string]*querypb.BindVariable, session *SafeSession, autocommit bool, callback func(reply *sqltypes.Result) error, observer ResultsObserver, fetchLastInsertID bool) []error {
	// TODO implement me
	panic("implement me")
}

func (f fakeExecutor) ExecuteLock(ctx context.Context, rs *srvtopo.ResolvedShard, query *querypb.BoundQuery, session *SafeSession, lockFuncType sqlparser.LockingFuncType) (*sqltypes.Result, error) {
	// TODO implement me
	panic("implement me")
}

func (f fakeExecutor) Commit(ctx context.Context, safeSession *SafeSession) error {
	// TODO implement me
	panic("implement me")
}

func (f fakeExecutor) ExecuteMessageStream(ctx context.Context, rss []*srvtopo.ResolvedShard, name string, callback func(*sqltypes.Result) error) error {
	// TODO implement me
	panic("implement me")
}

func (f fakeExecutor) ExecuteVStream(ctx context.Context, rss []*srvtopo.ResolvedShard, filter *binlogdatapb.Filter, gtid string, callback func(evs []*binlogdatapb.VEvent) error) error {
	// TODO implement me
	panic("implement me")
}

func (f fakeExecutor) ReleaseLock(ctx context.Context, session *SafeSession) error {
	// TODO implement me
	panic("implement me")
}

func (f fakeExecutor) ShowVitessReplicationStatus(ctx context.Context, filter *sqlparser.ShowFilter) (*sqltypes.Result, error) {
	// TODO implement me
	panic("implement me")
}

func (f fakeExecutor) ShowShards(ctx context.Context, filter *sqlparser.ShowFilter, destTabletType topodatapb.TabletType) (*sqltypes.Result, error) {
	// TODO implement me
	panic("implement me")
}

func (f fakeExecutor) ShowTablets(filter *sqlparser.ShowFilter) (*sqltypes.Result, error) {
	// TODO implement me
	panic("implement me")
}

func (f fakeExecutor) ShowVitessMetadata(ctx context.Context, filter *sqlparser.ShowFilter) (*sqltypes.Result, error) {
	// TODO implement me
	panic("implement me")
}

func (f fakeExecutor) SetVitessMetadata(ctx context.Context, name, value string) error {
	// TODO implement me
	panic("implement me")
}

func (f fakeExecutor) ParseDestinationTarget(targetString string) (string, topodatapb.TabletType, key.ShardDestination, *topodatapb.TabletAlias, error) {
	// TODO implement me
	panic("implement me")
}

func (f fakeExecutor) VSchema() *vindexes.VSchema {
	// TODO implement me
	panic("implement me")
}

func (f fakeExecutor) PlanPrepareStmt(context.Context, *SafeSession, string) (*engine.Plan, error) {
	// TODO implement me
	panic("implement me")
}

func (f fakeExecutor) Environment() *vtenv.Environment {
	return vtenv.NewTestEnv()
}

func (f fakeExecutor) ReadTransaction(ctx context.Context, transactionID string) (*querypb.TransactionMetadata, error) {
	// TODO implement me
	panic("implement me")
}

func (f fakeExecutor) UnresolvedTransactions(ctx context.Context, targets []*querypb.Target) ([]*querypb.TransactionMetadata, error) {
	// TODO implement me
	panic("implement me")
}

func (f fakeExecutor) AddWarningCount(name string, value int64) {
	// TODO implement me
	panic("implement me")
}

var _ iExecute = (*fakeExecutor)(nil)

type fakeObserver struct{}

func (f fakeObserver) Observe(*sqltypes.Result) {
}

var _ ResultsObserver = (*fakeObserver)(nil)

func TestAllowCrossKeyspaceReads(t *testing.T) {
	ks1 := &vindexes.Keyspace{Name: "ks1"}
	ks2 := &vindexes.Keyspace{Name: "ks2"}
	vschema := &vindexes.VSchema{
		Keyspaces: map[string]*vindexes.KeyspaceSchema{
			ks1.Name: {Keyspace: ks1, PreventCrossKeyspaceReads: true},
			ks2.Name: {Keyspace: ks2, PreventCrossKeyspaceReads: false},
		},
	}

	tests := []struct {
		name                      string
		preventCrossKeyspaceReads bool
		keyspace                  string
		expectedAllowed           bool
		expectedError             string
	}{
		{
			name:            "allowed by default",
			keyspace:        ks2.Name,
			expectedAllowed: true,
		},
		{
			name:            "denied by keyspace vschema setting",
			keyspace:        ks1.Name,
			expectedAllowed: false,
		},
		{
			name:                      "denied by vtgate flag",
			preventCrossKeyspaceReads: true,
			keyspace:                  ks2.Name,
			expectedAllowed:           false,
		},
		{
			name:            "vtgate flag false does not override keyspace deny",
			keyspace:        ks1.Name,
			expectedAllowed: false,
		},
		{
			name:          "unknown keyspace",
			keyspace:      "unknown",
			expectedError: "cannot find keyspace for: unknown",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := VCursorConfig{PreventCrossKeyspaceReads: tt.preventCrossKeyspaceReads}
			vc, err := NewVCursorImpl(NewSafeSession(nil), sqlparser.MarginComments{}, nil, nil, nil, vschema, nil, nil, fakeObserver{}, cfg, nil)
			require.NoError(t, err)

			allowed, err := vc.AllowCrossKeyspaceReads(tt.keyspace)
			if tt.expectedError != "" {
				require.ErrorContains(t, err, tt.expectedError)
			} else {
				require.NoError(t, err)
				require.Equal(t, tt.expectedAllowed, allowed)
			}
		})
	}
}

// TestSetStatementOptionsPriority checks that the statement's priority is
// clamped to the valid range, and that the session doesn't keep it.
func TestSetStatementOptionsPriority(t *testing.T) {
	tests := []struct {
		name         string
		priority     string
		wantPriority string
	}{
		{
			name:         "empty priority",
			priority:     "",
			wantPriority: "",
		},
		{
			name:         "priority 0",
			priority:     "0",
			wantPriority: "0",
		},
		{
			name:         "priority 50",
			priority:     "50",
			wantPriority: "50",
		},
		{
			name:         "priority 100",
			priority:     "100",
			wantPriority: "100",
		},
		{
			name:         "negative priority clamped to 0",
			priority:     "-10",
			wantPriority: "0",
		},
		{
			name:         "priority above max clamped to 100",
			priority:     "999",
			wantPriority: "100",
		},
		{
			name:         "invalid priority ignored",
			priority:     "not_a_number",
			wantPriority: "",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			vc := &VCursorImpl{
				SafeSession: NewSafeSession(&vtgatepb.Session{}),
			}
			vc.SetStatementOptions(t.Context(), sqlparser.QueryHints{Priority: tc.priority})
			require.Equal(t, tc.wantPriority, vc.StatementOptions().Priority)
			require.Nil(t, vc.SafeSession.Options)
		})
	}
}

func TestGetQueryPriority(t *testing.T) {
	tests := []struct {
		name              string
		options           *querypb.ExecuteOptions
		statementPriority string
		wantResult        int
	}{
		{
			name:       "nil options",
			options:    nil,
			wantResult: 0,
		},
		{
			name:       "empty priority",
			options:    &querypb.ExecuteOptions{},
			wantResult: 0,
		},
		{
			name:       "priority 0",
			options:    &querypb.ExecuteOptions{Priority: "0"},
			wantResult: 0,
		},
		{
			name:       "priority 50",
			options:    &querypb.ExecuteOptions{Priority: "50"},
			wantResult: 50,
		},
		{
			name:       "priority 100",
			options:    &querypb.ExecuteOptions{Priority: "100"},
			wantResult: 100,
		},
		{
			name:       "negative priority clamped to 0",
			options:    &querypb.ExecuteOptions{Priority: "-10"},
			wantResult: 0,
		},
		{
			name:       "above max priority clamped to 100",
			options:    &querypb.ExecuteOptions{Priority: "200"},
			wantResult: 100,
		},
		{
			name:       "invalid priority is ignored",
			options:    &querypb.ExecuteOptions{Priority: "not_a_number"},
			wantResult: 0,
		},
		{
			name:              "statement priority replaces an invalid session priority",
			options:           &querypb.ExecuteOptions{Priority: "not_a_number"},
			statementPriority: "30",
			wantResult:        30,
		},
		{
			name:              "statement priority without session options",
			statementPriority: "30",
			wantResult:        30,
		},
		{
			name:              "statement priority replaces the session's",
			options:           &querypb.ExecuteOptions{Priority: "50"},
			statementPriority: "30",
			wantResult:        30,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			vc := &VCursorImpl{
				SafeSession: NewSafeSession(&vtgatepb.Session{
					Options: tc.options,
				}),
			}
			vc.SetStatementOptions(t.Context(), sqlparser.QueryHints{Priority: tc.statementPriority})
			result, err := vc.GetQueryPriority()
			require.NoError(t, err)
			require.Equal(t, tc.wantResult, result)
		})
	}
}

// TestClonesKeepStatementPriority checks that the vcursors that VTGate clones
// for a statement's mirrored queries, warming reads and standalone primitives
// keep the statement's priority, which their own warming reads are weighed by.
func TestClonesKeepStatementPriority(t *testing.T) {
	vc := &VCursorImpl{
		SafeSession: NewSafeSession(&vtgatepb.Session{
			Options: &querypb.ExecuteOptions{Priority: "50"},
		}),
	}
	vc.SetStatementOptions(t.Context(), sqlparser.QueryHints{Priority: "30"})

	clones := []struct {
		name string
		vc   engine.VCursor
	}{
		{name: "mirroring", vc: vc.CloneForMirroring(t.Context())},
		{name: "replica warming", vc: vc.CloneForReplicaWarming(t.Context())},
		{name: "autocommit", vc: vc.cloneWithAutocommitSession()},
	}
	for _, clone := range clones {
		t.Run(clone.name, func(t *testing.T) {
			priority, err := clone.vc.GetQueryPriority()
			require.NoError(t, err)
			require.Equal(t, 30, priority)
		})
	}
}

// TestClonesKeepRequestDirectives checks that the vcursors that VTGate clones
// for a statement's mirrored queries, warming reads and standalone primitives
// put the statement's request-only comment directive blocks back into the
// queries that they send.
func TestClonesKeepRequestDirectives(t *testing.T) {
	const sql = "select /*vt+ WORKLOAD_NAME=w1 PRIORITY=10 */ id from t"
	stmt, err := sqlparser.NewTestParser().Parse(sql)
	require.NoError(t, err)
	vc := &VCursorImpl{SafeSession: NewSafeSession(&vtgatepb.Session{})}
	vc.SetRequestDirectives(sqlparser.ReplaceRequestDirectives(stmt))
	query := sqlparser.String(stmt)
	require.Contains(t, query, sqlparser.DirectiveRequestDirectives)

	clones := []struct {
		name string
		vc   engine.VCursor
	}{
		{name: "mirroring", vc: vc.CloneForMirroring(t.Context())},
		{name: "replica warming", vc: vc.CloneForReplicaWarming(t.Context())},
		{name: "autocommit", vc: vc.cloneWithAutocommitSession()},
	}
	for _, clone := range clones {
		t.Run(clone.name, func(t *testing.T) {
			got := clone.vc.(*VCursorImpl).outgoingQuery(query)
			require.Contains(t, got, "select /*vt+ WORKLOAD_NAME=w1 PRIORITY=10 */ id from t")
			require.NotContains(t, got, sqlparser.DirectiveRequestDirectives)
		})
	}
}

// TestPrepareSetVarCommentSortsVariables checks that the SET_VAR hint lists the
// session's variables sorted by name, on every rendering, skipping the variables
// that SET_VAR cannot carry.
func TestPrepareSetVarCommentSortsVariables(t *testing.T) {
	safeSession := NewSafeSession(&vtgatepb.Session{SystemVariables: map[string]string{
		"sql_safe_updates":        "1",
		"unique_checks":           "0",
		"sql_mode":                "'ANSI'",
		"max_execution_time":      "100",
		"big_tables":              "1",
		"join_buffer_size":        "262144",
		"sort_buffer_size":        "262144",
		"group_concat_max_len":    "4096",
		"div_precision_increment": "6",
		"max_tmp_tables":          "1", // not settable through SET_VAR
		"autocommit":              "1", // handled by vtgate itself
	}})
	vc, err := NewVCursorImpl(safeSession, sqlparser.MarginComments{}, nil, nil, nil, &vindexes.VSchema{}, nil, nil, fakeObserver{}, VCursorConfig{}, nil)
	require.NoError(t, err)

	want := "SET_VAR(big_tables = 1) SET_VAR(div_precision_increment = 6) SET_VAR(group_concat_max_len = 4096) " +
		"SET_VAR(join_buffer_size = 262144) SET_VAR(max_execution_time = 100) SET_VAR(sort_buffer_size = 262144) " +
		"SET_VAR(sql_mode = 'ANSI') SET_VAR(sql_safe_updates = 1) SET_VAR(unique_checks = 0)"
	for range 100 {
		require.Equal(t, want, vc.PrepareSetVarComment())
	}
}

func TestPrepareSetVarComment(t *testing.T) {
	tcases := []struct {
		name             string
		sysVars          map[string]string
		want             string
		wantReservedConn bool
	}{{
		name:    "clean values are emitted as hints",
		sysVars: map[string]string{"sql_mode": "'only_full_group_by'"},
		want:    "SET_VAR(sql_mode = 'only_full_group_by')",
	}, {
		name:             "value containing the comment terminator falls back to a reserved connection",
		sysVars:          map[string]string{"optimizer_switch": "'x */ select 1 -- '", "sql_mode": "'only_full_group_by'"},
		want:             "SET_VAR(sql_mode = 'only_full_group_by')",
		wantReservedConn: true,
	}, {
		name:    "variables without SET_VAR support are not inspected",
		sysVars: map[string]string{"sql_notes": "'x */ select 1 -- '"},
		want:    "",
	}}
	for _, tc := range tcases {
		t.Run(tc.name, func(t *testing.T) {
			session := NewSafeSession(&vtgatepb.Session{SystemVariables: tc.sysVars})
			vc, err := NewVCursorImpl(session, sqlparser.MarginComments{}, nil, nil, nil, &vindexes.VSchema{}, nil, nil, fakeObserver{}, VCursorConfig{}, nil)
			require.NoError(t, err)

			got := vc.PrepareSetVarComment()
			require.Equal(t, tc.want, got)
			require.Equal(t, tc.wantReservedConn, session.InReservedConn())
		})
	}
}

// TestWrapCallbackLastInsertIDConcurrent hammers the wrapped stream callback
// from many goroutines against one session. A single streamed scatter route
// already produces that shape: StreamExecuteMulti runs one goroutine per shard
// and does not serialize the callback. A parallel streamed union does the same
// by driving each source through its own stream. With a direct field write
// this fails under -race; through the locked setter it passes.
func TestWrapCallbackLastInsertIDConcurrent(t *testing.T) {
	for _, withStats := range []bool{false, true} {
		t.Run(fmt.Sprintf("interOpStats=%t", withStats), func(t *testing.T) {
			vc := &VCursorImpl{SafeSession: NewSafeSession(&vtgatepb.Session{})}
			if withStats {
				vc.interOpStats = make(map[engine.Primitive]engine.RowsReceived)
			}
			cb := vc.wrapCallback(func(*sqltypes.Result) error { return nil }, nil)

			const goroutines = 32
			var wg sync.WaitGroup
			wg.Add(goroutines)
			for i := range goroutines {
				go func(id uint64) {
					defer wg.Done()
					_ = cb(&sqltypes.Result{InsertID: id, InsertIDChanged: true})
				}(uint64(i + 1))
			}
			wg.Wait()

			// any writer may win; the guarantee under test is no data race,
			// not which id lands last
			require.NotZero(t, vc.SafeSession.GetLastInsertId())
		})
	}
}

// insertIDExecutor answers every ExecuteMultiShard with a fresh result
// carrying an InsertID, the way an autocommit insert reports it.
type insertIDExecutor struct {
	fakeExecutor
	nextID atomic.Uint64
}

func (e *insertIDExecutor) ExecuteMultiShard(ctx context.Context, primitive engine.Primitive, rss []*srvtopo.ResolvedShard, queries []*querypb.BoundQuery, session *SafeSession, autocommit bool, ignoreMaxMemoryRows bool, resultsObserver ResultsObserver, fetchLastInsertID bool) (*sqltypes.Result, []error) {
	return &sqltypes.Result{InsertID: e.nextID.Add(1), InsertIDChanged: true}, make([]error, len(rss))
}

// TestExecuteMultiShardLastInsertIDConcurrent drives ExecuteMultiShard from
// many goroutines against one session, the way a buffered UNION ALL outside a
// transaction runs each source concurrently through Concatenate.parallelExec.
// With a direct field write this fails under -race; through the locked setter
// it passes.
func TestExecuteMultiShardLastInsertIDConcurrent(t *testing.T) {
	vc := &VCursorImpl{
		SafeSession: NewSafeSession(&vtgatepb.Session{}),
		executor:    &insertIDExecutor{},
		logStats:    logstats.NewLogStats(t.Context(), t.Name(), "", "", nil, streamlog.NewQueryLogConfigForTest()),
	}
	rss := []*srvtopo.ResolvedShard{{}}
	queries := []*querypb.BoundQuery{{}}

	const goroutines = 32
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for range goroutines {
		go func() {
			defer wg.Done()
			qr, errs := vc.ExecuteMultiShard(t.Context(), nil, rss, queries, false, true, true)
			if qr == nil || len(errs) != len(rss) {
				t.Errorf("ExecuteMultiShard returned qr=%v errs=%v", qr, errs)
			}
		}()
	}
	wg.Wait()

	// any writer may win; the guarantee under test is no data race,
	// not which id lands last
	require.NotZero(t, vc.SafeSession.GetLastInsertId())
}
