/*
Copyright 2025 The Vitess Authors.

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

package vtcombo

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/grpcclient"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/queryservice"
	"vitess.io/vitess/go/vt/vttablet/tabletserver"

	querypb "vitess.io/vitess/go/vt/proto/query"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

func TestInitRoutingRules(t *testing.T) {
	tests := []struct {
		name  string
		rules *vschemapb.RoutingRules
	}{
		{
			name:  "nil routing rules",
			rules: nil,
		},
		{
			name: "valid routing rules",
			rules: &vschemapb.RoutingRules{
				Rules: []*vschemapb.RoutingRule{
					{
						FromTable: "table1",
						ToTables:  []string{"table2"},
					},
				},
			},
		},
		{
			name: "empty routing rules",
			rules: &vschemapb.RoutingRules{
				Rules: []*vschemapb.RoutingRule{},
			},
		},
		{
			name: "multiple routing rules",
			rules: &vschemapb.RoutingRules{
				Rules: []*vschemapb.RoutingRule{
					{
						FromTable: "table1",
						ToTables:  []string{"table2"},
					},
					{
						FromTable: "table3",
						ToTables:  []string{"table4", "table5"},
					},
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			ts := memorytopo.NewServer(ctx, "cell1")

			err := InitRoutingRules(ctx, ts, tt.rules)
			require.NoError(t, err)

			if tt.rules != nil && len(tt.rules.Rules) > 0 {
				savedRules, err := ts.GetRoutingRules(ctx)
				require.NoError(t, err)
				require.NotNil(t, savedRules)
				assert.Equal(t, tt.rules.Rules, savedRules.Rules)
			}
		})
	}
}

func TestInitMirrorRules(t *testing.T) {
	tests := []struct {
		name  string
		rules *vschemapb.MirrorRules
	}{
		{
			name:  "nil mirror rules",
			rules: nil,
		},
		{
			name: "valid mirror rules",
			rules: &vschemapb.MirrorRules{
				Rules: []*vschemapb.MirrorRule{
					{
						FromTable: "table1",
						ToTable:   "table2",
						Percent:   50.0,
					},
				},
			},
		},
		{
			name: "empty mirror rules",
			rules: &vschemapb.MirrorRules{
				Rules: []*vschemapb.MirrorRule{},
			},
		},
		{
			name: "multiple mirror rules with different percentages",
			rules: &vschemapb.MirrorRules{
				Rules: []*vschemapb.MirrorRule{
					{
						FromTable: "table1",
						ToTable:   "table2",
						Percent:   50.0,
					},
					{
						FromTable: "table3",
						ToTable:   "table4",
						Percent:   100.0,
					},
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			ts := memorytopo.NewServer(ctx, "cell1")

			err := InitMirrorRules(ctx, ts, tt.rules)
			require.NoError(t, err)

			if tt.rules != nil && len(tt.rules.Rules) > 0 {
				savedRules, err := ts.GetMirrorRules(ctx)
				require.NoError(t, err)
				require.NotNil(t, savedRules)
				assert.Equal(t, tt.rules.Rules, savedRules.Rules)
			}
		})
	}
}

func TestDialer(t *testing.T) {
	originalTabletMap := tabletMap
	t.Cleanup(func() {
		tabletMap = originalTabletMap
	})

	tests := []struct {
		name          string
		setupTablet   func() *topodatapb.Tablet
		expectError   bool
		errorContains string
	}{
		{
			name: "tablet exists in map",
			setupTablet: func() *topodatapb.Tablet {
				tabletMap = make(map[uint32]*comboTablet)
				tabletMap[100] = &comboTablet{
					alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  100,
					},
					keyspace: "test_keyspace",
					shard:    "0",
				}
				return &topodatapb.Tablet{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  100,
					},
				}
			},
			expectError: false,
		},
		{
			name: "tablet does not exist in map",
			setupTablet: func() *topodatapb.Tablet {
				tabletMap = make(map[uint32]*comboTablet)
				return &topodatapb.Tablet{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  999,
					},
				}
			},
			expectError:   true,
			errorContains: "connection refused",
		},
		{
			name: "empty tablet map",
			setupTablet: func() *topodatapb.Tablet {
				tabletMap = make(map[uint32]*comboTablet)
				return &topodatapb.Tablet{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  1,
					},
				}
			},
			expectError:   true,
			errorContains: "connection refused",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			tablet := tt.setupTablet()

			qs, err := dialer(ctx, tablet, grpcclient.FailFast(false))

			if tt.expectError {
				require.Error(t, err)
				if tt.errorContains != "" {
					assert.Contains(t, err.Error(), tt.errorContains)
				}
				assert.Nil(t, qs)
			} else {
				require.NoError(t, err)
				require.NotNil(t, qs)

				itc, ok := qs.(*internalTabletConn)
				require.True(t, ok, "dialer should return *internalTabletConn")
				assert.NotNil(t, itc.tablet)
				assert.Equal(t, tablet, itc.topoTablet)
			}
		})
	}
}

// TestTabletRegistryConcurrentLifecycle exercises registry mutation alongside
// concurrent dialer lookups and snapshot iteration.
func TestTabletRegistryConcurrentLifecycle(t *testing.T) {
	tabletMapMu.Lock()
	originalTabletMap := tabletMap
	tabletMap = make(map[uint32]*comboTablet)
	tabletMapMu.Unlock()
	t.Cleanup(func() {
		tabletMapMu.Lock()
		tabletMap = originalTabletMap
		tabletMapMu.Unlock()
	})

	ctx := t.Context()
	var workers sync.WaitGroup
	for worker := range 8 {
		workers.Go(func() {
			uid := uint32(worker + 1)
			keyspace := fmt.Sprintf("example_%d", worker)
			alias := &topodatapb.TabletAlias{Cell: "test", Uid: uid}
			tablet := &comboTablet{uid: uid, keyspace: keyspace, alias: alias}
			for range 1000 {
				registerTablet(tablet)
				conn, err := dialer(ctx, &topodatapb.Tablet{Alias: alias}, grpcclient.FailFast(false))
				if err != nil {
					assert.NoError(t, err, "registered tablet unavailable")
					return
				}
				assert.NotNil(t, conn, "registered tablet unavailable")
				// Snapshot iteration must be safe while other workers mutate the map.
				for _, current := range snapshotTablets() {
					_, _ = lookupTablet(current.uid)
				}
				unregisterTablet(uid)
				_, ok := lookupTablet(uid)
				assert.False(t, ok, "detached tablet remains in registry")
			}
		})
	}
	workers.Wait()
}

func TestInternalTabletConn_Tablet(t *testing.T) {
	expectedTablet := &topodatapb.Tablet{
		Alias: &topodatapb.TabletAlias{
			Cell: "cell1",
			Uid:  100,
		},
		Keyspace: "test_keyspace",
		Shard:    "0",
	}

	itc := &internalTabletConn{
		topoTablet: expectedTablet,
	}

	result := itc.Tablet()
	assert.Equal(t, expectedTablet, result)
}

func TestInternalTabletConn_Close(t *testing.T) {
	ctx := t.Context()
	itc := &internalTabletConn{}

	err := itc.Close(ctx)
	assert.NoError(t, err)
}

func TestInternalTabletManagerClient_Ping(t *testing.T) {
	originalTabletMap := tabletMap
	t.Cleanup(func() {
		tabletMap = originalTabletMap
	})

	tests := []struct {
		name        string
		setupTablet func() *topodatapb.Tablet
		expectError bool
	}{
		{
			name: "tablet exists",
			setupTablet: func() *topodatapb.Tablet {
				tabletMap = make(map[uint32]*comboTablet)
				tabletMap[100] = &comboTablet{
					alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  100,
					},
				}
				return &topodatapb.Tablet{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  100,
					},
				}
			},
			expectError: false,
		},
		{
			name: "tablet does not exist",
			setupTablet: func() *topodatapb.Tablet {
				tabletMap = make(map[uint32]*comboTablet)
				return &topodatapb.Tablet{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  999,
					},
				}
			},
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			itmc := &internalTabletManagerClient{}
			tablet := tt.setupTablet()

			err := itmc.Ping(ctx, tablet)

			if tt.expectError {
				require.Error(t, err)
				assert.Contains(t, err.Error(), "cannot find tablet")
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestInternalTabletManagerClient_TabletNotFoundErrors(t *testing.T) {
	originalTabletMap := tabletMap
	t.Cleanup(func() {
		tabletMap = originalTabletMap
	})

	ctx := t.Context()
	itmc := &internalTabletManagerClient{}

	tabletMap = make(map[uint32]*comboTablet)

	tablet := &topodatapb.Tablet{
		Alias: &topodatapb.TabletAlias{Cell: "cell1", Uid: 999},
	}

	tests := []struct {
		name   string
		errGen func() error
	}{
		{"GetSchema", func() error {
			_, err := itmc.GetSchema(ctx, tablet, &tabletmanagerdatapb.GetSchemaRequest{})
			return err
		}},
		{"GetPermissions", func() error {
			_, err := itmc.GetPermissions(ctx, tablet)
			return err
		}},
		{"GetGlobalStatusVars", func() error {
			_, err := itmc.GetGlobalStatusVars(ctx, tablet, nil)
			return err
		}},
		{"ChangeTags", func() error {
			_, err := itmc.ChangeTags(ctx, tablet, nil, false)
			return err
		}},
		{"ChangeType", func() error {
			return itmc.ChangeType(ctx, tablet, topodatapb.TabletType_REPLICA, false)
		}},
		{"Sleep", func() error {
			return itmc.Sleep(ctx, tablet, time.Second)
		}},
		{"RefreshState", func() error {
			return itmc.RefreshState(ctx, tablet)
		}},
		{"RunHealthCheck", func() error {
			return itmc.RunHealthCheck(ctx, tablet)
		}},
		{"ReloadSchema", func() error {
			return itmc.ReloadSchema(ctx, tablet, "")
		}},
		{"PreflightSchema", func() error {
			_, err := itmc.PreflightSchema(ctx, tablet, nil)
			return err
		}},
		{"ApplySchema", func() error {
			_, err := itmc.ApplySchema(ctx, tablet, nil)
			return err
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.errGen()
			require.Error(t, err)
			assert.Contains(t, err.Error(), "cannot find tablet")
		})
	}
}

type fakeStreamController struct {
	tabletserver.Controller
	qs queryservice.QueryService
}

func (f *fakeStreamController) QueryService() queryservice.QueryService {
	return f.qs
}

type fakeStreamQueryService struct {
	queryservice.QueryService
	tabletErr error
	batchErr  error
}

func (f *fakeStreamQueryService) runStream(callback func(*sqltypes.Result) error) error {
	if f.tabletErr != nil {
		return f.tabletErr
	}
	return callback(&sqltypes.Result{})
}

func (f *fakeStreamQueryService) StreamExecute(_ context.Context, _ queryservice.Session, _ *querypb.Target, _ string, _ map[string]*querypb.BindVariable, _, _ int64, _ *querypb.ExecuteOptions, callback func(*sqltypes.Result) error) error {
	return f.runStream(callback)
}

func (f *fakeStreamQueryService) BeginStreamExecute(_ context.Context, _ queryservice.Session, _ *querypb.Target, _ []string, _ string, _ map[string]*querypb.BindVariable, _ int64, _ *querypb.ExecuteOptions, callback func(*sqltypes.Result) error) (queryservice.TransactionState, error) {
	return queryservice.TransactionState{}, f.runStream(callback)
}

func (f *fakeStreamQueryService) ReserveBeginStreamExecute(_ context.Context, _ queryservice.Session, _ *querypb.Target, _, _ []string, _ string, _ map[string]*querypb.BindVariable, _ *querypb.ExecuteOptions, callback func(*sqltypes.Result) error) (queryservice.ReservedTransactionState, error) {
	return queryservice.ReservedTransactionState{}, f.runStream(callback)
}

func (f *fakeStreamQueryService) ReserveStreamExecute(_ context.Context, _ queryservice.Session, _ *querypb.Target, _ []string, _ string, _ map[string]*querypb.BindVariable, _ int64, _ *querypb.ExecuteOptions, callback func(*sqltypes.Result) error) (queryservice.ReservedState, error) {
	return queryservice.ReservedState{}, f.runStream(callback)
}

func (f *fakeStreamQueryService) MessageStream(_ context.Context, _ *querypb.Target, _ string, callback func(*sqltypes.Result) error) error {
	if f.tabletErr != nil {
		return f.tabletErr
	}
	results := sqltypes.MakeTestStreamingResults(sqltypes.MakeTestFields("id", "int64"), "1")
	if err := callback(results[0]); err != nil {
		return nil
	}
	f.batchErr = callback(results[1])
	return nil
}

func (f *fakeStreamQueryService) GetSchema(_ context.Context, _ *querypb.Target, _ querypb.SchemaTableType, _ []string, callback func(*querypb.GetSchemaResponse) error) error {
	if f.tabletErr != nil {
		return f.tabletErr
	}
	return callback(&querypb.GetSchemaResponse{})
}

func requireConvertedTabletError(t *testing.T, err error) {
	t.Helper()
	require.EqualError(t, err, "vttablet: rpc error: code = Aborted desc = tablet aborted")
	assert.Equal(t, vtrpcpb.Code_ABORTED, vterrors.Code(err))
}

// TestInternalTabletConn_GetSchemaCallbackErrors checks the same streaming
// contract for GetSchema's schema response callback.
func TestInternalTabletConn_GetSchemaCallbackErrors(t *testing.T) {
	qs := &fakeStreamQueryService{}
	itc := &internalTabletConn{tablet: &comboTablet{qsc: &fakeStreamController{qs: qs}}}
	getSchema := func(callbackErr error) error {
		return itc.GetSchema(t.Context(), nil, querypb.SchemaTableType_TABLES, nil, func(*querypb.GetSchemaResponse) error {
			return callbackErr
		})
	}

	require.NoError(t, getSchema(io.EOF))

	callbackErr := errors.New("caller callback error")
	assert.Same(t, callbackErr, getSchema(callbackErr))

	qs.tabletErr = vterrors.New(vtrpcpb.Code_ABORTED, "tablet aborted")
	requireConvertedTabletError(t, getSchema(nil))
}

// TestInternalTabletConn_MessageStreamBatchError checks that a failed batch
// stops the subscription and preserves the caller's error.
func TestInternalTabletConn_MessageStreamBatchError(t *testing.T) {
	qs := &fakeStreamQueryService{}
	itc := &internalTabletConn{tablet: &comboTablet{qsc: &fakeStreamController{qs: qs}}}
	batchErr := errors.New("message batch rejected")
	err := itc.MessageStream(t.Context(), nil, "msg", func(res *sqltypes.Result) error {
		if len(res.Fields) != 0 {
			return nil
		}
		return batchErr
	})
	assert.Same(t, io.EOF, qs.batchErr)
	assert.Same(t, batchErr, err)
}

// TestWrapStreamCallbackConcurrentFinish exercises cancellation racing with
// a callback that ends the stream. Either order should return a clean finish.
func TestWrapStreamCallbackConcurrentFinish(t *testing.T) {
	started := make(chan struct{})
	wrapped, finish := wrapStreamCallback(func(*sqltypes.Result) error {
		close(started)
		return io.EOF
	})
	var wg sync.WaitGroup
	wg.Go(func() {
		assert.Same(t, io.EOF, wrapped(&sqltypes.Result{}))
	})
	<-started
	err := finish(nil)
	wg.Wait()
	require.NoError(t, err)
}

// TestInternalTabletConn_StreamCallbackErrors checks that callback errors
// pass through unchanged, EOF ends the stream, and tablet errors are converted.
func TestInternalTabletConn_StreamCallbackErrors(t *testing.T) {
	ctx := t.Context()
	callbackSentinel := errors.New("caller callback error")
	tabletErr := vterrors.New(vtrpcpb.Code_ABORTED, "tablet aborted")

	methods := []struct {
		name string
		call func(itc *internalTabletConn, cb func(*sqltypes.Result) error) error
	}{
		{
			name: "StreamExecute",
			call: func(itc *internalTabletConn, cb func(*sqltypes.Result) error) error {
				return itc.StreamExecute(ctx, nil, nil, "SELECT 1", nil, 0, 0, nil, cb)
			},
		},
		{
			name: "BeginStreamExecute",
			call: func(itc *internalTabletConn, cb func(*sqltypes.Result) error) error {
				_, err := itc.BeginStreamExecute(ctx, nil, nil, nil, "SELECT 1", nil, 0, nil, cb)
				return err
			},
		},
		{
			name: "ReserveBeginStreamExecute",
			call: func(itc *internalTabletConn, cb func(*sqltypes.Result) error) error {
				_, err := itc.ReserveBeginStreamExecute(ctx, nil, nil, nil, nil, "SELECT 1", nil, nil, cb)
				return err
			},
		},
		{
			name: "ReserveStreamExecute",
			call: func(itc *internalTabletConn, cb func(*sqltypes.Result) error) error {
				_, err := itc.ReserveStreamExecute(ctx, nil, nil, nil, "SELECT 1", nil, 0, nil, cb)
				return err
			},
		},
		{
			name: "MessageStream",
			call: func(itc *internalTabletConn, cb func(*sqltypes.Result) error) error {
				return itc.MessageStream(ctx, nil, "msg", cb)
			},
		},
	}

	for _, m := range methods {
		t.Run(m.name+"/callback_io_EOF_returns_nil", func(t *testing.T) {
			itc := &internalTabletConn{
				tablet: &comboTablet{
					qsc: &fakeStreamController{qs: &fakeStreamQueryService{}},
				},
			}
			err := m.call(itc, func(*sqltypes.Result) error { return io.EOF })
			require.NoError(t, err)
		})

		t.Run(m.name+"/callback_error_returned_unwrapped", func(t *testing.T) {
			itc := &internalTabletConn{
				tablet: &comboTablet{
					qsc: &fakeStreamController{qs: &fakeStreamQueryService{}},
				},
			}
			err := m.call(itc, func(*sqltypes.Result) error { return callbackSentinel })
			assert.Same(t, callbackSentinel, err)
		})

		t.Run(m.name+"/tablet_error_converted_via_grpc", func(t *testing.T) {
			itc := &internalTabletConn{
				tablet: &comboTablet{
					qsc: &fakeStreamController{qs: &fakeStreamQueryService{tabletErr: tabletErr}},
				},
			}
			err := m.call(itc, func(*sqltypes.Result) error { return nil })
			requireConvertedTabletError(t, err)
		})
	}
}
