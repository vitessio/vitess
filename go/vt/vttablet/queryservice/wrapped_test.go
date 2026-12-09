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

package queryservice

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/sqltypes"
	querypb "vitess.io/vitess/go/vt/proto/query"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vterrors"
)

func TestWrapInVT15001(t *testing.T) {
	type args struct {
		err  error
		inTx bool
	}
	tests := []struct {
		name      string
		args      args
		wantErr   bool
		want15001 bool
	}{
		{name: "no_error", args: args{err: nil, inTx: true}},
		{name: "error_no_wrap", args: args{err: vterrors.New(vtrpcpb.Code_CANCELED, "canceled"), inTx: true}, wantErr: true},
		{name: "error_wrap_connect_refused", args: args{err: vterrors.New(vtrpcpb.Code_UNAVAILABLE, vterrors.ConnectionRefused), inTx: true}, wantErr: true, want15001: true},
		{name: "error_wrap_wrong_tablet", args: args{err: vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, vterrors.WrongTablet), inTx: true}, wantErr: true, want15001: true},
		{name: "error_wrap_not_serving", args: args{err: vterrors.New(vtrpcpb.Code_CLUSTER_EVENT, vterrors.NotServing), inTx: true}, wantErr: true, want15001: true},
		{name: "error_wrap_shutting_down", args: args{err: vterrors.New(vtrpcpb.Code_CLUSTER_EVENT, vterrors.ShuttingDown), inTx: true}, wantErr: true, want15001: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := wrapFatalTxErrorInVTError(tt.args.err, tt.args.inTx, vterrors.VT15001)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			if tt.want15001 {
				require.ErrorContains(t, err, "VT15001")
			}
		})
	}
}

// openingService fails every query after leaving the transaction and
// reserved connection of its IDs open, as a tablet does when a query fails
// after its begin or reserve.
type openingService struct {
	QueryService
	transactionID, reservedID int64
}

var errQuery = vterrors.New(vtrpcpb.Code_FAILED_PRECONDITION, "query failed")

func (s *openingService) Execute(context.Context, Session, *querypb.Target, string, map[string]*querypb.BindVariable, int64, int64, *querypb.ExecuteOptions) (*sqltypes.Result, error) {
	return nil, errQuery
}

func (s *openingService) BeginExecute(context.Context, Session, *querypb.Target, []string, string, map[string]*querypb.BindVariable, int64, *querypb.ExecuteOptions) (TransactionState, *sqltypes.Result, error) {
	return TransactionState{TransactionID: s.transactionID}, nil, errQuery
}

func (s *openingService) BeginStreamExecute(context.Context, Session, *querypb.Target, []string, string, map[string]*querypb.BindVariable, int64, *querypb.ExecuteOptions, func(*sqltypes.Result) error) (TransactionState, error) {
	return TransactionState{TransactionID: s.transactionID}, errQuery
}

func (s *openingService) ReserveBeginExecute(context.Context, Session, *querypb.Target, []string, []string, string, map[string]*querypb.BindVariable, *querypb.ExecuteOptions) (ReservedTransactionState, *sqltypes.Result, error) {
	return ReservedTransactionState{TransactionID: s.transactionID, ReservedID: s.reservedID}, nil, errQuery
}

func (s *openingService) ReserveBeginStreamExecute(context.Context, Session, *querypb.Target, []string, []string, string, map[string]*querypb.BindVariable, *querypb.ExecuteOptions, func(*sqltypes.Result) error) (ReservedTransactionState, error) {
	return ReservedTransactionState{TransactionID: s.transactionID, ReservedID: s.reservedID}, errQuery
}

func (s *openingService) ReserveExecute(context.Context, Session, *querypb.Target, []string, string, map[string]*querypb.BindVariable, int64, *querypb.ExecuteOptions) (ReservedState, *sqltypes.Result, error) {
	return ReservedState{ReservedID: s.reservedID}, nil, errQuery
}

func (s *openingService) ReserveStreamExecute(context.Context, Session, *querypb.Target, []string, string, map[string]*querypb.BindVariable, int64, *querypb.ExecuteOptions, func(*sqltypes.Result) error) (ReservedState, error) {
	return ReservedState{ReservedID: s.reservedID}, errQuery
}

// TestOpenedDedicatedConn checks what each method reports, after a failed
// call, about the transaction or reserved connection it left open.
func TestOpenedDedicatedConn(t *testing.T) {
	calls := map[string]func(ctx context.Context, qs QueryService){
		"Execute": func(ctx context.Context, qs QueryService) {
			_, _ = qs.Execute(ctx, nil, nil, "", nil, 0, 0, nil)
		},
		"BeginExecute": func(ctx context.Context, qs QueryService) {
			_, _, _ = qs.BeginExecute(ctx, nil, nil, nil, "", nil, 0, nil)
		},
		"BeginStreamExecute": func(ctx context.Context, qs QueryService) {
			_, _ = qs.BeginStreamExecute(ctx, nil, nil, nil, "", nil, 0, nil, nil)
		},
		"ReserveBeginExecute": func(ctx context.Context, qs QueryService) {
			_, _, _ = qs.ReserveBeginExecute(ctx, nil, nil, nil, nil, "", nil, nil)
		},
		"ReserveBeginStreamExecute": func(ctx context.Context, qs QueryService) {
			_, _ = qs.ReserveBeginStreamExecute(ctx, nil, nil, nil, nil, "", nil, nil, nil)
		},
		"ReserveExecute": func(ctx context.Context, qs QueryService) {
			_, _, _ = qs.ReserveExecute(ctx, nil, nil, nil, "", nil, 0, nil)
		},
		"ReserveStreamExecute": func(ctx context.Context, qs QueryService) {
			_, _ = qs.ReserveStreamExecute(ctx, nil, nil, nil, "", nil, 0, nil, nil)
		},
	}
	testcases := []struct {
		method                    string
		transactionID, reservedID int64
		// want is nil when the method doesn't report it.
		want *bool
	}{
		{method: "Execute", transactionID: 1, reservedID: 1},
		{method: "BeginExecute", want: new(false)},
		{method: "BeginExecute", transactionID: 1, want: new(true)},
		{method: "BeginStreamExecute", want: new(false)},
		{method: "BeginStreamExecute", transactionID: 1, want: new(true)},
		{method: "ReserveBeginExecute", want: new(false)},
		{method: "ReserveBeginExecute", transactionID: 1, want: new(true)},
		{method: "ReserveBeginExecute", reservedID: 1, want: new(true)},
		{method: "ReserveBeginStreamExecute", want: new(false)},
		{method: "ReserveBeginStreamExecute", transactionID: 1, want: new(true)},
		{method: "ReserveBeginStreamExecute", reservedID: 1, want: new(true)},
		{method: "ReserveExecute", want: new(false)},
		{method: "ReserveExecute", reservedID: 1, want: new(true)},
		{method: "ReserveStreamExecute", want: new(false)},
		{method: "ReserveStreamExecute", reservedID: 1, want: new(true)},
	}
	for _, tc := range testcases {
		name := fmt.Sprintf("%s transaction %d reserved %d", tc.method, tc.transactionID, tc.reservedID)
		t.Run(name, func(t *testing.T) {
			impl := &openingService{transactionID: tc.transactionID, reservedID: tc.reservedID}
			var got *bool
			qs := Wrap(impl, func(ctx context.Context, target *querypb.Target, conn QueryService, name string, opts WrapOpts, inner func(context.Context, *querypb.Target, QueryService) (bool, error)) error {
				_, err := inner(ctx, target, conn)
				if opts.OpenedDedicatedConn != nil {
					got = new(opts.OpenedDedicatedConn())
				}
				return err
			})
			calls[tc.method](t.Context(), qs)
			assert.Equal(t, tc.want, got)
		})
	}
}
