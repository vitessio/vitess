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
	"testing"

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

// beginStreamTestQueryService simulates an unreserved begin stream that
// sends rows and subsequently fails with an UNAVAILABLE error.
type beginStreamTestQueryService struct {
	QueryService
	beginStreamCalls int
}

func (f *beginStreamTestQueryService) BeginStreamExecute(
	ctx context.Context,
	session Session,
	target *querypb.Target,
	preQueries []string,
	query string,
	bindVars map[string]*querypb.BindVariable,
	reservedID int64,
	options *querypb.ExecuteOptions,
	callback func(*sqltypes.Result) error,
) (TransactionState, error) {
	f.beginStreamCalls++

	if err := callback(&sqltypes.Result{
		Rows: [][]sqltypes.Value{{}},
	}); err != nil {
		return TransactionState{}, err
	}

	return TransactionState{}, vterrors.New(
		vtrpcpb.Code_UNAVAILABLE,
		"stream connection lost",
	)
}

// reservedStreamTestQueryService simulates a reserved stream that sends rows
// and subsequently fails with an UNAVAILABLE error.
type reservedStreamTestQueryService struct {
	QueryService

	reserveStreamCalls      int
	reserveBeginStreamCalls int
}

func (f *reservedStreamTestQueryService) ReserveStreamExecute(
	ctx context.Context,
	session Session,
	target *querypb.Target,
	preQueries []string,
	sql string,
	bindVariables map[string]*querypb.BindVariable,
	transactionID int64,
	options *querypb.ExecuteOptions,
	callback func(*sqltypes.Result) error,
) (ReservedState, error) {
	f.reserveStreamCalls++

	if err := callback(&sqltypes.Result{
		Rows: [][]sqltypes.Value{{}},
	}); err != nil {
		return ReservedState{}, err
	}

	return ReservedState{}, vterrors.New(
		vtrpcpb.Code_UNAVAILABLE,
		"stream connection lost",
	)
}

func (f *reservedStreamTestQueryService) ReserveBeginStreamExecute(
	ctx context.Context,
	session Session,
	target *querypb.Target,
	preQueries []string,
	postBeginQueries []string,
	sql string,
	bindVariables map[string]*querypb.BindVariable,
	options *querypb.ExecuteOptions,
	callback func(*sqltypes.Result) error,
) (ReservedTransactionState, error) {
	f.reserveBeginStreamCalls++

	if err := callback(&sqltypes.Result{
		Rows: [][]sqltypes.Value{{}},
	}); err != nil {
		return ReservedTransactionState{}, err
	}

	return ReservedTransactionState{}, vterrors.New(
		vtrpcpb.Code_UNAVAILABLE,
		"stream connection lost",
	)
}

func TestReserveStreamExecuteDoesNotRetryAfterRowsDelivered(t *testing.T) {
	ctx := context.Background()
	fake := &reservedStreamTestQueryService{}

	wrapper := func(
		ctx context.Context,
		target *querypb.Target,
		conn QueryService,
		name string,
		opts WrapOpts,
		inner func(context.Context, *querypb.Target, QueryService) (bool, error),
	) error {
		canRetry, err := inner(ctx, target, conn)

		if canRetry {
			_, err = inner(ctx, target, conn)
		}

		require.False(t, canRetry, "must not retry after rows were delivered")
		return err
	}

	ws := Wrap(fake, wrapper)

	_, err := ws.ReserveStreamExecute(
		ctx,
		nil,
		nil,
		nil,
		"select 1",
		nil,
		0,
		nil,
		func(*sqltypes.Result) error {
			return nil
		},
	)

	require.Error(t, err)
	require.ErrorContains(t, err, "stream connection lost")
	require.Equal(t, 1, fake.reserveStreamCalls)
}

func TestReserveBeginStreamExecuteDoesNotRetryAfterRowsDelivered(t *testing.T) {
	ctx := context.Background()
	fake := &reservedStreamTestQueryService{}

	wrapper := func(
		ctx context.Context,
		target *querypb.Target,
		conn QueryService,
		name string,
		opts WrapOpts,
		inner func(context.Context, *querypb.Target, QueryService) (bool, error),
	) error {
		canRetry, err := inner(ctx, target, conn)

		if canRetry {
			_, err = inner(ctx, target, conn)
		}

		require.False(t, canRetry, "must not retry after rows were delivered")
		return err
	}

	ws := Wrap(fake, wrapper)

	_, err := ws.ReserveBeginStreamExecute(
		ctx,
		nil,
		nil,
		nil,
		nil,
		"select 1",
		nil,
		nil,
		func(*sqltypes.Result) error {
			return nil
		},
	)

	require.Error(t, err)
	require.ErrorContains(t, err, "stream connection lost")
	require.Equal(t, 1, fake.reserveBeginStreamCalls)
}

func TestBeginStreamExecuteDoesNotRetryAfterRowsDelivered(t *testing.T) {
	ctx := context.Background()
	fake := &beginStreamTestQueryService{}

	wrapper := func(
		ctx context.Context,
		target *querypb.Target,
		conn QueryService,
		name string,
		opts WrapOpts,
		inner func(context.Context, *querypb.Target, QueryService) (bool, error),
	) error {
		canRetry, err := inner(ctx, target, conn)

		if canRetry {
			_, err = inner(ctx, target, conn)
		}

		require.False(t, canRetry, "must not retry after rows were delivered")
		return err
	}

	ws := Wrap(fake, wrapper)

	_, err := ws.BeginStreamExecute(
		ctx,
		nil,
		nil,
		nil,
		"select 1",
		nil,
		0, // reservedID = 0: unreserved connection
		nil,
		func(*sqltypes.Result) error {
			return nil
		},
	)

	require.Error(t, err)
	require.ErrorContains(t, err, "stream connection lost")
	require.Equal(t, 1, fake.beginStreamCalls)
}
