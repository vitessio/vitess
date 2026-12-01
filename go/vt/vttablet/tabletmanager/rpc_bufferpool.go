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

package tabletmanager

import (
	"context"

	"vitess.io/vitess/go/vt/vterrors"

	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

// These are stubs that later changes replace with the buffer pool warm-up.

// LoadBufferPoolPagesFromPrimary warms the buffer pool from the primary's page list.
func (tm *TabletManager) LoadBufferPoolPagesFromPrimary(
	ctx context.Context,
	req *tabletmanagerdatapb.LoadBufferPoolPagesFromPrimaryRequest,
) (*tabletmanagerdatapb.LoadBufferPoolPagesFromPrimaryResponse, error) {
	return nil, vterrors.Errorf(
		vtrpcpb.Code_UNIMPLEMENTED, "LoadBufferPoolPagesFromPrimary is not implemented",
	)
}

// RestartWithBufferPoolPrewarm restarts mysqld and reloads the buffer pool it had.
func (tm *TabletManager) RestartWithBufferPoolPrewarm(
	ctx context.Context,
	req *tabletmanagerdatapb.RestartWithBufferPoolPrewarmRequest,
) (*tabletmanagerdatapb.RestartWithBufferPoolPrewarmResponse, error) {
	return nil, vterrors.Errorf(
		vtrpcpb.Code_UNIMPLEMENTED, "RestartWithBufferPoolPrewarm is not implemented",
	)
}

// SendBufferPoolPages streams the buffer pool page list.
func (tm *TabletManager) SendBufferPoolPages(
	ctx context.Context,
	req *tabletmanagerdatapb.SendBufferPoolPagesRequest,
	send func(*tabletmanagerdatapb.SendBufferPoolPagesResponse) error,
) error {
	return vterrors.Errorf(vtrpcpb.Code_UNIMPLEMENTED, "SendBufferPoolPages is not implemented")
}

// GetBufferPoolPageLoadStatus reports the progress of the buffer pool warm-up.
func (tm *TabletManager) GetBufferPoolPageLoadStatus(
	ctx context.Context,
	req *tabletmanagerdatapb.GetBufferPoolPageLoadStatusRequest,
) (*tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse, error) {
	return nil, vterrors.Errorf(
		vtrpcpb.Code_UNIMPLEMENTED, "GetBufferPoolPageLoadStatus is not implemented",
	)
}
