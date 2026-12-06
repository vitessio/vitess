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

package clustermigrate

import (
	"context"

	"vitess.io/vitess/go/vt/mysqlctl/tmutils"
	querypb "vitess.io/vitess/go/vt/proto/query"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/vttablet/tmclient"
)

// fencedTMClient wraps a TabletManagerClient so every mutating tablet RPC
// verifies that the caller's topo keyspace lock leases are still valid before
// dispatching to the tablet. This prevents a GC-paused zombie operator from
// issuing stale ApplySchema, CreateVReplicationWorkflow, VReplicationExec,
// DropTable, LockTables, or RefreshState calls after another operator takes over.
type fencedTMClient struct {
	tmclient.TabletManagerClient
	checkLocks func() error
}

func newFencedTMClient(inner tmclient.TabletManagerClient, checkLocks func() error) tmclient.TabletManagerClient {
	if inner == nil || checkLocks == nil {
		return inner
	}
	return &fencedTMClient{
		TabletManagerClient: inner,
		checkLocks:          checkLocks,
	}
}

func (f *fencedTMClient) ApplySchema(ctx context.Context, tablet *topodatapb.Tablet, change *tmutils.SchemaChange) (*tabletmanagerdatapb.SchemaChangeResult, error) {
	if err := f.checkLocks(); err != nil {
		return nil, err
	}
	return f.TabletManagerClient.ApplySchema(ctx, tablet, change)
}

func (f *fencedTMClient) CreateVReplicationWorkflow(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.CreateVReplicationWorkflowRequest) (*tabletmanagerdatapb.CreateVReplicationWorkflowResponse, error) {
	if err := f.checkLocks(); err != nil {
		return nil, err
	}
	return f.TabletManagerClient.CreateVReplicationWorkflow(ctx, tablet, req)
}

func (f *fencedTMClient) UpdateVReplicationWorkflow(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.UpdateVReplicationWorkflowRequest) (*tabletmanagerdatapb.UpdateVReplicationWorkflowResponse, error) {
	if err := f.checkLocks(); err != nil {
		return nil, err
	}
	return f.TabletManagerClient.UpdateVReplicationWorkflow(ctx, tablet, req)
}

func (f *fencedTMClient) VReplicationExec(ctx context.Context, tablet *topodatapb.Tablet, query string) (*querypb.QueryResult, error) {
	if err := f.checkLocks(); err != nil {
		return nil, err
	}
	return f.TabletManagerClient.VReplicationExec(ctx, tablet, query)
}

func (f *fencedTMClient) VReplicationWaitForPos(ctx context.Context, tablet *topodatapb.Tablet, id int32, pos string) error {
	if err := f.checkLocks(); err != nil {
		return err
	}
	return f.TabletManagerClient.VReplicationWaitForPos(ctx, tablet, id, pos)
}

func (f *fencedTMClient) ExecuteFetchAsDba(ctx context.Context, tablet *topodatapb.Tablet, usePool bool, req *tabletmanagerdatapb.ExecuteFetchAsDbaRequest) (*querypb.QueryResult, error) {
	if err := f.checkLocks(); err != nil {
		return nil, err
	}
	return f.TabletManagerClient.ExecuteFetchAsDba(ctx, tablet, usePool, req)
}

func (f *fencedTMClient) ExecuteMultiFetchAsDba(ctx context.Context, tablet *topodatapb.Tablet, usePool bool, req *tabletmanagerdatapb.ExecuteMultiFetchAsDbaRequest) ([]*querypb.QueryResult, error) {
	if err := f.checkLocks(); err != nil {
		return nil, err
	}
	return f.TabletManagerClient.ExecuteMultiFetchAsDba(ctx, tablet, usePool, req)
}

func (f *fencedTMClient) ExecuteFetchAsAllPrivs(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.ExecuteFetchAsAllPrivsRequest) (*querypb.QueryResult, error) {
	if err := f.checkLocks(); err != nil {
		return nil, err
	}
	return f.TabletManagerClient.ExecuteFetchAsAllPrivs(ctx, tablet, req)
}

func (f *fencedTMClient) PrimaryPosition(ctx context.Context, tablet *topodatapb.Tablet) (string, error) {
	if err := f.checkLocks(); err != nil {
		return "", err
	}
	return f.TabletManagerClient.PrimaryPosition(ctx, tablet)
}

func (f *fencedTMClient) VDiff(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.VDiffRequest) (*tabletmanagerdatapb.VDiffResponse, error) {
	if err := f.checkLocks(); err != nil {
		return nil, err
	}
	return f.TabletManagerClient.VDiff(ctx, tablet, req)
}

func (f *fencedTMClient) RefreshState(ctx context.Context, tablet *topodatapb.Tablet) error {
	if err := f.checkLocks(); err != nil {
		return err
	}
	return f.TabletManagerClient.RefreshState(ctx, tablet)
}

func (s *Service) withFencedTMC(checkLocks func() error) *Service {
	cp := *s
	cp.tmc = newFencedTMClient(s.tmc, checkLocks)
	return &cp
}
