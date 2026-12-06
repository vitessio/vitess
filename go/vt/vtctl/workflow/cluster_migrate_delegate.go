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

package workflow

import (
	"context"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/vtctl/workflow/clustermigrate"
	"vitess.io/vitess/go/vt/vttablet/tmclient"
)

func (s *Server) clusterMigrateService() *clustermigrate.Service {
	opts := []clustermigrate.Option{
		clustermigrate.WithConsoleLogger(s.Logger()),
		clustermigrate.WithStreamCreator(func(
			ctx context.Context,
			sourceTs *topo.Server,
			tmc tmclient.TabletManagerClient,
			ms *vtctldatapb.MaterializeSettings,
			req *tabletmanagerdatapb.CreateVReplicationWorkflowRequest,
		) error {
			if tmc == nil {
				tmc = s.tmc
			}
			mz := &materializer{
				ctx:          ctx,
				ts:           s.ts,
				sourceTs:     sourceTs,
				tmc:          tmc,
				ms:           ms,
				env:          s.env,
				workflowType: binlogdatapb.VReplicationWorkflowType_Migrate,
			}
			return mz.createWorkflowStreams(req)
		}),
		clustermigrate.WithTabletCleanup(clustermigrate.TabletCleanupHooks{
			DeleteVDiff: func(ctx context.Context, tmc tmclient.TabletManagerClient, tablet *topodatapb.Tablet, workflow string) {
				if tmc == nil {
					tmc = s.tmc
				}
				ws := *s
				ws.tmc = tmc
				ws.deleteWorkflowVDiffData(ctx, tablet, workflow)
			},
			OptimizeCopyState: func(tmc tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
				if tmc == nil {
					tmc = s.tmc
				}
				ws := *s
				ws.tmc = tmc
				ws.optimizeCopyStateTable(tablet)
			},
		}),
	}
	if s.options.clock != nil {
		opts = append(opts, clustermigrate.WithClock(s.options.clock))
	}
	if s.options.maxShardConcurrency > 0 {
		opts = append(opts, clustermigrate.WithMaxShardConcurrency(s.options.maxShardConcurrency))
	}
	opts = append(opts, s.options.clusterMigrateOpts...)
	return clustermigrate.NewService(s.env, s.ts, s.tmc, opts...)
}

// ClusterMigrateCreate creates a cross-cluster keyspace migration.
func (s *Server) ClusterMigrateCreate(ctx context.Context, req *vtctldatapb.ClusterMigrateCreateRequest) (*vtctldatapb.WorkflowStatusResponse, error) {
	return s.clusterMigrateService().Create(ctx, req)
}

// ClusterMigrateSwitchTraffic switches read and/or write traffic forward from
// the source cluster to the target cluster.
func (s *Server) ClusterMigrateSwitchTraffic(ctx context.Context, req *vtctldatapb.ClusterMigrateSwitchTrafficRequest) (*vtctldatapb.ClusterMigrateSwitchTrafficResponse, error) {
	return s.clusterMigrateService().SwitchTraffic(ctx, req)
}

// ClusterMigrateReverseTraffic switches read and/or write traffic backward from
// the target cluster to the source cluster.
func (s *Server) ClusterMigrateReverseTraffic(ctx context.Context, req *vtctldatapb.ClusterMigrateSwitchTrafficRequest) (*vtctldatapb.ClusterMigrateSwitchTrafficResponse, error) {
	return s.clusterMigrateService().ReverseTraffic(ctx, req)
}

// ClusterMigrateComplete finalizes a switched cross-cluster migration.
func (s *Server) ClusterMigrateComplete(ctx context.Context, req *vtctldatapb.ClusterMigrateCompleteRequest) (*vtctldatapb.ClusterMigrateCompleteResponse, error) {
	return s.clusterMigrateService().Complete(ctx, req)
}

// ClusterMigrateCancel cancels an unswitched cross-cluster migration.
func (s *Server) ClusterMigrateCancel(ctx context.Context, req *vtctldatapb.ClusterMigrateCancelRequest) (*vtctldatapb.ClusterMigrateCancelResponse, error) {
	return s.clusterMigrateService().Cancel(ctx, req)
}

// ClusterMigrateStatus returns the current routing and VReplication status of a
// cross-cluster migration.
func (s *Server) ClusterMigrateStatus(ctx context.Context, req *vtctldatapb.ClusterMigrateStatusRequest) (*vtctldatapb.ClusterMigrateStatusResponse, error) {
	return s.clusterMigrateService().Status(ctx, req)
}
