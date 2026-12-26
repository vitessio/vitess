/*
Copyright 2020 The Vitess Authors.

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

package grpcvtctldserver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"path"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/spf13/pflag"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	_flag "vitess.io/vitess/go/internal/flag"
	"vitess.io/vitess/go/vt/vtctl/reparentutil"
	"vitess.io/vitess/go/vt/vtctl/reparentutil/policy"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/protoutil"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/test/utils"
	"vitess.io/vitess/go/vt/callerid"
	"vitess.io/vitess/go/vt/grpccommon"
	hk "vitess.io/vitess/go/vt/hook"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/mysqlctl/backupstorage"
	"vitess.io/vitess/go/vt/mysqlctl/tmutils"
	"vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/proto/vttime"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/topotools/events"
	"vitess.io/vitess/go/vt/vtctl/grpcvtctldserver/testutil"
	"vitess.io/vitess/go/vt/vtctl/localvtctldclient"
	"vitess.io/vitess/go/vt/vtctl/schematools"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tmclient"
	"vitess.io/vitess/go/vt/vttablet/tmclienttest"

	logutilpb "vitess.io/vitess/go/vt/proto/logutil"
	mysqlctlpb "vitess.io/vitess/go/vt/proto/mysqlctl"
	querypb "vitess.io/vitess/go/vt/proto/query"
	"vitess.io/vitess/go/vt/proto/querythrottler"
	replicationdatapb "vitess.io/vitess/go/vt/proto/replicationdata"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
	vtctlservicepb "vitess.io/vitess/go/vt/proto/vtctlservice"
)

func init() {
	backupstorage.BackupStorageImplementation = testutil.BackupStorageImplementation

	// For tests that don't actually care about mocking the tmclient (i.e. they
	// call NewVtctldServer to initialize the unit under test), this needs to be
	// set.
	//
	// Tests that do care about the tmclient should use
	// testutil.NewVtctldServerWithTabletManagerClient to initialize their
	// VtctldServer.
	tmclienttest.SetProtocol("go.vt.vtctl.grpcvtctldserver", "grpcvtctldserver.test")
	tmclient.RegisterTabletManagerClientFactory("grpcvtctldserver.test", func() tmclient.TabletManagerClient {
		return nil
	})
}

func TestPanicHandler(t *testing.T) {
	t.Parallel()

	defer func() {
		err := recover()
		assert.Nil(t, err, "bad request should catch panic")
	}()

	vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, nil, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
		return NewVtctldServer(vtenv.NewTestEnv(), ts)
	})

	_, err := vtctld.AddCellInfo(t.Context(), nil)
	assert.Error(t, err)
}

func TestAddCellInfo(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	tests := []struct {
		name      string
		ts        *topo.Server
		req       *vtctldatapb.AddCellInfoRequest
		shouldErr bool
	}{
		{
			ts: memorytopo.NewServer(ctx, "zone1"),
			req: &vtctldatapb.AddCellInfoRequest{
				Name: "zone2",
				CellInfo: &topodatapb.CellInfo{
					ServerAddress: ":2222",
					Root:          "/zone2",
				},
			},
		},
		{
			name: "cell already exists",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			req: &vtctldatapb.AddCellInfoRequest{
				Name: "zone1",
				CellInfo: &topodatapb.CellInfo{
					ServerAddress: ":1111",
					Root:          "/zone1",
				},
			},
			shouldErr: true,
		},
		{
			name: "no cell root",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			req: &vtctldatapb.AddCellInfoRequest{
				Name: "zone2",
				CellInfo: &topodatapb.CellInfo{
					ServerAddress: ":2222",
				},
			},
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, tt.ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			_, err := vtctld.AddCellInfo(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			ci, err := tt.ts.GetCellInfo(ctx, tt.req.Name, true)
			require.NoError(t, err, "failed to read new cell %s from topo", tt.req.Name)
			utils.MustMatch(t, tt.req.CellInfo, ci)
		})
	}
}

func TestAddCellsAlias(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	tests := []struct {
		name      string
		ts        *topo.Server
		setup     func(ts *topo.Server) error
		req       *vtctldatapb.AddCellsAliasRequest
		shouldErr bool
	}{
		{
			ts: memorytopo.NewServer(ctx, "zone1", "zone2", "zone3"),
			req: &vtctldatapb.AddCellsAliasRequest{
				Name:  "zone",
				Cells: []string{"zone1", "zone2", "zone3"},
			},
		},
		{
			name: "alias exists",
			ts:   memorytopo.NewServer(ctx, "zone1", "zone2", "zone3"),
			setup: func(ts *topo.Server) error {
				return ts.CreateCellsAlias(ctx, "zone", &topodatapb.CellsAlias{
					Cells: []string{"zone1", "zone2"},
				})
			},
			req: &vtctldatapb.AddCellsAliasRequest{
				Name:  "zone",
				Cells: []string{"zone1", "zone2", "zone3"},
			},
			shouldErr: true,
		},
		{
			name: "alias overlaps",
			ts:   memorytopo.NewServer(ctx, "zone1", "zone2", "zone3"),
			setup: func(ts *topo.Server) error {
				return ts.CreateCellsAlias(t.Context(), "zone_a", &topodatapb.CellsAlias{
					Cells: []string{"zone1", "zone3"},
				})
			},
			req: &vtctldatapb.AddCellsAliasRequest{
				Name:  "zone_b",
				Cells: []string{"zone1", "zone2", "zone3"},
			},
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.setup != nil {
				err := tt.setup(tt.ts)
				require.NoError(t, err, "test setup failed")
			}

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, tt.ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			_, err := vtctld.AddCellsAlias(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			ca, err := tt.ts.GetCellsAlias(ctx, tt.req.Name, true)
			require.NoError(t, err, "failed to read new cells alias %s from topo", tt.req.Name)
			utils.MustMatch(t, &topodatapb.CellsAlias{Cells: tt.req.Cells}, ca)
		})
	}
}

func TestApplyRoutingRules(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	tests := []struct {
		name          string
		cells         []string
		req           *vtctldatapb.ApplyRoutingRulesRequest
		expectedRules *vschemapb.RoutingRules
		topoDown      bool
		shouldErr     bool
	}{
		{
			name:  "success",
			cells: []string{"zone1"},
			req: &vtctldatapb.ApplyRoutingRulesRequest{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{
							FromTable: "t1",
							ToTables:  []string{"t1", "t2"},
						},
					},
				},
			},
			expectedRules: &vschemapb.RoutingRules{
				Rules: []*vschemapb.RoutingRule{
					{
						FromTable: "t1",
						ToTables:  []string{"t1", "t2"},
					},
				},
			},
		},
		{
			name:  "rebuild failed (bad cell)",
			cells: []string{"zone1"},
			req: &vtctldatapb.ApplyRoutingRulesRequest{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{
							FromTable: "t1",
							ToTables:  []string{"t1", "t2"},
						},
					},
				},
				RebuildCells: []string{"zone1", "zone2"},
			},
			shouldErr: true,
		},
		{
			// this test case is exactly like the previous, but we don't fail
			// because we don't rebuild the vschema graph (which would fail the
			// way we've set up the test case with the bogus cell).
			name:  "rebuild skipped",
			cells: []string{"zone1"},
			req: &vtctldatapb.ApplyRoutingRulesRequest{
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{
						{
							FromTable: "t1",
							ToTables:  []string{"t1", "t2"},
						},
					},
				},
				SkipRebuild:  true,
				RebuildCells: []string{"zone1", "zone2"},
			},
			expectedRules: &vschemapb.RoutingRules{
				Rules: []*vschemapb.RoutingRule{
					{
						FromTable: "t1",
						ToTables:  []string{"t1", "t2"},
					},
				},
			},
			shouldErr: false,
		},
		{
			name:      "topo down",
			cells:     []string{"zone1"},
			req:       &vtctldatapb.ApplyRoutingRulesRequest{},
			topoDown:  true,
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ts, factory := memorytopo.NewServerAndFactory(ctx, tt.cells...)
			if tt.topoDown {
				factory.SetError(errors.New("topo down for testing"))
			}

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			_, err := vtctld.ApplyRoutingRules(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err, "ApplyRoutingRules(%+v) failed", tt.req)

			rr, err := ts.GetRoutingRules(ctx)
			require.NoError(t, err, "failed to get routing rules from topo to compare")
			utils.MustMatch(t, tt.expectedRules, rr)
		})
	}
}

func TestApplyVSchema(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		req       *vtctldatapb.ApplyVSchemaRequest
		exp       *vtctldatapb.ApplyVSchemaResponse
		shouldErr bool
		err       string
	}{
		{
			name: "normal",
			req: &vtctldatapb.ApplyVSchemaRequest{
				Keyspace: "testkeyspace",
				VSchema: &vschemapb.Keyspace{
					Sharded: false,
				},
			},
			exp: &vtctldatapb.ApplyVSchemaResponse{
				VSchema: &vschemapb.Keyspace{
					Sharded: false,
				},
			},
			shouldErr: false,
		}, {
			name: "skip rebuild",
			req: &vtctldatapb.ApplyVSchemaRequest{
				Keyspace: "testkeyspace",
				VSchema: &vschemapb.Keyspace{
					Sharded: false,
				},
				SkipRebuild: true,
			},
			exp: &vtctldatapb.ApplyVSchemaResponse{
				VSchema: &vschemapb.Keyspace{
					Sharded: false,
				},
			},
			shouldErr: false,
		}, {
			name: "both",
			req: &vtctldatapb.ApplyVSchemaRequest{
				Keyspace: "testkeyspace",
				VSchema: &vschemapb.Keyspace{
					Sharded: false,
				},
				Sql: "some vschema ddl here",
			},
			shouldErr: true,
		}, {
			name: "neither",
			req: &vtctldatapb.ApplyVSchemaRequest{
				Keyspace: "testkeyspace",
			},
			shouldErr: true,
		}, {
			name: "unknown params",
			req: &vtctldatapb.ApplyVSchemaRequest{
				Keyspace: "testkeyspacesharded",
				VSchema: &vschemapb.Keyspace{
					Sharded: true,
					Vindexes: map[string]*vschemapb.Vindex{
						"lookup1": {
							Type: "lookup",
							Params: map[string]string{
								"hello":   "world",
								"goodbye": "world",
							},
						},
					},
				},
				SkipRebuild: true,
			},
			exp: &vtctldatapb.ApplyVSchemaResponse{
				VSchema: &vschemapb.Keyspace{
					Sharded: true,
					Vindexes: map[string]*vschemapb.Vindex{
						"lookup1": {
							Type: "lookup",
							Params: map[string]string{
								"hello":   "world",
								"goodbye": "world",
							},
						},
					},
				},
				UnknownVindexParams: map[string]*vtctldatapb.ApplyVSchemaResponse_ParamList{
					"lookup1": {
						Params: []string{"goodbye", "hello"},
					},
				},
			},
			shouldErr: false,
		}, {
			name: "strict unknown params",
			req: &vtctldatapb.ApplyVSchemaRequest{
				Keyspace: "testkeyspacesharded",
				VSchema: &vschemapb.Keyspace{
					Sharded: true,
					Vindexes: map[string]*vschemapb.Vindex{
						"lookup1": {
							Type: "lookup",
							Params: map[string]string{
								"hello":   "world",
								"goodbye": "world",
							},
						},
					},
				},
				SkipRebuild: true,
				Strict:      true,
			},
			exp: &vtctldatapb.ApplyVSchemaResponse{
				VSchema: &vschemapb.Keyspace{
					Sharded: true,
					Vindexes: map[string]*vschemapb.Vindex{
						"lookup1": {
							Type: "lookup",
							Params: map[string]string{
								"hello":   "world",
								"goodbye": "world",
							},
						},
					},
				},
				UnknownVindexParams: map[string]*vtctldatapb.ApplyVSchemaResponse_ParamList{
					"lookup1": {
						Params: []string{"goodbye", "hello"},
					},
				},
			},
			shouldErr: true,
			err:       "unknown vindex params: lookup1 (goodbye, hello)",
		}, {
			name: "dry run",
			req: &vtctldatapb.ApplyVSchemaRequest{
				Keyspace: "testkeyspace",
				VSchema: &vschemapb.Keyspace{
					Sharded: false,
				},
				DryRun: true,
			},
			exp: &vtctldatapb.ApplyVSchemaResponse{
				VSchema: &vschemapb.Keyspace{
					Sharded: false,
				},
			},
			shouldErr: false,
		}, {
			name: "dry run with invalid params",
			req: &vtctldatapb.ApplyVSchemaRequest{
				Keyspace: "testkeyspacesharded",
				VSchema: &vschemapb.Keyspace{
					Sharded: true,
					Vindexes: map[string]*vschemapb.Vindex{
						"lookup1": {
							Type: "lookup_invalid",
						},
					},
				},
				DryRun: true,
			},
			exp:       &vtctldatapb.ApplyVSchemaResponse{},
			shouldErr: true,
		}, {
			name: "dry run with unknown params",
			req: &vtctldatapb.ApplyVSchemaRequest{
				Keyspace: "testkeyspacesharded",
				VSchema: &vschemapb.Keyspace{
					Sharded: true,
					Vindexes: map[string]*vschemapb.Vindex{
						"lookup1": {
							Type: "lookup",
							Params: map[string]string{
								"hello":   "world",
								"goodbye": "world",
							},
						},
					},
				},
				DryRun: true,
			},
			exp: &vtctldatapb.ApplyVSchemaResponse{
				VSchema: &vschemapb.Keyspace{
					Sharded: true,
					Vindexes: map[string]*vschemapb.Vindex{
						"lookup1": {
							Type: "lookup",
							Params: map[string]string{
								"hello":   "world",
								"goodbye": "world",
							},
						},
					},
				},
				UnknownVindexParams: map[string]*vtctldatapb.ApplyVSchemaResponse_ParamList{
					"lookup1": {
						Params: []string{"goodbye", "hello"},
					},
				},
			},
			shouldErr: false,
		}, {
			name: "strict dry run with unknown params",
			req: &vtctldatapb.ApplyVSchemaRequest{
				Keyspace: "testkeyspacesharded",
				VSchema: &vschemapb.Keyspace{
					Sharded: true,
					Vindexes: map[string]*vschemapb.Vindex{
						"lookup1": {
							Type: "lookup",
							Params: map[string]string{
								"hello":   "world",
								"goodbye": "world",
							},
						},
					},
				},
				DryRun: true,
				Strict: true,
			},
			exp: &vtctldatapb.ApplyVSchemaResponse{
				VSchema: &vschemapb.Keyspace{
					Sharded: true,
					Vindexes: map[string]*vschemapb.Vindex{
						"lookup1": {
							Type: "lookup",
							Params: map[string]string{
								"hello":   "world",
								"goodbye": "world",
							},
						},
					},
				},
				UnknownVindexParams: map[string]*vtctldatapb.ApplyVSchemaResponse_ParamList{
					"lookup1": {
						Params: []string{"goodbye", "hello"},
					},
				},
			},
			shouldErr: true,
			err:       "unknown vindex params: lookup1 (goodbye, hello)",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			ts := memorytopo.NewServer(ctx, "zone1")
			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})

			testutil.AddKeyspace(ctx, t, ts, &vtctldatapb.Keyspace{
				Name: tt.req.Keyspace,
				Keyspace: &topodatapb.Keyspace{
					KeyspaceType: topodatapb.KeyspaceType_NORMAL,
				},
			})

			origVSchema := &topo.KeyspaceVSchemaInfo{
				Name: tt.req.Keyspace,
				Keyspace: &vschemapb.Keyspace{
					Sharded: true,
					Vindexes: map[string]*vschemapb.Vindex{
						"v1": {
							Type: "hash",
						},
					},
				},
			}
			err := ts.SaveVSchema(ctx, origVSchema)
			require.NoError(t, err)

			origSrvVSchema := &vschemapb.SrvVSchema{
				Keyspaces: map[string]*vschemapb.Keyspace{
					"testkeyspace": {
						Sharded: true,
						Vindexes: map[string]*vschemapb.Vindex{
							"v1": {
								Type: "hash",
							},
						},
					},
				},
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{},
				},
			}
			err = ts.UpdateSrvVSchema(ctx, "zone1", origSrvVSchema)
			require.NoError(t, err)

			res, err := vtctld.ApplyVSchema(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				if tt.err != "" {
					require.ErrorContains(t, err, tt.err)
				}
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, tt.exp, res)

			if tt.req.DryRun {
				actual, err := ts.GetVSchema(ctx, tt.req.Keyspace)
				require.NoError(t, err)
				utils.MustMatch(t, origVSchema, actual)
			}

			finalSrvVSchema, err := ts.GetSrvVSchema(ctx, "zone1")
			require.NoError(t, err)

			if tt.req.SkipRebuild || tt.req.DryRun {
				utils.MustMatch(t, origSrvVSchema, finalSrvVSchema)
			} else {
				changedSrvVSchema := &vschemapb.SrvVSchema{
					Keyspaces: map[string]*vschemapb.Keyspace{
						"testkeyspace": {
							Sharded: false,
						},
					},
					MirrorRules: &vschemapb.MirrorRules{
						Rules: []*vschemapb.MirrorRule{},
					},
					RoutingRules: &vschemapb.RoutingRules{
						Rules: []*vschemapb.RoutingRule{},
					},
					ShardRoutingRules: &vschemapb.ShardRoutingRules{
						Rules: []*vschemapb.ShardRoutingRule{},
					},
				}
				utils.MustMatch(t, changedSrvVSchema, finalSrvVSchema)
			}
		})
	}
}

// TestBackup verifies tablet selection and forwarding of progress, terminal
// outcome metadata, and stream errors for a single-tablet backup.
func TestBackup(t *testing.T) {
	ctx := t.Context()
	includeBinlogsTMC := &testutil.TabletManagerClient{
		Backups: map[string]struct {
			Events        []*logutilpb.Event
			EventInterval time.Duration
			EventJitter   time.Duration
			ErrorAfter    time.Duration
			Manifest      string
			Status        tabletmanagerdatapb.BackupResponse_Status
		}{
			"zone1-0000000100": {
				Events: []*logutilpb.Event{{}, {}, {}},
			},
		},
	}
	tests := []struct {
		name      string
		ts        *topo.Server
		tmc       tmclient.TabletManagerClient
		tablet    *topodatapb.Tablet
		req       *vtctldatapb.BackupRequest
		shouldErr bool
		assertion func(t *testing.T, responses []*vtctldatapb.BackupResponse, err error)
	}{
		{
			name: "ok",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc: &testutil.TabletManagerClient{
				Backups: map[string]struct {
					Events        []*logutilpb.Event
					EventInterval time.Duration
					EventJitter   time.Duration
					ErrorAfter    time.Duration
					Manifest      string
					Status        tabletmanagerdatapb.BackupResponse_Status
				}{
					"zone1-0000000100": {
						Events: []*logutilpb.Event{{}, {}, {}},
					},
				},
				SetReplicationSourceResults: map[string]error{
					"zone1-0000000100": nil,
				},
			},
			tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				Type:     topodatapb.TabletType_REPLICA,
				Keyspace: "ks",
				Shard:    "-",
			},
			req: &vtctldatapb.BackupRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			assertion: func(t *testing.T, responses []*vtctldatapb.BackupResponse, err error) {
				require.ErrorIs(t, err, io.EOF, "expected Recv loop to end with io.EOF")
				assert.Len(t, responses, 3, "expected 3 messages from backupclient stream")
			},
		},
		{
			name: "include binlogs",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc:  includeBinlogsTMC,
			tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				Type:     topodatapb.TabletType_REPLICA,
				Keyspace: "ks",
				Shard:    "-",
			},
			req: &vtctldatapb.BackupRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				IncludeBinlogs: true,
			},
			assertion: func(t *testing.T, responses []*vtctldatapb.BackupResponse, err error) {
				require.ErrorIs(t, err, io.EOF, "expected Recv loop to end with io.EOF")
				assert.Len(t, responses, 3, "expected 3 messages from backupclient stream")
				assert.True(t, includeBinlogsTMC.BackupRequests["zone1-0000000100"].GetIncludeBinlogs())
				assert.False(t, includeBinlogsTMC.BackupRequests["zone1-0000000100"].GetIncludeOutcome())
			},
		},
		{
			name: "forwards manifest and status",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc: &testutil.TabletManagerClient{
				Backups: map[string]struct {
					Events        []*logutilpb.Event
					EventInterval time.Duration
					EventJitter   time.Duration
					ErrorAfter    time.Duration
					Manifest      string
					Status        tabletmanagerdatapb.BackupResponse_Status
				}{
					"zone1-0000000100": {
						Events:   []*logutilpb.Event{{}, {}},
						Manifest: `{"BackupName":"test-backup"}`,
						Status:   tabletmanagerdatapb.BackupResponse_USABLE,
					},
				},
				SetReplicationSourceResults: map[string]error{
					"zone1-0000000100": nil,
				},
			},
			tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				Type:     topodatapb.TabletType_REPLICA,
				Keyspace: "ks",
				Shard:    "-",
			},
			req: &vtctldatapb.BackupRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				IncludeOutcome: true,
			},
			assertion: func(t *testing.T, responses []*vtctldatapb.BackupResponse, err error) {
				require.ErrorIs(t, err, io.EOF, "expected Recv loop to end with io.EOF")
				require.Len(t, responses, 3, "expected 2 log events + 1 terminal message")
				term := responses[len(responses)-1]
				assert.Equal(t, `{"BackupName":"test-backup"}`, term.Manifest)
				assert.Equal(t, "zone1-0000000100", term.BackupName)
				assert.Equal(t, tabletmanagerdatapb.BackupResponse_USABLE, term.Status)
			},
		},
		{
			name: "cannot backup primary",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc: &testutil.TabletManagerClient{
				Backups: map[string]struct {
					Events        []*logutilpb.Event
					EventInterval time.Duration
					EventJitter   time.Duration
					ErrorAfter    time.Duration
					Manifest      string
					Status        tabletmanagerdatapb.BackupResponse_Status
				}{
					"zone1-0000000100": {
						Events: []*logutilpb.Event{{}, {}, {}},
					},
				},
			},
			tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				Type:     topodatapb.TabletType_PRIMARY,
				Keyspace: "ks",
				Shard:    "-",
			},
			req: &vtctldatapb.BackupRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			assertion: func(t *testing.T, responses []*vtctldatapb.BackupResponse, err error) {
				require.NotErrorIs(t, err, io.EOF, "expected backupclient stream to close with non-EOF")
				assert.Empty(t, responses, "expected no backupclient messages")
			},
		},
		{
			name: "allow-primary",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc: &testutil.TabletManagerClient{
				Backups: map[string]struct {
					Events        []*logutilpb.Event
					EventInterval time.Duration
					EventJitter   time.Duration
					ErrorAfter    time.Duration
					Manifest      string
					Status        tabletmanagerdatapb.BackupResponse_Status
				}{
					"zone1-0000000100": {
						Events: []*logutilpb.Event{{}, {}, {}},
					},
				},
			},
			tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				Type:     topodatapb.TabletType_PRIMARY,
				Keyspace: "ks",
				Shard:    "-",
			},
			req: &vtctldatapb.BackupRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				AllowPrimary: true,
			},
			assertion: func(t *testing.T, responses []*vtctldatapb.BackupResponse, err error) {
				require.ErrorIs(t, err, io.EOF, "expected Recv loop to end with io.EOF")
				assert.Len(t, responses, 3, "expected 3 messages from backupclient stream")
			},
		},
		{
			name: "no tablet",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc: &testutil.TabletManagerClient{
				Backups: map[string]struct {
					Events        []*logutilpb.Event
					EventInterval time.Duration
					EventJitter   time.Duration
					ErrorAfter    time.Duration
					Manifest      string
					Status        tabletmanagerdatapb.BackupResponse_Status
				}{
					"zone1-0000000100": {
						Events: []*logutilpb.Event{{}, {}, {}},
					},
				},
			},
			tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				Type:     topodatapb.TabletType_REPLICA,
				Keyspace: "ks",
				Shard:    "-",
			},
			req: &vtctldatapb.BackupRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  404,
				},
			},
			assertion: func(t *testing.T, responses []*vtctldatapb.BackupResponse, err error) {
				require.NotErrorIs(t, err, io.EOF, "expected backupclient stream to close with non-EOF")
				assert.Empty(t, responses, "expected no backupclient messages")
			},
		},
		{
			name: "midstream error",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc: &testutil.TabletManagerClient{
				Backups: map[string]struct {
					Events        []*logutilpb.Event
					EventInterval time.Duration
					EventJitter   time.Duration
					ErrorAfter    time.Duration
					Manifest      string
					Status        tabletmanagerdatapb.BackupResponse_Status
				}{
					"zone1-0000000100": {
						Events:        []*logutilpb.Event{{}, {}, {}},
						EventInterval: 100 * time.Millisecond,
						ErrorAfter:    20 * time.Millisecond,
					},
				},
			},
			tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				Type:     topodatapb.TabletType_REPLICA,
				Keyspace: "ks",
				Shard:    "-",
			},
			req: &vtctldatapb.BackupRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			assertion: func(t *testing.T, responses []*vtctldatapb.BackupResponse, err error) {
				require.NotErrorIs(t, err, io.EOF, "expected Recv loop to end with error other than io.EOF")
				assert.Less(t, len(responses), 3, "expected fewer than 3 messages from backupclient stream")
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.tablet != nil {
				testutil.AddTablet(ctx, t, tt.ts, tt.tablet, nil)
			}
			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, tt.ts, tt.tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			client := localvtctldclient.New(vtctld)
			stream, err := client.Backup(ctx, tt.req)
			if tt.shouldErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			responses, err := func() (responses []*vtctldatapb.BackupResponse, err error) {
				for {
					resp, err := stream.Recv()
					if err != nil {
						return responses, err
					}

					responses = append(responses, resp)
				}
			}()

			if tt.assertion != nil {
				func() {
					t.Helper()
					tt.assertion(t, responses, err)
				}()
			}
		})
	}
}

// failingBackupSendStream counts Send calls and fails every one of them.
type failingBackupSendStream struct {
	sent int
}

// Send implements the backupTablet stream interface for failingBackupSendStream.
func (s *failingBackupSendStream) Send(*vtctldatapb.BackupResponse) error {
	s.sent++
	return errors.New("grpc: message larger than max")
}

// TestBackupTabletSendFailure verifies that a failed Send is logged without the
// manifest and does not stop backupTablet from draining the tablet stream.
func TestBackupTabletSendFailure(t *testing.T) {
	var logBuf bytes.Buffer
	oldLogger := log.SwapLogger(slog.New(slog.NewTextHandler(&logBuf, nil)))
	defer log.SwapLogger(oldLogger)

	ctx := t.Context()
	tmc := &testutil.TabletManagerClient{
		Backups: map[string]struct {
			Events        []*logutilpb.Event
			EventInterval time.Duration
			EventJitter   time.Duration
			ErrorAfter    time.Duration
			Manifest      string
			Status        tabletmanagerdatapb.BackupResponse_Status
		}{
			"zone1-0000000100": {
				Events:   []*logutilpb.Event{{Value: "progress-event"}},
				Manifest: `{"BackupName":"secret-manifest-body"}`,
				Status:   tabletmanagerdatapb.BackupResponse_USABLE,
			},
		},
	}
	tablet := &topodatapb.Tablet{
		Alias: &topodatapb.TabletAlias{
			Cell: "zone1",
			Uid:  100,
		},
		Type:     topodatapb.TabletType_REPLICA,
		Keyspace: "ks",
		Shard:    "-",
	}
	s := NewTestVtctldServer(memorytopo.NewServer(ctx, "zone1"), tmc)
	stream := &failingBackupSendStream{}

	err := s.backupTablet(ctx, tablet, &vtctldatapb.BackupRequest{IncludeOutcome: true}, stream)
	require.NoError(t, err, "a failed Send should be logged, not returned")
	assert.Equal(t, 2, stream.sent, "expected 1 log event + 1 terminal message")

	out := logBuf.String()
	// Each failed Send is logged with main's line: the response without its
	// MANIFEST, then the error.
	for _, want := range []*vtctldatapb.BackupResponse{
		{TabletAlias: tablet.Alias, Keyspace: "ks", Shard: "-", Event: &logutilpb.Event{Value: "progress-event"}},
		{TabletAlias: tablet.Alias, Keyspace: "ks", Shard: "-", Status: tabletmanagerdatapb.BackupResponse_USABLE, BackupName: "zone1-0000000100"},
	} {
		line := fmt.Sprintf("failed to send stream response %+v: %v", want, errors.New("grpc: message larger than max"))
		assert.Contains(t, out, "msg="+strconv.Quote(line))
	}
	assert.NotContains(t, out, "secret-manifest-body", "manifest must not be logged")
}

// recordingBackupSendStream records every response sent through it.
type recordingBackupSendStream struct {
	resps []*vtctldatapb.BackupResponse
}

// Send implements the backupTablet stream interface for recordingBackupSendStream.
func (s *recordingBackupSendStream) Send(resp *vtctldatapb.BackupResponse) error {
	s.resps = append(s.resps, resp)
	return nil
}

// TestBackupTabletManifestTooLarge verifies that a manifest which would push the
// forwarded message over --grpc-max-message-size is dropped, keeping the status.
func TestBackupTabletManifestTooLarge(t *testing.T) {
	setMaxMessageSize(t, 1024)

	ctx := t.Context()
	// The MANIFEST alone fits the limit, but the message carrying it does not.
	tmc := &testutil.TabletManagerClient{
		Backups: map[string]struct {
			Events        []*logutilpb.Event
			EventInterval time.Duration
			EventJitter   time.Duration
			ErrorAfter    time.Duration
			Manifest      string
			Status        tabletmanagerdatapb.BackupResponse_Status
		}{
			"zone1-0000000100": {
				Events:   []*logutilpb.Event{{}},
				Manifest: strings.Repeat("x", 1020),
				Status:   tabletmanagerdatapb.BackupResponse_USABLE,
			},
		},
	}
	tablet := &topodatapb.Tablet{
		Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
		Type:     topodatapb.TabletType_REPLICA,
		Keyspace: "ks",
		Shard:    "-",
	}
	s := NewTestVtctldServer(memorytopo.NewServer(ctx, "zone1"), tmc)
	stream := &recordingBackupSendStream{}

	require.NoError(t, s.backupTablet(ctx, tablet, &vtctldatapb.BackupRequest{IncludeOutcome: true}, stream))
	require.Len(t, stream.resps, 2, "expected 1 log event + 1 terminal message")
	term := stream.resps[1]
	assert.Equal(t, tabletmanagerdatapb.BackupResponse_USABLE, term.Status)
	assert.Empty(t, term.Manifest)
	assert.LessOrEqual(t, term.SizeVT(), grpccommon.MaxMessageSize())
	// The caller is told why the manifest is missing.
	require.NotNil(t, term.Event)
	assert.Equal(t, logutilpb.Level_WARNING, term.Event.Level)
	assert.Contains(t, term.Event.Value, "--grpc-max-message-size")
}

// TestBackupTabletForwardsOutcomeThenError verifies that a stored backup's
// terminal message is forwarded and the tablet's later error still fails the RPC.
func TestBackupTabletForwardsOutcomeThenError(t *testing.T) {
	ctx := t.Context()
	tablet := &topodatapb.Tablet{
		Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
		Type:     topodatapb.TabletType_REPLICA,
		Keyspace: "ks",
		Shard:    "-",
	}
	s := NewTestVtctldServer(memorytopo.NewServer(ctx, "zone1"), outcomeThenErrorTMC{})
	stream := &recordingBackupSendStream{}

	err := s.backupTablet(ctx, tablet, &vtctldatapb.BackupRequest{IncludeOutcome: true}, stream)
	require.ErrorContains(t, err, "tablet restoration failed")
	require.Len(t, stream.resps, 2, "expected 1 log event + 1 terminal message")
	assert.Equal(t, tabletmanagerdatapb.BackupResponse_USABLE, stream.resps[1].Status)
	assert.Equal(t, "b1", stream.resps[1].BackupName)
}

func TestFakeBackupStreamDelayedReceiver(t *testing.T) {
	for _, testCase := range []struct {
		name           string
		errorAfter     time.Duration
		eventInterval  time.Duration
		wantEvents     int
		wantOutcome    bool
		cancelProducer bool
	}{
		{name: "EOF after buffered outcome", eventInterval: time.Microsecond, wantEvents: 16, wantOutcome: true},
		{name: "error after buffered outcome", errorAfter: time.Second, eventInterval: time.Microsecond, wantEvents: 16, wantOutcome: true},
		{name: "error before outcome", errorAfter: time.Millisecond, eventInterval: time.Hour, wantEvents: 1},
		{name: "cancellation stops producer", errorAfter: time.Hour, eventInterval: time.Hour, cancelProducer: true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			t.Cleanup(cancel)
			streamCtx, cancelStream := context.WithCancel(ctx)
			t.Cleanup(cancelStream)
			tablet := &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
				Type:  topodatapb.TabletType_REPLICA,
			}
			events := make([]*logutilpb.Event, 16)
			for index := range events {
				events[index] = &logutilpb.Event{Value: fmt.Sprintf("progress %d", index)}
			}
			client := &testutil.TabletManagerClient{
				Backups: map[string]struct {
					Events        []*logutilpb.Event
					EventInterval time.Duration
					EventJitter   time.Duration
					ErrorAfter    time.Duration
					Manifest      string
					Status        tabletmanagerdatapb.BackupResponse_Status
				}{
					"zone1-0000000100": {
						Events:        events,
						EventInterval: testCase.eventInterval,
						EventJitter:   time.Nanosecond,
						ErrorAfter:    testCase.errorAfter,
						Manifest:      `{"BackupName":"b1"}`,
						Status:        tabletmanagerdatapb.BackupResponse_USABLE,
					},
				},
			}
			stream, err := client.Backup(streamCtx, tablet, &tabletmanagerdatapb.BackupRequest{IncludeOutcome: true})
			require.NoError(t, err)
			completion, ok := stream.(interface {
				Closed() <-chan struct{}
				CloseErr() error
			})
			require.True(t, ok)
			if testCase.cancelProducer {
				cancelStream()
			}
			select {
			case <-completion.Closed():
			case <-ctx.Done():
				t.Fatal("fake backup producer did not finish")
			}
			if testCase.cancelProducer {
				require.ErrorIs(t, completion.CloseErr(), context.Canceled)
				return
			}

			for _, event := range events[:testCase.wantEvents] {
				response, err := stream.Recv()
				require.NoError(t, err, "buffered log events must precede completion")
				require.NotNil(t, response.Event)
				assert.Equal(t, event.Value, response.Event.Value)
			}
			if testCase.wantOutcome {
				outcome, err := stream.Recv()
				require.NoError(t, err, "the buffered outcome must precede completion")
				assert.Equal(t, tabletmanagerdatapb.BackupResponse_USABLE, outcome.Status)
				assert.Equal(t, "zone1-0000000100", outcome.BackupName)
				assert.Equal(t, `{"BackupName":"b1"}`, outcome.Manifest)
			}
			for range 2 {
				response, err := stream.Recv()
				assert.Nil(t, response)
				if testCase.errorAfter != 0 {
					require.ErrorContains(t, err, "error triggered after")
				} else {
					require.ErrorIs(t, err, io.EOF)
				}
			}
		})
	}
}

// outcomeThenErrorTMC is a tablet manager client whose Backup stream sends a log
// event and a stored backup's terminal message, and then fails, in that order.
type outcomeThenErrorTMC struct {
	tmclient.TabletManagerClient
}

func (outcomeThenErrorTMC) Backup(context.Context, *topodatapb.Tablet, *tabletmanagerdatapb.BackupRequest) (tmclient.BackupStream, error) {
	return &sliceBackupStream{
		resps: []*tabletmanagerdatapb.BackupResponse{
			{Event: &logutilpb.Event{Value: "progress"}},
			{BackupName: "b1", Status: tabletmanagerdatapb.BackupResponse_USABLE},
		},
		err: errors.New("backup completed, but tablet restoration failed"),
	}, nil
}

// sliceBackupStream returns resps in order, and then err.
type sliceBackupStream struct {
	resps []*tabletmanagerdatapb.BackupResponse
	err   error
}

func (s *sliceBackupStream) Recv() (*tabletmanagerdatapb.BackupResponse, error) {
	if len(s.resps) == 0 {
		return nil, s.err
	}
	resp := s.resps[0]
	s.resps = s.resps[1:]
	return resp, nil
}

// TestBackupTabletForwardsOversizedEvent verifies that only a MANIFEST is
// dropped for size: an oversized log event is forwarded unchanged, as on main.
func TestBackupTabletForwardsOversizedEvent(t *testing.T) {
	setMaxMessageSize(t, 1024)

	ctx := t.Context()
	big := strings.Repeat("y", 4096)
	tmc := &testutil.TabletManagerClient{
		Backups: map[string]struct {
			Events        []*logutilpb.Event
			EventInterval time.Duration
			EventJitter   time.Duration
			ErrorAfter    time.Duration
			Manifest      string
			Status        tabletmanagerdatapb.BackupResponse_Status
		}{
			"zone1-0000000100": {
				Events: []*logutilpb.Event{{Value: big}},
			},
		},
	}
	tablet := &topodatapb.Tablet{
		Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
		Type:     topodatapb.TabletType_REPLICA,
		Keyspace: "ks",
		Shard:    "-",
	}
	s := NewTestVtctldServer(memorytopo.NewServer(ctx, "zone1"), tmc)
	for _, req := range []*vtctldatapb.BackupRequest{{}, {IncludeOutcome: true}} {
		stream := &recordingBackupSendStream{}
		require.NoError(t, s.backupTablet(ctx, tablet, req, stream))
		require.NotEmpty(t, stream.resps)
		require.NotNil(t, stream.resps[0].Event)
		assert.Equal(t, big, stream.resps[0].Event.Value, "include_outcome=%v", req.IncludeOutcome)
	}
}

// setMaxMessageSize sets --grpc-max-message-size for the rest of the test.
func setMaxMessageSize(t *testing.T, size int) {
	fs := pflag.NewFlagSet(t.Name(), pflag.ContinueOnError)
	grpccommon.RegisterFlags(fs)
	orig := grpccommon.MaxMessageSize()
	require.NoError(t, fs.Set("grpc-max-message-size", strconv.Itoa(size)))
	t.Cleanup(func() { _ = fs.Set("grpc-max-message-size", strconv.Itoa(orig)) })
}

// TestBackupShard verifies shard tablet selection and backup stream forwarding
// across successful and failing tablet-manager responses.
func TestBackupShard(t *testing.T) {
	ctx := t.Context()
	replicaPickedTMC := &testutil.TabletManagerClient{
		Backups: map[string]struct {
			Events        []*logutilpb.Event
			EventInterval time.Duration
			EventJitter   time.Duration
			ErrorAfter    time.Duration
			Manifest      string
			Status        tabletmanagerdatapb.BackupResponse_Status
		}{
			"zone1-0000000101": {Events: []*logutilpb.Event{{}}},
			"zone1-0000000200": {Events: []*logutilpb.Event{{}}},
		},
		PrimaryPositionResults: map[string]struct {
			Position string
			Error    error
		}{
			"zone1-0000000200": {Position: "some-position"},
		},
		ReplicationStatusResults: map[string]struct {
			Position *replicationdatapb.Status
			Error    error
		}{
			"zone1-0000000101": {Position: &replicationdatapb.Status{ReplicationLagSeconds: 5}},
		},
	}
	includeBinlogsTMC := &testutil.TabletManagerClient{
		Backups: map[string]struct {
			Events        []*logutilpb.Event
			EventInterval time.Duration
			EventJitter   time.Duration
			ErrorAfter    time.Duration
			Manifest      string
			Status        tabletmanagerdatapb.BackupResponse_Status
		}{
			"zone1-0000000100": {
				Events: []*logutilpb.Event{{}, {}, {}},
			},
		},
		PrimaryPositionResults: map[string]struct {
			Position string
			Error    error
		}{
			"zone1-0000000200": {Position: "some-position"},
		},
		ReplicationStatusResults: map[string]struct {
			Position *replicationdatapb.Status
			Error    error
		}{
			"zone1-0000000100": {Position: &replicationdatapb.Status{}},
		},
		SetReplicationSourceResults: map[string]error{"zone1-0000000100": nil},
	}
	tests := []struct {
		name      string
		ts        *topo.Server
		tmc       tmclient.TabletManagerClient
		tablets   []*topodatapb.Tablet
		req       *vtctldatapb.BackupShardRequest
		shouldErr bool
		assertion func(t *testing.T, responses []*vtctldatapb.BackupResponse, err error)
	}{
		{
			name: "ok",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc: &testutil.TabletManagerClient{
				Backups: map[string]struct {
					Events        []*logutilpb.Event
					EventInterval time.Duration
					EventJitter   time.Duration
					ErrorAfter    time.Duration
					Manifest      string
					Status        tabletmanagerdatapb.BackupResponse_Status
				}{
					"zone1-0000000100": {
						Events: []*logutilpb.Event{{}, {}, {}},
					},
					"zone1-0000000101": {
						Events: []*logutilpb.Event{{}, {}, {}},
					},
				},
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000200": {
						Position: "some-position",
					},
				},
				ReplicationStatusResults: map[string]struct {
					Position *replicationdatapb.Status
					Error    error
				}{
					"zone1-0000000100": {
						Position: &replicationdatapb.Status{
							ReplicationLagSeconds: 0,
							ReplicationLagUnknown: true,
						},
					},
					"zone1-0000000101": {
						Position: &replicationdatapb.Status{
							ReplicationLagSeconds: 1,
						},
					},
				},
				SetReplicationSourceResults: map[string]error{
					"zone1-0000000100": nil,
					"zone1-0000000101": nil,
				},
			},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "ks",
					Shard:    "-",
					Type:     topodatapb.TabletType_REPLICA,
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  101,
					},
					Keyspace: "ks",
					Shard:    "-",
					Type:     topodatapb.TabletType_REPLICA,
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  200,
					},
					Keyspace: "ks",
					Shard:    "-",
					Type:     topodatapb.TabletType_PRIMARY,
				},
			},
			req: &vtctldatapb.BackupShardRequest{
				Keyspace: "ks",
				Shard:    "-",
			},
			assertion: func(t *testing.T, responses []*vtctldatapb.BackupResponse, err error) {
				require.ErrorIs(t, err, io.EOF, "expected Recv loop to end with io.EOF")
				assert.Len(t, responses, 3, "expected 3 messages from backupclient stream")
				for _, resp := range responses {
					assert.Equal(t, 101, int(resp.TabletAlias.Uid))
				}
			},
		},
		{
			name: "include binlogs",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc:  includeBinlogsTMC,
			tablets: []*topodatapb.Tablet{
				{
					Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
					Keyspace: "ks",
					Shard:    "-",
					Type:     topodatapb.TabletType_REPLICA,
				},
				{
					Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 200},
					Keyspace: "ks",
					Shard:    "-",
					Type:     topodatapb.TabletType_PRIMARY,
				},
			},
			req: &vtctldatapb.BackupShardRequest{
				Keyspace:       "ks",
				Shard:          "-",
				IncludeBinlogs: true,
			},
			assertion: func(t *testing.T, responses []*vtctldatapb.BackupResponse, err error) {
				require.ErrorIs(t, err, io.EOF, "expected Recv loop to end with io.EOF")
				assert.Len(t, responses, 3, "expected 3 messages from backupclient stream")
				assert.True(t, includeBinlogsTMC.BackupRequests["zone1-0000000100"].GetIncludeBinlogs())
				assert.False(t, includeBinlogsTMC.BackupRequests["zone1-0000000100"].GetIncludeOutcome())
			},
		},
		{
			name: "forwards the outcome when requested",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc: &testutil.TabletManagerClient{
				Backups: map[string]struct {
					Events        []*logutilpb.Event
					EventInterval time.Duration
					EventJitter   time.Duration
					ErrorAfter    time.Duration
					Manifest      string
					Status        tabletmanagerdatapb.BackupResponse_Status
				}{
					"zone1-0000000101": {
						Events:   []*logutilpb.Event{{}, {}},
						Manifest: `{"BackupName":"test-backup"}`,
						Status:   tabletmanagerdatapb.BackupResponse_USABLE,
					},
				},
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000200": {
						Position: "some-position",
					},
				},
				ReplicationStatusResults: map[string]struct {
					Position *replicationdatapb.Status
					Error    error
				}{
					"zone1-0000000101": {
						Position: &replicationdatapb.Status{
							ReplicationLagSeconds: 1,
						},
					},
				},
				SetReplicationSourceResults: map[string]error{
					"zone1-0000000101": nil,
				},
			},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  101,
					},
					Keyspace: "ks",
					Shard:    "-",
					Type:     topodatapb.TabletType_REPLICA,
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  200,
					},
					Keyspace: "ks",
					Shard:    "-",
					Type:     topodatapb.TabletType_PRIMARY,
				},
			},
			req: &vtctldatapb.BackupShardRequest{
				Keyspace:       "ks",
				Shard:          "-",
				IncludeOutcome: true,
			},
			assertion: func(t *testing.T, responses []*vtctldatapb.BackupResponse, err error) {
				require.ErrorIs(t, err, io.EOF, "expected Recv loop to end with io.EOF")
				require.Len(t, responses, 3, "expected 2 log events + 1 terminal message")
				term := responses[len(responses)-1]
				assert.Equal(t, `{"BackupName":"test-backup"}`, term.Manifest)
				assert.Equal(t, "zone1-0000000101", term.BackupName)
				assert.Equal(t, tabletmanagerdatapb.BackupResponse_USABLE, term.Status)
			},
		},
		{
			name: "tablet types with allow primary, a listed type matches",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc:  replicaPickedTMC,
			tablets: []*topodatapb.Tablet{
				{
					Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 101},
					Keyspace: "ks",
					Shard:    "-",
					Type:     topodatapb.TabletType_REPLICA,
				},
				{
					Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 200},
					Keyspace: "ks",
					Shard:    "-",
					Type:     topodatapb.TabletType_PRIMARY,
				},
			},
			req: &vtctldatapb.BackupShardRequest{
				Keyspace:     "ks",
				Shard:        "-",
				AllowPrimary: true,
				TabletTypes:  []topodatapb.TabletType{topodatapb.TabletType_RDONLY, topodatapb.TabletType_REPLICA},
			},
			assertion: func(t *testing.T, responses []*vtctldatapb.BackupResponse, err error) {
				require.ErrorIs(t, err, io.EOF, "expected Recv loop to end with io.EOF")
				require.NotEmpty(t, responses)
				for _, resp := range responses {
					assert.Equal(t, 101, int(resp.TabletAlias.Uid), "expected the replica, not the primary")
				}
				assert.False(t, replicaPickedTMC.BackupRequests["zone1-0000000101"].GetAllowPrimary())
			},
		},
		{
			name: "allow primary falls back to the primary after the listed types",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc: &testutil.TabletManagerClient{
				Backups: map[string]struct {
					Events        []*logutilpb.Event
					EventInterval time.Duration
					EventJitter   time.Duration
					ErrorAfter    time.Duration
					Manifest      string
					Status        tabletmanagerdatapb.BackupResponse_Status
				}{
					"zone1-0000000101": {Events: []*logutilpb.Event{{}}},
					"zone1-0000000200": {Events: []*logutilpb.Event{{}}},
				},
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000200": {Position: "some-position"},
				},
				ReplicationStatusResults: map[string]struct {
					Position *replicationdatapb.Status
					Error    error
				}{
					"zone1-0000000101": {Position: &replicationdatapb.Status{ReplicationLagSeconds: 5}},
				},
			},
			tablets: []*topodatapb.Tablet{
				{
					Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 101},
					Keyspace: "ks",
					Shard:    "-",
					Type:     topodatapb.TabletType_REPLICA,
				},
				{
					Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 200},
					Keyspace: "ks",
					Shard:    "-",
					Type:     topodatapb.TabletType_PRIMARY,
				},
			},
			req: &vtctldatapb.BackupShardRequest{
				Keyspace:     "ks",
				Shard:        "-",
				AllowPrimary: true,
				TabletTypes:  []topodatapb.TabletType{topodatapb.TabletType_RDONLY},
			},
			assertion: func(t *testing.T, responses []*vtctldatapb.BackupResponse, err error) {
				require.ErrorIs(t, err, io.EOF, "expected Recv loop to end with io.EOF")
				require.NotEmpty(t, responses)
				for _, resp := range responses {
					assert.Equal(t, 200, int(resp.TabletAlias.Uid), "expected the primary, as no rdonly tablet exists")
				}
			},
		},
		{
			name: "a listed primary is rejected even with allow primary",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc: &testutil.TabletManagerClient{
				Backups: map[string]struct {
					Events        []*logutilpb.Event
					EventInterval time.Duration
					EventJitter   time.Duration
					ErrorAfter    time.Duration
					Manifest      string
					Status        tabletmanagerdatapb.BackupResponse_Status
				}{
					"zone1-0000000200": {Events: []*logutilpb.Event{{}}},
				},
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000200": {Position: "some-position"},
				},
				ReplicationStatusResults: map[string]struct {
					Position *replicationdatapb.Status
					Error    error
				}{
					"zone1-0000000101": {Position: &replicationdatapb.Status{ReplicationLagSeconds: 5}},
				},
			},
			tablets: []*topodatapb.Tablet{
				{
					Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 101},
					Keyspace: "ks",
					Shard:    "-",
					Type:     topodatapb.TabletType_REPLICA,
				},
				{
					Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 200},
					Keyspace: "ks",
					Shard:    "-",
					Type:     topodatapb.TabletType_PRIMARY,
				},
			},
			req: &vtctldatapb.BackupShardRequest{
				Keyspace:     "ks",
				Shard:        "-",
				AllowPrimary: true,
				TabletTypes:  []topodatapb.TabletType{topodatapb.TabletType_RDONLY, topodatapb.TabletType_PRIMARY},
			},
			assertion: func(t *testing.T, responses []*vtctldatapb.BackupResponse, err error) {
				require.ErrorContains(t, err, "type PRIMARY cannot be listed in tablet types")
				assert.Equal(t, vtrpc.Code_INVALID_ARGUMENT, vterrors.Code(err))
				assert.Empty(t, responses, "expected no backupclient messages")
			},
		},
		{
			name: "primary in tablet types without allow primary",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc:  &testutil.TabletManagerClient{},
			tablets: []*topodatapb.Tablet{
				{
					Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
					Keyspace: "ks",
					Shard:    "-",
					Type:     topodatapb.TabletType_REPLICA,
				},
			},
			req: &vtctldatapb.BackupShardRequest{
				Keyspace:    "ks",
				Shard:       "-",
				TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_RDONLY, topodatapb.TabletType_PRIMARY},
			},
			assertion: func(t *testing.T, responses []*vtctldatapb.BackupResponse, err error) {
				require.ErrorContains(t, err, "type PRIMARY cannot be listed in tablet types")
				assert.Equal(t, vtrpc.Code_INVALID_ARGUMENT, vterrors.Code(err))
				assert.Empty(t, responses, "expected no backupclient messages")
			},
		},
		{
			name: "a tablet type that cannot back up a shard",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc:  &testutil.TabletManagerClient{},
			tablets: []*topodatapb.Tablet{
				{
					Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
					Keyspace: "ks",
					Shard:    "-",
					Type:     topodatapb.TabletType_DRAINED,
				},
			},
			req: &vtctldatapb.BackupShardRequest{
				Keyspace:    "ks",
				Shard:       "-",
				TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_DRAINED},
			},
			assertion: func(t *testing.T, responses []*vtctldatapb.BackupResponse, err error) {
				require.ErrorContains(t, err, "tablet type drained cannot take a backup of a shard")
				assert.Equal(t, vtrpc.Code_INVALID_ARGUMENT, vterrors.Code(err))
				assert.Empty(t, responses, "expected no backupclient messages")
			},
		},
		{
			name: "no listed type can take the backup",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc: &testutil.TabletManagerClient{
				Backups: map[string]struct {
					Events        []*logutilpb.Event
					EventInterval time.Duration
					EventJitter   time.Duration
					ErrorAfter    time.Duration
					Manifest      string
					Status        tabletmanagerdatapb.BackupResponse_Status
				}{
					"zone1-0000000101": {Events: []*logutilpb.Event{{}}},
					"zone1-0000000200": {Events: []*logutilpb.Event{{}}},
				},
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000200": {Position: "some-position"},
				},
				ReplicationStatusResults: map[string]struct {
					Position *replicationdatapb.Status
					Error    error
				}{
					"zone1-0000000101": {Position: &replicationdatapb.Status{ReplicationLagSeconds: 5}},
				},
			},
			tablets: []*topodatapb.Tablet{
				{
					Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 101},
					Keyspace: "ks",
					Shard:    "-",
					Type:     topodatapb.TabletType_REPLICA,
				},
				{
					Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 200},
					Keyspace: "ks",
					Shard:    "-",
					Type:     topodatapb.TabletType_PRIMARY,
				},
			},
			req: &vtctldatapb.BackupShardRequest{
				Keyspace:    "ks",
				Shard:       "-",
				TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_RDONLY},
			},
			assertion: func(t *testing.T, responses []*vtctldatapb.BackupResponse, err error) {
				require.ErrorContains(t, err, "no tablet available for backup")
				assert.Equal(t, vtrpc.Code_FAILED_PRECONDITION, vterrors.Code(err))
				assert.Empty(t, responses, "expected no backupclient messages")
			},
		},
		{
			name: "the listed tablet could not report its status",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc: &testutil.TabletManagerClient{
				Backups: map[string]struct {
					Events        []*logutilpb.Event
					EventInterval time.Duration
					EventJitter   time.Duration
					ErrorAfter    time.Duration
					Manifest      string
					Status        tabletmanagerdatapb.BackupResponse_Status
				}{
					"zone1-0000000101": {Events: []*logutilpb.Event{{}}},
					"zone1-0000000102": {Events: []*logutilpb.Event{{}}},
				},
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000200": {Position: "some-position"},
				},
				ReplicationStatusResults: map[string]struct {
					Position *replicationdatapb.Status
					Error    error
				}{
					"zone1-0000000101": {Position: &replicationdatapb.Status{ReplicationLagSeconds: 5}},
					"zone1-0000000102": {Error: assert.AnError},
				},
			},
			tablets: []*topodatapb.Tablet{
				{
					Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 101},
					Keyspace: "ks",
					Shard:    "-",
					Type:     topodatapb.TabletType_REPLICA,
				},
				{
					Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 102},
					Keyspace: "ks",
					Shard:    "-",
					Type:     topodatapb.TabletType_RDONLY,
				},
				{
					Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 200},
					Keyspace: "ks",
					Shard:    "-",
					Type:     topodatapb.TabletType_PRIMARY,
				},
			},
			req: &vtctldatapb.BackupShardRequest{
				Keyspace:    "ks",
				Shard:       "-",
				TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_RDONLY},
			},
			assertion: func(t *testing.T, responses []*vtctldatapb.BackupResponse, err error) {
				require.ErrorContains(t, err, "no tablet available for backup")
				require.ErrorContains(t, err, assert.AnError.Error(), "expected the status error as the reason")
				assert.Equal(t, vtrpc.Code_FAILED_PRECONDITION, vterrors.Code(err))
				assert.Empty(t, responses, "expected no backupclient messages")
			},
		},
		{
			name: "a tablet could not report its status, without tablet types",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc: &testutil.TabletManagerClient{
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000200": {Position: "some-position"},
				},
				ReplicationStatusResults: map[string]struct {
					Position *replicationdatapb.Status
					Error    error
				}{
					"zone1-0000000101": {Error: assert.AnError},
				},
			},
			tablets: []*topodatapb.Tablet{
				{
					Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 101},
					Keyspace: "ks",
					Shard:    "-",
					Type:     topodatapb.TabletType_REPLICA,
				},
				{
					Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 200},
					Keyspace: "ks",
					Shard:    "-",
					Type:     topodatapb.TabletType_PRIMARY,
				},
			},
			req: &vtctldatapb.BackupShardRequest{
				Keyspace: "ks",
				Shard:    "-",
			},
			assertion: func(t *testing.T, responses []*vtctldatapb.BackupResponse, err error) {
				require.EqualError(t, err, "no tablet available for backup")
				assert.Equal(t, vtrpc.Code_FAILED_PRECONDITION, vterrors.Code(err))
				assert.Empty(t, responses, "expected no backupclient messages")
			},
		},
		{
			name: "replication status error on one replica",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc: &testutil.TabletManagerClient{
				Backups: map[string]struct {
					Events        []*logutilpb.Event
					EventInterval time.Duration
					EventJitter   time.Duration
					ErrorAfter    time.Duration
					Manifest      string
					Status        tabletmanagerdatapb.BackupResponse_Status
				}{
					"zone1-0000000101": {Events: []*logutilpb.Event{{}, {}, {}}},
				},
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000200": {Position: "some-position"},
				},
				ReplicationStatusResults: map[string]struct {
					Position *replicationdatapb.Status
					Error    error
				}{
					"zone1-0000000100": {Error: assert.AnError},
					"zone1-0000000101": {Position: &replicationdatapb.Status{ReplicationLagSeconds: 1}},
				},
			},
			tablets: []*topodatapb.Tablet{
				{
					Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
					Keyspace: "ks",
					Shard:    "-",
					Type:     topodatapb.TabletType_REPLICA,
				},
				{
					Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 101},
					Keyspace: "ks",
					Shard:    "-",
					Type:     topodatapb.TabletType_REPLICA,
				},
				{
					Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 200},
					Keyspace: "ks",
					Shard:    "-",
					Type:     topodatapb.TabletType_PRIMARY,
				},
			},
			req: &vtctldatapb.BackupShardRequest{
				Keyspace: "ks",
				Shard:    "-",
			},
			assertion: func(t *testing.T, responses []*vtctldatapb.BackupResponse, err error) {
				require.ErrorIs(t, err, io.EOF, "expected Recv loop to end with io.EOF")
				assert.Len(t, responses, 3, "expected 3 messages from backupclient stream")
				for _, resp := range responses {
					assert.Equal(t, 101, int(resp.TabletAlias.Uid))
				}
			},
		},
		{
			name: "cannot backup primary",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc: &testutil.TabletManagerClient{
				Backups: map[string]struct {
					Events        []*logutilpb.Event
					EventInterval time.Duration
					EventJitter   time.Duration
					ErrorAfter    time.Duration
					Manifest      string
					Status        tabletmanagerdatapb.BackupResponse_Status
				}{
					"zone1-0000000100": {
						Events: []*logutilpb.Event{{}, {}, {}},
					},
				},
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000100": {
						Position: "some-position",
					},
				},
			},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type:     topodatapb.TabletType_PRIMARY,
					Keyspace: "ks",
					Shard:    "-",
				},
			},
			req: &vtctldatapb.BackupShardRequest{
				Keyspace: "ks",
				Shard:    "-",
			},
			assertion: func(t *testing.T, responses []*vtctldatapb.BackupResponse, err error) {
				require.NotErrorIs(t, err, io.EOF, "expected backupclient stream to close with non-EOF")
				assert.Empty(t, responses, "expected no backupclient messages")
			},
		},
		{
			name: "allow-primary",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc: &testutil.TabletManagerClient{
				Backups: map[string]struct {
					Events        []*logutilpb.Event
					EventInterval time.Duration
					EventJitter   time.Duration
					ErrorAfter    time.Duration
					Manifest      string
					Status        tabletmanagerdatapb.BackupResponse_Status
				}{
					"zone1-0000000100": {
						Events: []*logutilpb.Event{{}, {}, {}},
					},
				},
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000100": {
						Position: "some-position",
					},
				},
				ReplicationStatusResults: map[string]struct {
					Position *replicationdatapb.Status
					Error    error
				}{
					"zone1-0000000101": {
						Position: &replicationdatapb.Status{},
					},
				},
			},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type:     topodatapb.TabletType_PRIMARY,
					Keyspace: "ks",
					Shard:    "-",
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  101,
					},
					Type:     topodatapb.TabletType_BACKUP,
					Keyspace: "ks",
					Shard:    "-",
				},
			},
			req: &vtctldatapb.BackupShardRequest{
				Keyspace:     "ks",
				Shard:        "-",
				AllowPrimary: true,
			},
			assertion: func(t *testing.T, responses []*vtctldatapb.BackupResponse, err error) {
				require.ErrorIs(t, err, io.EOF, "expected Recv loop to end with io.EOF")
				assert.Len(t, responses, 3, "expected 3 messages from backupclient stream")
			},
		},
		{
			name: "incremental-from-pos",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc: &testutil.TabletManagerClient{
				Backups: map[string]struct {
					Events        []*logutilpb.Event
					EventInterval time.Duration
					EventJitter   time.Duration
					ErrorAfter    time.Duration
					Manifest      string
					Status        tabletmanagerdatapb.BackupResponse_Status
				}{
					"zone1-0000000100": {
						Events: []*logutilpb.Event{{}, {}, {}},
					},
				},
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000200": {
						Position: "some-position",
					},
				},
				ReplicationStatusResults: map[string]struct {
					Position *replicationdatapb.Status
					Error    error
				}{
					"zone1-0000000100": {
						Position: &replicationdatapb.Status{
							ReplicationLagSeconds: 0,
						},
					},
				},
				SetReplicationSourceResults: map[string]error{
					"zone1-0000000100": nil,
				},
			},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "ks",
					Shard:    "-",
					Type:     topodatapb.TabletType_REPLICA,
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  200,
					},
					Keyspace: "ks",
					Shard:    "-",
					Type:     topodatapb.TabletType_PRIMARY,
				},
			},
			req: &vtctldatapb.BackupShardRequest{
				Keyspace:           "ks",
				Shard:              "-",
				IncrementalFromPos: "auto",
			},
			assertion: func(t *testing.T, responses []*vtctldatapb.BackupResponse, err error) {
				require.ErrorIs(t, err, io.EOF, "expected Recv loop to end with io.EOF")
				assert.Len(t, responses, 3, "expected 3 messages from backupclient stream")
			},
		},
		{
			name: "no available tablet",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc: &testutil.TabletManagerClient{
				Backups: map[string]struct {
					Events        []*logutilpb.Event
					EventInterval time.Duration
					EventJitter   time.Duration
					ErrorAfter    time.Duration
					Manifest      string
					Status        tabletmanagerdatapb.BackupResponse_Status
				}{
					"zone1-0000000100": {
						Events: []*logutilpb.Event{{}, {}, {}},
					},
				},
				ReplicationStatusResults: map[string]struct {
					Position *replicationdatapb.Status
					Error    error
				}{
					"zone1-0000000100": {
						Error: assert.AnError,
					},
					"zone1-0000000101": {
						Error: assert.AnError,
					},
				},
			},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "ks",
					Shard:    "-",
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  101,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "ks",
					Shard:    "-",
				},
			},
			req: &vtctldatapb.BackupShardRequest{},
			assertion: func(t *testing.T, responses []*vtctldatapb.BackupResponse, err error) {
				require.NotErrorIs(t, err, io.EOF, "expected backupclient stream to close with non-EOF")
				assert.Empty(t, responses, "expected no backupclient messages")
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			testutil.AddTablets(ctx, t, tt.ts,
				&testutil.AddTabletOptions{
					AlsoSetShardPrimary: true,
				}, tt.tablets...,
			)
			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, tt.ts, tt.tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			client := localvtctldclient.New(vtctld)
			stream, err := client.BackupShard(ctx, tt.req)
			if tt.shouldErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			responses, err := func() (responses []*vtctldatapb.BackupResponse, err error) {
				for {
					resp, err := stream.Recv()
					if err != nil {
						return responses, err
					}

					responses = append(responses, resp)
				}
			}()

			if tt.assertion != nil {
				func() {
					t.Helper()
					tt.assertion(t, responses, err)
				}()
			}
		})
	}
}

// requireCallerIDTMClient wraps the testutil TabletManagerClient and rejects ExecuteQuery calls
// that do not have an effective caller id in their context, simulating strict table ACLs.
type requireCallerIDTMClient struct {
	*testutil.TabletManagerClient
}

// ExecuteQuery implements the tmclient.TabletManagerClient interface for requireCallerIDTMClient.
func (tc *requireCallerIDTMClient) ExecuteQuery(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.ExecuteQueryRequest) (*querypb.QueryResult, error) {
	if callerid.EffectiveCallerIDFromContext(ctx) == nil {
		return nil, vterrors.Errorf(vtrpc.Code_UNAUTHENTICATED, "missing caller id")
	}
	return tc.TabletManagerClient.ExecuteQuery(ctx, tablet, req)
}

// TestBackupShardStatsAlignment checks each tablet is read with its own status.
// It repeats because ShardReplicationStatuses builds its slice from a map.
func TestBackupShardStatsAlignment(t *testing.T) {
	t.Parallel()

	const runs = 20

	for range runs {
		ctx := t.Context()
		ts := memorytopo.NewServer(ctx, "zone1")
		tmc := &testutil.TabletManagerClient{
			Backups: map[string]struct {
				Events        []*logutilpb.Event
				EventInterval time.Duration
				EventJitter   time.Duration
				ErrorAfter    time.Duration
				Manifest      string
				Status        tabletmanagerdatapb.BackupResponse_Status
			}{
				"zone1-0000000101": {Events: []*logutilpb.Event{{}, {}, {}}},
			},
			PrimaryPositionResults: map[string]struct {
				Position string
				Error    error
			}{
				"zone1-0000000200": {Position: "some-position"},
			},
			ReplicationStatusResults: map[string]struct {
				Position *replicationdatapb.Status
				Error    error
			}{
				// This tablet makes ShardReplicationStatuses return an error with a nil status.
				"zone1-0000000100": {Error: assert.AnError},
				"zone1-0000000101": {Position: &replicationdatapb.Status{ReplicationLagSeconds: 1}},
			},
		}
		tablets := []*topodatapb.Tablet{
			{
				Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
				Keyspace: "ks",
				Shard:    "-",
				Type:     topodatapb.TabletType_REPLICA,
			},
			{
				Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 101},
				Keyspace: "ks",
				Shard:    "-",
				Type:     topodatapb.TabletType_REPLICA,
			},
			{
				Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 200},
				Keyspace: "ks",
				Shard:    "-",
				Type:     topodatapb.TabletType_PRIMARY,
			},
		}

		testutil.AddTablets(ctx, t, ts, &testutil.AddTabletOptions{AlsoSetShardPrimary: true}, tablets...)
		vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
			return NewVtctldServer(vtenv.NewTestEnv(), ts)
		})

		client := localvtctldclient.New(vtctld)
		stream, err := client.BackupShard(ctx, &vtctldatapb.BackupShardRequest{Keyspace: "ks", Shard: "-"})
		require.NoError(t, err)

		var responses []*vtctldatapb.BackupResponse
		for {
			resp, recvErr := stream.Recv()
			if recvErr != nil {
				err = recvErr
				break
			}
			responses = append(responses, resp)
		}

		// The healthy replica must be backed up, whatever order the tablets came back in.
		require.ErrorIs(t, err, io.EOF, "expected Recv loop to end with io.EOF")
		require.Len(t, responses, 3, "expected 3 messages from backupclient stream")
		for _, resp := range responses {
			require.Equal(t, 101, int(resp.TabletAlias.Uid))
		}
	}
}

func TestCancelSchemaMigration(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		tablets   []*topodatapb.Tablet
		tmc       tmclient.TabletManagerClient
		req       *vtctldatapb.CancelSchemaMigrationRequest
		expected  *vtctldatapb.CancelSchemaMigrationResponse
		shouldErr bool
	}{
		{
			tablets: []*topodatapb.Tablet{
				{
					Keyspace: "ks",
					Shard:    "-80",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type: topodatapb.TabletType_PRIMARY,
				},
				{
					Keyspace: "ks",
					Shard:    "80-",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  200,
					},
					Type: topodatapb.TabletType_PRIMARY,
				},
			},
			tmc: &testutil.TabletManagerClient{
				ExecuteQueryResults: map[string]struct {
					Response *querypb.QueryResult
					Error    error
				}{
					"zone1-0000000100": {
						Response: &querypb.QueryResult{
							RowsAffected: 1,
						},
					},
					"zone1-0000000200": {
						Response: &querypb.QueryResult{},
					},
				},
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000100": {},
					"zone1-0000000200": {},
				},
				ReloadSchemaResults: map[string]error{
					"zone1-0000000100": nil,
					"zone1-0000000200": nil,
				},
			},
			req: &vtctldatapb.CancelSchemaMigrationRequest{
				Keyspace: "ks",
				Uuid:     "abc",
			},
			expected: &vtctldatapb.CancelSchemaMigrationResponse{
				RowsAffectedByShard: map[string]uint64{
					"-80": 1,
					"80-": 0,
				},
			},
		},
		{
			name: "strict ACL requires caller id",
			tablets: []*topodatapb.Tablet{
				{Keyspace: "ks", Shard: "0", Alias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 100}, Type: topodatapb.TabletType_PRIMARY},
			},
			tmc: &requireCallerIDTMClient{TabletManagerClient: &testutil.TabletManagerClient{
				ExecuteQueryResults: map[string]struct {
					Response *querypb.QueryResult
					Error    error
				}{
					"zone1-0000000100": {Response: &querypb.QueryResult{RowsAffected: 1}},
				},
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000100": {},
				},
				ReloadSchemaResults: map[string]error{"zone1-0000000100": nil},
			}},
			req:       &vtctldatapb.CancelSchemaMigrationRequest{Keyspace: "ks", Uuid: "abc", CallerId: &vtrpc.CallerID{Principal: "strict"}},
			expected:  &vtctldatapb.CancelSchemaMigrationResponse{RowsAffectedByShard: map[string]uint64{"0": 1}},
			shouldErr: false,
		},
		{
			name: "no shard primary",
			tablets: []*topodatapb.Tablet{
				{
					Keyspace: "ks",
					Shard:    "-80",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type: topodatapb.TabletType_PRIMARY,
				},
				{
					Keyspace: "ks",
					Shard:    "80-",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  200,
					},
					Type: topodatapb.TabletType_REPLICA,
				},
			},
			tmc: &testutil.TabletManagerClient{
				ExecuteQueryResults: map[string]struct {
					Response *querypb.QueryResult
					Error    error
				}{
					"zone1-0000000100": {
						Response: &querypb.QueryResult{},
					},
					"zone1-0000000200": {
						Response: &querypb.QueryResult{},
					},
				},
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000100": {},
					"zone1-0000000200": {},
				},
				ReloadSchemaResults: map[string]error{
					"zone1-0000000100": nil,
					"zone1-0000000200": nil,
				},
			},
			req: &vtctldatapb.CancelSchemaMigrationRequest{
				Keyspace: "ks",
				Uuid:     "abc",
			},
			shouldErr: true,
		},
		{
			name: "executeQuery failure",
			tablets: []*topodatapb.Tablet{
				{
					Keyspace: "ks",
					Shard:    "-80",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type: topodatapb.TabletType_PRIMARY,
				},
				{
					Keyspace: "ks",
					Shard:    "80-",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  200,
					},
					Type: topodatapb.TabletType_PRIMARY,
				},
			},
			tmc: &testutil.TabletManagerClient{
				ExecuteQueryResults: map[string]struct {
					Response *querypb.QueryResult
					Error    error
				}{
					"zone1-0000000100": {
						Error: assert.AnError,
					},
					"zone1-0000000200": {
						Response: &querypb.QueryResult{},
					},
				},
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000100": {},
					"zone1-0000000200": {},
				},
				ReloadSchemaResults: map[string]error{
					"zone1-0000000100": nil,
					"zone1-0000000200": nil,
				},
			},
			req: &vtctldatapb.CancelSchemaMigrationRequest{
				Keyspace: "ks",
				Uuid:     "abc",
			},
			shouldErr: true,
		},
		// execute query failure
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			ts := memorytopo.NewServer(ctx, "zone1")

			testutil.AddTablets(ctx, t, ts, &testutil.AddTabletOptions{
				AlsoSetShardPrimary: true,
			}, test.tablets...)

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, test.tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})

			resp, err := vtctld.CancelSchemaMigration(ctx, test.req)
			if test.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, test.expected, resp)
		})
	}
}

func TestChangeTabletTags(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		cells     []string
		tablet    *topodatapb.Tablet
		req       *vtctldatapb.ChangeTabletTagsRequest
		expected  *vtctldatapb.ChangeTabletTagsResponse
		shouldErr bool
	}{
		{
			name:  "success",
			cells: []string{"zone1"},
			tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				Keyspace: "ks",
				Shard:    "0",
			},
			req: &vtctldatapb.ChangeTabletTagsRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				Tags: map[string]string{
					"test": t.Name(),
				},
			},
			expected: &vtctldatapb.ChangeTabletTagsResponse{
				AfterTags: map[string]string{
					"test": t.Name(),
				},
			},
			shouldErr: false,
		},
		{
			name:  "success with existing",
			cells: []string{"zone1"},
			tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				Keyspace: "ks",
				Shard:    "0",
				Tags: map[string]string{
					"delete": "me",
					"hello":  "world!",
				},
			},
			req: &vtctldatapb.ChangeTabletTagsRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				Tags: map[string]string{
					"delete": "",
					"test":   t.Name(),
				},
			},
			expected: &vtctldatapb.ChangeTabletTagsResponse{
				BeforeTags: map[string]string{
					"delete": "me",
					"hello":  "world!",
				},
				AfterTags: map[string]string{
					"hello": "world!",
					"test":  t.Name(),
				},
			},
			shouldErr: false,
		},
		{
			name:  "success with replace",
			cells: []string{"zone1"},
			tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				Keyspace: "ks",
				Shard:    "0",
				Tags: map[string]string{
					"hello": "world!",
				},
			},
			req: &vtctldatapb.ChangeTabletTagsRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				Tags: map[string]string{
					"test": t.Name(),
				},
				Replace: true,
			},
			expected: &vtctldatapb.ChangeTabletTagsResponse{
				BeforeTags: map[string]string{
					"hello": "world!",
				},
				AfterTags: map[string]string{
					"test": t.Name(),
				},
			},
			shouldErr: false,
		},
		{
			name:  "tablet not found",
			cells: []string{"zone1"},
			tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  200,
				},
				Keyspace: "ks",
				Shard:    "0",
			},
			req: &vtctldatapb.ChangeTabletTagsRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				Tags: map[string]string{
					"test": t.Name(),
				},
			},
			expected:  nil,
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			ts := memorytopo.NewServer(ctx, tt.cells...)
			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, &testutil.TabletManagerClient{
				TopoServer: ts,
			}, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})

			testutil.AddTablets(ctx, t, ts, &testutil.AddTabletOptions{
				AlsoSetShardPrimary: true,
			}, tt.tablet)

			resp, err := vtctld.ChangeTabletTags(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}
			require.NoError(t, err)
			utils.MustMatch(t, tt.expected, resp)

			tablet, err := ts.GetTablet(ctx, tt.req.TabletAlias)
			require.NoError(t, err)
			utils.MustMatch(t, resp.AfterTags, tablet.Tags)
		})
	}

	t.Run("tabletmanager failure", func(t *testing.T) {
		t.Parallel()

		ctx := t.Context()
		ts := memorytopo.NewServer(ctx, "zone1")
		vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, &testutil.TabletManagerClient{
			TopoServer: nil,
		}, func(ts *topo.Server) vtctlservicepb.VtctldServer {
			return NewVtctldServer(vtenv.NewTestEnv(), ts)
		})

		testutil.AddTablet(ctx, t, ts, &topodatapb.Tablet{
			Alias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  100,
			},
			Keyspace: "ks",
			Shard:    "0",
			Type:     topodatapb.TabletType_REPLICA,
		}, nil)

		_, err := vtctld.ChangeTabletTags(ctx, &vtctldatapb.ChangeTabletTagsRequest{
			TabletAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  100,
			},
			Tags: map[string]string{
				"test": t.Name(),
			},
		})
		assert.Error(t, err)
	})
}

func TestChangeTabletType(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		cells     []string
		tablets   []*topodatapb.Tablet
		req       *vtctldatapb.ChangeTabletTypeRequest
		expected  *vtctldatapb.ChangeTabletTypeResponse
		shouldErr bool
	}{
		{
			name:  "success",
			cells: []string{"zone1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "ks",
					Shard:    "0",
					Type:     topodatapb.TabletType_REPLICA,
				}, {
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  101,
					},
					Keyspace: "ks",
					Shard:    "0",
					Type:     topodatapb.TabletType_PRIMARY,
				},
			},
			req: &vtctldatapb.ChangeTabletTypeRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				DbType: topodatapb.TabletType_RDONLY,
			},
			expected: &vtctldatapb.ChangeTabletTypeResponse{
				BeforeTablet: &topodatapb.Tablet{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "ks",
					Shard:    "0",
					Type:     topodatapb.TabletType_REPLICA,
				},
				AfterTablet: &topodatapb.Tablet{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "ks",
					Shard:    "0",
					Type:     topodatapb.TabletType_RDONLY,
				},
				WasDryRun: false,
			},
			shouldErr: false,
		},
		{
			name:  "dry run",
			cells: []string{"zone1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "ks",
					Shard:    "0",
					Type:     topodatapb.TabletType_REPLICA,
				}, {
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  101,
					},
					Keyspace: "ks",
					Shard:    "0",
					Type:     topodatapb.TabletType_PRIMARY,
				},
			},
			req: &vtctldatapb.ChangeTabletTypeRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				DbType: topodatapb.TabletType_RDONLY,
				DryRun: true,
			},
			expected: &vtctldatapb.ChangeTabletTypeResponse{
				BeforeTablet: &topodatapb.Tablet{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "ks",
					Shard:    "0",
					Type:     topodatapb.TabletType_REPLICA,
				},
				AfterTablet: &topodatapb.Tablet{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "ks",
					Shard:    "0",
					Type:     topodatapb.TabletType_RDONLY,
				},
				WasDryRun: true,
			},
			shouldErr: false,
		},
		{
			name:  "tablet not found",
			cells: []string{"zone1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  200,
					},
					Keyspace: "ks",
					Shard:    "0",
					Type:     topodatapb.TabletType_REPLICA,
				}, {
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  101,
					},
					Keyspace: "ks",
					Shard:    "0",
					Type:     topodatapb.TabletType_PRIMARY,
				},
			},
			req: &vtctldatapb.ChangeTabletTypeRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				DbType: topodatapb.TabletType_RDONLY,
			},
			expected:  nil,
			shouldErr: true,
		},
		{
			name:  "primary promotions not allowed",
			cells: []string{"zone1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "ks",
					Shard:    "0",
					Type:     topodatapb.TabletType_REPLICA,
				}, {
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  101,
					},
					Keyspace: "ks",
					Shard:    "0",
					Type:     topodatapb.TabletType_PRIMARY,
				},
			},
			req: &vtctldatapb.ChangeTabletTypeRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				DbType: topodatapb.TabletType_PRIMARY,
			},
			expected:  nil,
			shouldErr: true,
		},
		{
			name:  "primary demotions not allowed",
			cells: []string{"zone1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "ks",
					Shard:    "0",
					Type:     topodatapb.TabletType_PRIMARY,
				},
			},
			req: &vtctldatapb.ChangeTabletTypeRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				DbType: topodatapb.TabletType_REPLICA,
			},
			expected:  nil,
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			ts := memorytopo.NewServer(ctx, tt.cells...)
			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, &testutil.TabletManagerClient{
				TopoServer: ts,
			}, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})

			testutil.AddTablets(ctx, t, ts, &testutil.AddTabletOptions{
				AlsoSetShardPrimary: true,
			}, tt.tablets...)

			resp, err := vtctld.ChangeTabletType(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, tt.expected, resp)

			// If we are testing a dry-run, then the tablet in the actual
			// topo should match the BeforeTablet in the response. Otherwise,
			// the tablet in the actual topo should match the AfterTablet in
			// the response.
			expectedRealType := resp.AfterTablet.Type
			msg := "ChangeTabletType did not cause topo update"
			if tt.req.DryRun {
				expectedRealType = resp.BeforeTablet.Type
				msg = "dryrun type change resulted in real type change"
			}

			tablet, err := ts.GetTablet(ctx, tt.req.TabletAlias)
			require.NoError(t, err,
				"could not load tablet %s from topo after type change %v -> %v [dryrun=%t]",
				topoproto.TabletAliasString(tt.req.TabletAlias),
				resp.BeforeTablet.Type,
				resp.AfterTablet.Type,
				resp.WasDryRun,
			)
			utils.MustMatch(t, expectedRealType, tablet.Type, msg)
		})
	}

	t.Run("tabletmanager failure", func(t *testing.T) {
		t.Parallel()

		ctx := t.Context()
		ts := memorytopo.NewServer(ctx, "zone1")
		vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, &testutil.TabletManagerClient{
			TopoServer: nil,
		}, func(ts *topo.Server) vtctlservicepb.VtctldServer {
			return NewVtctldServer(vtenv.NewTestEnv(), ts)
		})

		testutil.AddTablet(ctx, t, ts, &topodatapb.Tablet{
			Alias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  100,
			},
			Keyspace: "ks",
			Shard:    "0",
			Type:     topodatapb.TabletType_REPLICA,
		}, nil)
		testutil.AddTablet(ctx, t, ts, &topodatapb.Tablet{
			Alias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  101,
			},
			Keyspace: "ks",
			Shard:    "0",
			Type:     topodatapb.TabletType_PRIMARY,
		}, &testutil.AddTabletOptions{
			AlsoSetShardPrimary: true,
		})

		_, err := vtctld.ChangeTabletType(ctx, &vtctldatapb.ChangeTabletTypeRequest{
			TabletAlias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  100,
			},
			DbType: topodatapb.TabletType_RDONLY,
		})
		assert.Error(t, err)
	})
}

func TestCleanupSchemaMigration(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		tablets   []*topodatapb.Tablet
		tmc       *testutil.TabletManagerClient
		req       *vtctldatapb.CleanupSchemaMigrationRequest
		expected  *vtctldatapb.CleanupSchemaMigrationResponse
		shouldErr bool
	}{
		{
			tablets: []*topodatapb.Tablet{
				{
					Keyspace: "ks",
					Shard:    "-80",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type: topodatapb.TabletType_PRIMARY,
				},
				{
					Keyspace: "ks",
					Shard:    "80-",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  200,
					},
					Type: topodatapb.TabletType_PRIMARY,
				},
			},
			tmc: &testutil.TabletManagerClient{
				ExecuteQueryResults: map[string]struct {
					Response *querypb.QueryResult
					Error    error
				}{
					"zone1-0000000100": {
						Response: &querypb.QueryResult{
							RowsAffected: 1,
						},
					},
					"zone1-0000000200": {
						Response: &querypb.QueryResult{},
					},
				},
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000100": {},
					"zone1-0000000200": {},
				},
				ReloadSchemaResults: map[string]error{
					"zone1-0000000100": nil,
					"zone1-0000000200": nil,
				},
			},
			req: &vtctldatapb.CleanupSchemaMigrationRequest{
				Keyspace: "ks",
				Uuid:     "abc",
			},
			expected: &vtctldatapb.CleanupSchemaMigrationResponse{
				RowsAffectedByShard: map[string]uint64{
					"-80": 1,
					"80-": 0,
				},
			},
		},
		{
			name: "no shard primary",
			tablets: []*topodatapb.Tablet{
				{
					Keyspace: "ks",
					Shard:    "-80",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type: topodatapb.TabletType_PRIMARY,
				},
				{
					Keyspace: "ks",
					Shard:    "80-",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  200,
					},
					Type: topodatapb.TabletType_REPLICA,
				},
			},
			tmc: &testutil.TabletManagerClient{
				ExecuteQueryResults: map[string]struct {
					Response *querypb.QueryResult
					Error    error
				}{
					"zone1-0000000100": {
						Response: &querypb.QueryResult{},
					},
					"zone1-0000000200": {
						Response: &querypb.QueryResult{},
					},
				},
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000100": {},
					"zone1-0000000200": {},
				},
				ReloadSchemaResults: map[string]error{
					"zone1-0000000100": nil,
					"zone1-0000000200": nil,
				},
			},
			req: &vtctldatapb.CleanupSchemaMigrationRequest{
				Keyspace: "ks",
				Uuid:     "abc",
			},
			shouldErr: true,
		},
		{
			name: "executeQuery failure",
			tablets: []*topodatapb.Tablet{
				{
					Keyspace: "ks",
					Shard:    "-80",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type: topodatapb.TabletType_PRIMARY,
				},
				{
					Keyspace: "ks",
					Shard:    "80-",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  200,
					},
					Type: topodatapb.TabletType_PRIMARY,
				},
			},
			tmc: &testutil.TabletManagerClient{
				ExecuteQueryResults: map[string]struct {
					Response *querypb.QueryResult
					Error    error
				}{
					"zone1-0000000100": {
						Error: assert.AnError,
					},
					"zone1-0000000200": {
						Response: &querypb.QueryResult{},
					},
				},
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000100": {},
					"zone1-0000000200": {},
				},
				ReloadSchemaResults: map[string]error{
					"zone1-0000000100": nil,
					"zone1-0000000200": nil,
				},
			},
			req: &vtctldatapb.CleanupSchemaMigrationRequest{
				Keyspace: "ks",
				Uuid:     "abc",
			},
			shouldErr: true,
		},
		// execute query failure
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			ts := memorytopo.NewServer(ctx, "zone1")

			testutil.AddTablets(ctx, t, ts, &testutil.AddTabletOptions{
				AlsoSetShardPrimary: true,
			}, test.tablets...)

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, test.tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})

			resp, err := vtctld.CleanupSchemaMigration(ctx, test.req)
			if test.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, test.expected, resp)
		})
	}
}

func TestForceCutOverSchemaMigration(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		tablets   []*topodatapb.Tablet
		tmc       *testutil.TabletManagerClient
		req       *vtctldatapb.ForceCutOverSchemaMigrationRequest
		expected  *vtctldatapb.ForceCutOverSchemaMigrationResponse
		shouldErr bool
	}{
		{
			tablets: []*topodatapb.Tablet{
				{
					Keyspace: "ks",
					Shard:    "-80",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type: topodatapb.TabletType_PRIMARY,
				},
				{
					Keyspace: "ks",
					Shard:    "80-",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  200,
					},
					Type: topodatapb.TabletType_PRIMARY,
				},
			},
			tmc: &testutil.TabletManagerClient{
				ExecuteQueryResults: map[string]struct {
					Response *querypb.QueryResult
					Error    error
				}{
					"zone1-0000000100": {
						Response: &querypb.QueryResult{
							RowsAffected: 1,
						},
					},
					"zone1-0000000200": {
						Response: &querypb.QueryResult{},
					},
				},
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000100": {},
					"zone1-0000000200": {},
				},
				ReloadSchemaResults: map[string]error{
					"zone1-0000000100": nil,
					"zone1-0000000200": nil,
				},
			},
			req: &vtctldatapb.ForceCutOverSchemaMigrationRequest{
				Keyspace: "ks",
				Uuid:     "abc",
			},
			expected: &vtctldatapb.ForceCutOverSchemaMigrationResponse{
				RowsAffectedByShard: map[string]uint64{
					"-80": 1,
					"80-": 0,
				},
			},
		},
		{
			name: "no shard primary",
			tablets: []*topodatapb.Tablet{
				{
					Keyspace: "ks",
					Shard:    "-80",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type: topodatapb.TabletType_PRIMARY,
				},
				{
					Keyspace: "ks",
					Shard:    "80-",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  200,
					},
					Type: topodatapb.TabletType_REPLICA,
				},
			},
			tmc: &testutil.TabletManagerClient{
				ExecuteQueryResults: map[string]struct {
					Response *querypb.QueryResult
					Error    error
				}{
					"zone1-0000000100": {
						Response: &querypb.QueryResult{},
					},
					"zone1-0000000200": {
						Response: &querypb.QueryResult{},
					},
				},
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000100": {},
					"zone1-0000000200": {},
				},
				ReloadSchemaResults: map[string]error{
					"zone1-0000000100": nil,
					"zone1-0000000200": nil,
				},
			},
			req: &vtctldatapb.ForceCutOverSchemaMigrationRequest{
				Keyspace: "ks",
				Uuid:     "abc",
			},
			shouldErr: true,
		},
		{
			name: "executeQuery failure",
			tablets: []*topodatapb.Tablet{
				{
					Keyspace: "ks",
					Shard:    "-80",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type: topodatapb.TabletType_PRIMARY,
				},
				{
					Keyspace: "ks",
					Shard:    "80-",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  200,
					},
					Type: topodatapb.TabletType_PRIMARY,
				},
			},
			tmc: &testutil.TabletManagerClient{
				ExecuteQueryResults: map[string]struct {
					Response *querypb.QueryResult
					Error    error
				}{
					"zone1-0000000100": {
						Error: assert.AnError,
					},
					"zone1-0000000200": {
						Response: &querypb.QueryResult{},
					},
				},
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000100": {},
					"zone1-0000000200": {},
				},
				ReloadSchemaResults: map[string]error{
					"zone1-0000000100": nil,
					"zone1-0000000200": nil,
				},
			},
			req: &vtctldatapb.ForceCutOverSchemaMigrationRequest{
				Keyspace: "ks",
				Uuid:     "abc",
			},
			shouldErr: true,
		},
		// execute query failure
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			ts := memorytopo.NewServer(ctx, "zone1")

			testutil.AddTablets(ctx, t, ts, &testutil.AddTabletOptions{
				AlsoSetShardPrimary: true,
			}, test.tablets...)

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, test.tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})

			resp, err := vtctld.ForceCutOverSchemaMigration(ctx, test.req)
			if test.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, test.expected, resp)
		})
	}
}

func TestCompleteSchemaMigration(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		tablets   []*topodatapb.Tablet
		tmc       *testutil.TabletManagerClient
		req       *vtctldatapb.CompleteSchemaMigrationRequest
		expected  *vtctldatapb.CompleteSchemaMigrationResponse
		shouldErr bool
	}{
		{
			tablets: []*topodatapb.Tablet{
				{
					Keyspace: "ks",
					Shard:    "-80",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type: topodatapb.TabletType_PRIMARY,
				},
				{
					Keyspace: "ks",
					Shard:    "80-",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  200,
					},
					Type: topodatapb.TabletType_PRIMARY,
				},
			},
			tmc: &testutil.TabletManagerClient{
				ExecuteQueryResults: map[string]struct {
					Response *querypb.QueryResult
					Error    error
				}{
					"zone1-0000000100": {
						Response: &querypb.QueryResult{
							RowsAffected: 1,
						},
					},
					"zone1-0000000200": {
						Response: &querypb.QueryResult{},
					},
				},
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000100": {},
					"zone1-0000000200": {},
				},
				ReloadSchemaResults: map[string]error{
					"zone1-0000000100": nil,
					"zone1-0000000200": nil,
				},
			},
			req: &vtctldatapb.CompleteSchemaMigrationRequest{
				Keyspace: "ks",
				Uuid:     "abc",
			},
			expected: &vtctldatapb.CompleteSchemaMigrationResponse{
				RowsAffectedByShard: map[string]uint64{
					"-80": 1,
					"80-": 0,
				},
			},
		},
		{
			name: "no shard primary",
			tablets: []*topodatapb.Tablet{
				{
					Keyspace: "ks",
					Shard:    "-80",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type: topodatapb.TabletType_PRIMARY,
				},
				{
					Keyspace: "ks",
					Shard:    "80-",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  200,
					},
					Type: topodatapb.TabletType_REPLICA,
				},
			},
			tmc: &testutil.TabletManagerClient{
				ExecuteQueryResults: map[string]struct {
					Response *querypb.QueryResult
					Error    error
				}{
					"zone1-0000000100": {
						Response: &querypb.QueryResult{},
					},
					"zone1-0000000200": {
						Response: &querypb.QueryResult{},
					},
				},
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000100": {},
					"zone1-0000000200": {},
				},
				ReloadSchemaResults: map[string]error{
					"zone1-0000000100": nil,
					"zone1-0000000200": nil,
				},
			},
			req: &vtctldatapb.CompleteSchemaMigrationRequest{
				Keyspace: "ks",
				Uuid:     "abc",
			},
			shouldErr: true,
		},
		{
			name: "executeQuery failure",
			tablets: []*topodatapb.Tablet{
				{
					Keyspace: "ks",
					Shard:    "-80",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type: topodatapb.TabletType_PRIMARY,
				},
				{
					Keyspace: "ks",
					Shard:    "80-",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  200,
					},
					Type: topodatapb.TabletType_PRIMARY,
				},
			},
			tmc: &testutil.TabletManagerClient{
				ExecuteQueryResults: map[string]struct {
					Response *querypb.QueryResult
					Error    error
				}{
					"zone1-0000000100": {
						Error: assert.AnError,
					},
					"zone1-0000000200": {
						Response: &querypb.QueryResult{},
					},
				},
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000100": {},
					"zone1-0000000200": {},
				},
				ReloadSchemaResults: map[string]error{
					"zone1-0000000100": nil,
					"zone1-0000000200": nil,
				},
			},
			req: &vtctldatapb.CompleteSchemaMigrationRequest{
				Keyspace: "ks",
				Uuid:     "abc",
			},
			shouldErr: true,
		},
		// execute query failure
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			ts := memorytopo.NewServer(ctx, "zone1")

			testutil.AddTablets(ctx, t, ts, &testutil.AddTabletOptions{
				AlsoSetShardPrimary: true,
			}, test.tablets...)

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, test.tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})

			resp, err := vtctld.CompleteSchemaMigration(ctx, test.req)
			if test.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, test.expected, resp)
		})
	}
}

func TestCreateKeyspace(t *testing.T) {
	t.Parallel()

	cells := []string{"zone1", "zone2", "zone3"}
	tests := []struct {
		name               string
		topo               map[string]*topodatapb.Keyspace
		vschemas           map[string]*topo.KeyspaceVSchemaInfo
		req                *vtctldatapb.CreateKeyspaceRequest
		expected           *vtctldatapb.CreateKeyspaceResponse
		shouldErr          bool
		vschemaShouldExist bool
		expectedVSchema    *topo.KeyspaceVSchemaInfo
	}{
		{
			name: "normal keyspace",
			topo: nil,
			req: &vtctldatapb.CreateKeyspaceRequest{
				Name: "testkeyspace",
				Type: topodatapb.KeyspaceType_NORMAL,
			},
			expected: &vtctldatapb.CreateKeyspaceResponse{
				Keyspace: &vtctldatapb.Keyspace{
					Name: "testkeyspace",
					Keyspace: &topodatapb.Keyspace{
						KeyspaceType: topodatapb.KeyspaceType_NORMAL,
					},
				},
			},
			vschemaShouldExist: true,
			expectedVSchema: &topo.KeyspaceVSchemaInfo{
				Name: "testkeyspace",
				Keyspace: &vschemapb.Keyspace{
					Sharded: false,
				},
			},
			shouldErr: false,
		},
		{
			name: "snapshot keyspace",
			topo: map[string]*topodatapb.Keyspace{
				"testkeyspace": {
					KeyspaceType: topodatapb.KeyspaceType_NORMAL,
				},
			},
			vschemas: map[string]*topo.KeyspaceVSchemaInfo{
				"testkeyspace": {
					Name: "testkeyspace",
					Keyspace: &vschemapb.Keyspace{
						Sharded: true,
						Vindexes: map[string]*vschemapb.Vindex{
							"h1": {
								Type: "hash",
							},
						},
					},
				},
			},
			req: &vtctldatapb.CreateKeyspaceRequest{
				Name:         "testsnapshot",
				Type:         topodatapb.KeyspaceType_SNAPSHOT,
				BaseKeyspace: "testkeyspace",
				SnapshotTime: &vttime.Time{
					Seconds: 1,
				},
			},
			expected: &vtctldatapb.CreateKeyspaceResponse{
				Keyspace: &vtctldatapb.Keyspace{
					Name: "testsnapshot",
					Keyspace: &topodatapb.Keyspace{
						KeyspaceType: topodatapb.KeyspaceType_SNAPSHOT,
						BaseKeyspace: "testkeyspace",
						SnapshotTime: &vttime.Time{
							Seconds: 1,
						},
					},
				},
			},
			vschemaShouldExist: true,
			expectedVSchema: &topo.KeyspaceVSchemaInfo{
				Name: "testkeyspace",
				Keyspace: &vschemapb.Keyspace{
					Sharded: true,
					Vindexes: map[string]*vschemapb.Vindex{
						"h1": {
							Type: "hash",
						},
					},
					RequireExplicitRouting: true,
				},
			},
			shouldErr: false,
		},
		{
			name: "snapshot keyspace with no base keyspace specified",
			topo: nil,
			req: &vtctldatapb.CreateKeyspaceRequest{
				Name:         "testsnapshot",
				Type:         topodatapb.KeyspaceType_SNAPSHOT,
				SnapshotTime: &vttime.Time{},
			},
			expected:  nil,
			shouldErr: true,
		},
		{
			name: "snapshot keyspace with no snapshot time",
			topo: nil,
			req: &vtctldatapb.CreateKeyspaceRequest{
				Name:         "testsnapshot",
				Type:         topodatapb.KeyspaceType_SNAPSHOT,
				BaseKeyspace: "testkeyspace",
			},
			expected:  nil,
			shouldErr: true,
		},
		{
			name: "snapshot keyspace with nonexistent base keyspace",
			topo: nil,
			req: &vtctldatapb.CreateKeyspaceRequest{
				Name:         "testsnapshot",
				Type:         topodatapb.KeyspaceType_SNAPSHOT,
				BaseKeyspace: "testkeyspace",
				SnapshotTime: &vttime.Time{Seconds: 100},
			},
			expected: &vtctldatapb.CreateKeyspaceResponse{
				Keyspace: &vtctldatapb.Keyspace{
					Name: "testsnapshot",
					Keyspace: &topodatapb.Keyspace{
						KeyspaceType: topodatapb.KeyspaceType_SNAPSHOT,
						BaseKeyspace: "testkeyspace",
						SnapshotTime: &vttime.Time{Seconds: 100},
					},
				},
			},
			vschemaShouldExist: true,
			expectedVSchema: &topo.KeyspaceVSchemaInfo{
				Name: "testsnapshot",
				Keyspace: &vschemapb.Keyspace{
					Sharded:                false,
					RequireExplicitRouting: true,
				},
			},
			shouldErr: false,
		},
		{
			name: "invalid keyspace type",
			topo: nil,
			req: &vtctldatapb.CreateKeyspaceRequest{
				Name: "badkeyspacetype",
				Type: 10000000,
			},
			expected:  nil,
			shouldErr: true,
		},
		{
			name: "keyspace exists/no force",
			topo: map[string]*topodatapb.Keyspace{
				"testkeyspace": {
					KeyspaceType: topodatapb.KeyspaceType_NORMAL,
				},
			},
			req: &vtctldatapb.CreateKeyspaceRequest{
				Name:  "testkeyspace",
				Type:  topodatapb.KeyspaceType_NORMAL,
				Force: false,
			},
			expected:  nil,
			shouldErr: true,
		},
		{
			name: "keyspace exists/force",
			topo: map[string]*topodatapb.Keyspace{
				"testkeyspace": {
					KeyspaceType: topodatapb.KeyspaceType_NORMAL,
				},
			},
			req: &vtctldatapb.CreateKeyspaceRequest{
				Name:  "testkeyspace",
				Type:  topodatapb.KeyspaceType_NORMAL,
				Force: true,
			},
			expected: &vtctldatapb.CreateKeyspaceResponse{
				Keyspace: &vtctldatapb.Keyspace{
					Name: "testkeyspace",
					Keyspace: &topodatapb.Keyspace{
						KeyspaceType: topodatapb.KeyspaceType_NORMAL,
					},
				},
			},
			vschemaShouldExist: true,
			expectedVSchema: &topo.KeyspaceVSchemaInfo{
				Name: "testkeyspace",
				Keyspace: &vschemapb.Keyspace{
					Sharded: false,
				},
			},
			shouldErr: false,
		},
		{
			name: "allow empty vschema",
			topo: nil,
			req: &vtctldatapb.CreateKeyspaceRequest{
				Name:              "testkeyspace",
				Type:              topodatapb.KeyspaceType_NORMAL,
				AllowEmptyVSchema: true,
			},
			expected: &vtctldatapb.CreateKeyspaceResponse{
				Keyspace: &vtctldatapb.Keyspace{
					Name: "testkeyspace",
					Keyspace: &topodatapb.Keyspace{
						KeyspaceType: topodatapb.KeyspaceType_NORMAL,
					},
				},
			},
			vschemaShouldExist: false,
			expectedVSchema:    nil,
			shouldErr:          false,
		},
		{
			name: "keyspace with durability policy specified",
			topo: nil,
			req: &vtctldatapb.CreateKeyspaceRequest{
				Name:             "testkeyspace",
				Type:             topodatapb.KeyspaceType_NORMAL,
				DurabilityPolicy: policy.DurabilitySemiSync,
			},
			expected: &vtctldatapb.CreateKeyspaceResponse{
				Keyspace: &vtctldatapb.Keyspace{
					Name: "testkeyspace",
					Keyspace: &topodatapb.Keyspace{
						KeyspaceType:     topodatapb.KeyspaceType_NORMAL,
						DurabilityPolicy: policy.DurabilitySemiSync,
					},
				},
			},
			vschemaShouldExist: true,
			expectedVSchema: &topo.KeyspaceVSchemaInfo{
				Name: "testkeyspace",
				Keyspace: &vschemapb.Keyspace{
					Sharded: false,
				},
			},
			shouldErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			if tt.req == nil {
				t.Skip("test not yet implemented")
			}

			ctx := t.Context()
			ts := memorytopo.NewServer(ctx, cells...)
			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})

			for name, ks := range tt.topo {
				testutil.AddKeyspace(ctx, t, ts, &vtctldatapb.Keyspace{
					Name:     name,
					Keyspace: ks,
				})
			}

			for name, vs := range tt.vschemas {
				require.NoError(t, ts.SaveVSchema(ctx, vs), "error in SaveVSchema(%v, %+v)", name, vs)
			}

			// Create the keyspace and make some assertions
			resp, err := vtctld.CreateKeyspace(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}
			require.NoError(t, err)
			testutil.AssertKeyspacesEqual(t, tt.expected.Keyspace, resp.Keyspace, "%+v\n%+v\n", tt.expected.Keyspace, resp.Keyspace)

			// Fetch the newly-created keyspace out of the topo and assert on it
			ks, err := ts.GetKeyspace(ctx, tt.req.Name)
			require.NoError(t, err, "cannot get keyspace %v after creating", tt.req.Name)
			require.NotNil(t, ks.Keyspace)

			actualKs := &vtctldatapb.Keyspace{
				Name:     tt.req.Name,
				Keyspace: ks.Keyspace,
			}
			testutil.AssertKeyspacesEqual(
				t,
				tt.expected.Keyspace,
				actualKs,
				"created keyspace %v does not match requested keyspace (name = %v) %v",
				actualKs,
				tt.expected.Keyspace,
			)

			// Finally, check the VSchema
			vs, err := ts.GetVSchema(ctx, tt.req.Name)
			if !tt.vschemaShouldExist {
				assert.True(t, topo.IsErrType(err, topo.NoNode), "vschema should not exist, but got other error = %v", err)
				return
			}
			require.NoError(t, err)
			require.True(t, proto.Equal(tt.expectedVSchema, vs), "expected vschema for %s: %+v, got: %+v", tt.req.Name, tt.expectedVSchema, vs)
		})
	}
}

func TestCreateShard(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		keyspaces []*vtctldatapb.Keyspace
		shards    []*vtctldatapb.Shard
		topoErr   error
		req       *vtctldatapb.CreateShardRequest
		expected  *vtctldatapb.CreateShardResponse
		shouldErr bool
	}{
		{
			name: "success",
			keyspaces: []*vtctldatapb.Keyspace{
				{
					Name:     "testkeyspace",
					Keyspace: &topodatapb.Keyspace{},
				},
			},
			shards:  nil,
			topoErr: nil,
			req: &vtctldatapb.CreateShardRequest{
				Keyspace:  "testkeyspace",
				ShardName: "-",
			},
			expected: &vtctldatapb.CreateShardResponse{
				Keyspace: &vtctldatapb.Keyspace{
					Name:     "testkeyspace",
					Keyspace: &topodatapb.Keyspace{},
				},
				Shard: &vtctldatapb.Shard{
					Keyspace: "testkeyspace",
					Name:     "-",
					Shard: &topodatapb.Shard{
						KeyRange:         &topodatapb.KeyRange{},
						IsPrimaryServing: true,
					},
				},
				ShardAlreadyExists: false,
			},
			shouldErr: false,
		},
		{
			name:      "include parent",
			keyspaces: nil,
			shards:    nil,
			topoErr:   nil,
			req: &vtctldatapb.CreateShardRequest{
				Keyspace:      "testkeyspace",
				ShardName:     "-",
				IncludeParent: true,
			},
			expected: &vtctldatapb.CreateShardResponse{
				Keyspace: &vtctldatapb.Keyspace{
					Name:     "testkeyspace",
					Keyspace: &topodatapb.Keyspace{},
				},
				Shard: &vtctldatapb.Shard{
					Keyspace: "testkeyspace",
					Name:     "-",
					Shard: &topodatapb.Shard{
						KeyRange:         &topodatapb.KeyRange{},
						IsPrimaryServing: true,
					},
				},
				ShardAlreadyExists: false,
			},
			shouldErr: false,
		},
		{
			name:      "keyspace does not exist",
			keyspaces: nil,
			shards:    nil,
			topoErr:   nil,
			req: &vtctldatapb.CreateShardRequest{
				Keyspace:  "testkeyspace",
				ShardName: "-",
			},
			expected:  nil,
			shouldErr: true,
		},
		{
			name: "include parent/keyspace exists/no force",
			keyspaces: []*vtctldatapb.Keyspace{
				{
					Name:     "testkeyspace",
					Keyspace: &topodatapb.Keyspace{},
				},
			},
			shards:  nil,
			topoErr: nil,
			req: &vtctldatapb.CreateShardRequest{
				Keyspace:      "testkeyspace",
				ShardName:     "-",
				IncludeParent: true,
			},
			expected:  nil,
			shouldErr: true,
		},
		{
			name: "include parent/keyspace exists/force",
			keyspaces: []*vtctldatapb.Keyspace{
				{
					Name:     "testkeyspace",
					Keyspace: &topodatapb.Keyspace{},
				},
			},
			shards:  nil,
			topoErr: nil,
			req: &vtctldatapb.CreateShardRequest{
				Keyspace:      "testkeyspace",
				ShardName:     "-",
				IncludeParent: true,
				Force:         true,
			},
			expected: &vtctldatapb.CreateShardResponse{
				Keyspace: &vtctldatapb.Keyspace{
					Name:     "testkeyspace",
					Keyspace: &topodatapb.Keyspace{},
				},
				Shard: &vtctldatapb.Shard{
					Keyspace: "testkeyspace",
					Name:     "-",
					Shard: &topodatapb.Shard{
						KeyRange:         &topodatapb.KeyRange{},
						IsPrimaryServing: true,
					},
				},
				ShardAlreadyExists: false,
			},
			shouldErr: false,
		},
		{
			name: "shard exists/no force",
			keyspaces: []*vtctldatapb.Keyspace{
				{
					Name:     "testkeyspace",
					Keyspace: &topodatapb.Keyspace{},
				},
			},
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
				},
			},
			topoErr: nil,
			req: &vtctldatapb.CreateShardRequest{
				Keyspace:  "testkeyspace",
				ShardName: "-",
			},
			expected:  nil,
			shouldErr: true,
		},
		{
			name: "shard exists/force",
			keyspaces: []*vtctldatapb.Keyspace{
				{
					Name:     "testkeyspace",
					Keyspace: &topodatapb.Keyspace{},
				},
			},
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
				},
			},
			topoErr: nil,
			req: &vtctldatapb.CreateShardRequest{
				Keyspace:  "testkeyspace",
				ShardName: "-",
				Force:     true,
			},
			expected: &vtctldatapb.CreateShardResponse{
				Keyspace: &vtctldatapb.Keyspace{
					Name:     "testkeyspace",
					Keyspace: &topodatapb.Keyspace{},
				},
				Shard: &vtctldatapb.Shard{
					Keyspace: "testkeyspace",
					Name:     "-",
					Shard: &topodatapb.Shard{
						KeyRange:         &topodatapb.KeyRange{},
						IsPrimaryServing: true,
					},
				},
				ShardAlreadyExists: true,
			},
			shouldErr: false,
		},
		{
			name: "topo is down",
			keyspaces: []*vtctldatapb.Keyspace{
				{
					Name:     "testkeyspace",
					Keyspace: &topodatapb.Keyspace{},
				},
			},
			shards:  nil,
			topoErr: assert.AnError,
			req: &vtctldatapb.CreateShardRequest{
				Keyspace:  "testkeyspace",
				ShardName: "-",
			},
			expected:  nil,
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if tt.req == nil {
				t.Skip("focusing on other tests")
			}

			ctx := t.Context()
			ts, topofactory := memorytopo.NewServerAndFactory(ctx, "zone1")
			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})

			for _, ks := range tt.keyspaces {
				testutil.AddKeyspace(ctx, t, ts, ks)
			}

			testutil.AddShards(ctx, t, ts, tt.shards...)

			if tt.topoErr != nil {
				topofactory.SetError(tt.topoErr)
			}

			resp, err := vtctld.CreateShard(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, tt.expected, resp)
		})
	}
}

func TestDeleteCellInfo(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	tests := []struct {
		name      string
		ts        *topo.Server
		req       *vtctldatapb.DeleteCellInfoRequest
		shouldErr bool
	}{
		{
			ts: memorytopo.NewServer(ctx, "zone1", "zone2"),
			req: &vtctldatapb.DeleteCellInfoRequest{
				Name: "zone2",
			},
		},
		{
			name: "cell does not exist",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			req: &vtctldatapb.DeleteCellInfoRequest{
				Name: "zone2",
			},
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, tt.ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			_, err := vtctld.DeleteCellInfo(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			ci, err := tt.ts.GetCellInfo(ctx, tt.req.Name, true)
			assert.True(t, topo.IsErrType(err, topo.NoNode), "expected cell %s to no longer exist; found %+v", tt.req.Name, ci)
		})
	}
}

func TestDeleteCellsAlias(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	tests := []struct {
		name      string
		ts        *topo.Server
		setup     func(ts *topo.Server) error
		req       *vtctldatapb.DeleteCellsAliasRequest
		shouldErr bool
	}{
		{
			ts: memorytopo.NewServer(ctx, "zone1", "zone2"),
			setup: func(ts *topo.Server) error {
				return ts.CreateCellsAlias(ctx, "zone", &topodatapb.CellsAlias{
					Cells: []string{"zone1", "zone2"},
				})
			},
			req: &vtctldatapb.DeleteCellsAliasRequest{
				Name: "zone",
			},
		},
		{
			name: "alias does not exist",
			ts:   memorytopo.NewServer(ctx, "zone1", "zone2"),
			setup: func(ts *topo.Server) error {
				return ts.CreateCellsAlias(ctx, "zone_a", &topodatapb.CellsAlias{
					Cells: []string{"zone1", "zone2"},
				})
			},
			req: &vtctldatapb.DeleteCellsAliasRequest{
				Name: "zone_b",
			},
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.setup != nil {
				err := tt.setup(tt.ts)
				require.NoError(t, err, "test setup failed")
			}

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, tt.ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			_, err := vtctld.DeleteCellsAlias(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			ca, err := tt.ts.GetCellsAlias(ctx, tt.req.Name, true)
			assert.True(t, topo.IsErrType(err, topo.NoNode), "expected cell alias %s to no longer exist; found %+v", tt.req.Name, ca)
		})
	}
}

func TestDeleteKeyspace(t *testing.T) {
	t.Parallel()

	type testcase struct {
		name                       string
		keyspaces                  []*vtctldatapb.Keyspace
		shards                     []*vtctldatapb.Shard
		srvKeyspaces               map[string]map[string]*topodatapb.SrvKeyspace
		before                     func(t *testing.T, ctx context.Context, ts *topo.Server, tt testcase) (context.Context, func())
		topoErr                    error
		req                        *vtctldatapb.DeleteKeyspaceRequest
		expected                   *vtctldatapb.DeleteKeyspaceResponse
		expectedRemainingKeyspaces []string
		expectedRemainingShards    map[string][]string
		shouldErr                  bool
	}
	tests := []testcase{
		{
			name: "success",
			keyspaces: []*vtctldatapb.Keyspace{
				{
					Name:     "testkeyspace",
					Keyspace: &topodatapb.Keyspace{},
				},
			},
			shards:       nil,
			srvKeyspaces: nil,
			topoErr:      nil,
			req: &vtctldatapb.DeleteKeyspaceRequest{
				Keyspace: "testkeyspace",
			},
			expected:                   &vtctldatapb.DeleteKeyspaceResponse{},
			expectedRemainingKeyspaces: []string{},
			expectedRemainingShards:    map[string][]string{},
			shouldErr:                  false,
		},
		{
			name: "keyspace does not exist",
			keyspaces: []*vtctldatapb.Keyspace{
				{
					Name:     "otherkeyspace",
					Keyspace: &topodatapb.Keyspace{},
				},
			},
			shards:       nil,
			srvKeyspaces: nil,
			topoErr:      nil,
			req: &vtctldatapb.DeleteKeyspaceRequest{
				Keyspace: "testkeyspace",
			},
			expected:                   nil,
			expectedRemainingKeyspaces: []string{"otherkeyspace"},
			expectedRemainingShards: map[string][]string{
				"otherkeyspace": nil,
			},
			shouldErr: true,
		},
		{
			name: "keyspace has shards/Recursive=false",
			keyspaces: []*vtctldatapb.Keyspace{
				{
					Name:     "testkeyspace",
					Keyspace: &topodatapb.Keyspace{},
				},
			},
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-80",
				},
				{
					Keyspace: "testkeyspace",
					Name:     "80-",
				},
			},
			srvKeyspaces: nil,
			topoErr:      nil,
			req: &vtctldatapb.DeleteKeyspaceRequest{
				Keyspace: "testkeyspace",
			},
			expected:                   nil,
			expectedRemainingKeyspaces: []string{"testkeyspace"},
			expectedRemainingShards: map[string][]string{
				"testkeyspace": {"-80", "80-"},
			},
			shouldErr: true,
		},
		{
			name: "keyspace has shards/Recursive=true",
			keyspaces: []*vtctldatapb.Keyspace{
				{
					Name:     "testkeyspace",
					Keyspace: &topodatapb.Keyspace{},
				},
			},
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-80",
				},
				{
					Keyspace: "testkeyspace",
					Name:     "80-",
				},
			},
			srvKeyspaces: nil,
			topoErr:      nil,
			req: &vtctldatapb.DeleteKeyspaceRequest{
				Keyspace:  "testkeyspace",
				Recursive: true,
			},
			expected:                   &vtctldatapb.DeleteKeyspaceResponse{},
			expectedRemainingKeyspaces: []string{},
			expectedRemainingShards:    map[string][]string{},
			shouldErr:                  false,
		},
		// Not sure how to force this case because we always pass
		// (Recursive=true, EvenIfServing=true) so anything short of "topo
		// server is down" won't fail, and "topo server is down" will cause us
		// to error before we even reach this point in the code, so, ¯\_(ツ)_/¯.
		// {
		// 	name: "recursive/cannot delete shard",
		// },
		{
			name: "topo error",
			keyspaces: []*vtctldatapb.Keyspace{
				{
					Name:     "testkeyspace",
					Keyspace: &topodatapb.Keyspace{},
				},
			},
			shards:       nil,
			srvKeyspaces: nil,
			topoErr:      assert.AnError,
			req: &vtctldatapb.DeleteKeyspaceRequest{
				Keyspace: "testkeyspace",
			},
			expected:                   nil,
			expectedRemainingKeyspaces: []string{"testkeyspace"},
			expectedRemainingShards: map[string][]string{
				"testkeyspace": nil,
			},
			shouldErr: true,
		},
		{
			name: "keyspace is locked",
			keyspaces: []*vtctldatapb.Keyspace{
				{
					Name:     "testkeyspace",
					Keyspace: &topodatapb.Keyspace{},
				},
			},
			shards:       nil,
			srvKeyspaces: nil,
			topoErr:      nil,
			before: func(t *testing.T, ctx context.Context, ts *topo.Server, tt testcase) (context.Context, func()) {
				lctx, unlock, err := ts.LockKeyspace(ctx, tt.req.Keyspace, "test.DeleteKeyspace")
				require.NoError(t, err, "failed to lock keyspace %s before test", tt.req.Keyspace)
				return lctx, func() {
					unlock(&err)
					if !topo.IsErrType(err, topo.NoNode) {
						assert.NoError(t, err, "error while unlocking keyspace %s after test", tt.req.Keyspace)
					}
				}
			},
			req: &vtctldatapb.DeleteKeyspaceRequest{
				Keyspace: "testkeyspace",
			},
			expected:                   nil,
			expectedRemainingKeyspaces: []string{"testkeyspace"},
			expectedRemainingShards: map[string][]string{
				"testkeyspace": nil,
			},
			shouldErr: true,
		},
		{
			name: "keyspace is locked with force",
			keyspaces: []*vtctldatapb.Keyspace{
				{
					Name:     "testkeyspace",
					Keyspace: &topodatapb.Keyspace{},
				},
			},
			shards:       nil,
			srvKeyspaces: nil,
			topoErr:      nil,
			before: func(t *testing.T, ctx context.Context, ts *topo.Server, tt testcase) (context.Context, func()) {
				lctx, unlock, err := ts.LockKeyspace(ctx, tt.req.Keyspace, "test.DeleteKeyspace")
				require.NoError(t, err, "failed to lock keyspace %s before test", tt.req.Keyspace)
				return lctx, func() {
					unlock(&err)
					if !topo.IsErrType(err, topo.NoNode) {
						assert.NoError(t, err, "error while unlocking keyspace %s after test", tt.req.Keyspace)
					}
				}
			},
			req: &vtctldatapb.DeleteKeyspaceRequest{
				Keyspace: "testkeyspace",
				Force:    true,
			},
			expected:                   &vtctldatapb.DeleteKeyspaceResponse{},
			expectedRemainingKeyspaces: nil,
			expectedRemainingShards:    nil,
			shouldErr:                  false,
		},
	}

	ctx := t.Context()

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cells := []string{"zone1", "zone2", "zone3"}

			ts, topofactory := memorytopo.NewServerAndFactory(ctx, cells...)
			defer ts.Close()
			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})

			testutil.AddKeyspaces(ctx, t, ts, tt.keyspaces...)
			testutil.AddShards(ctx, t, ts, tt.shards...)
			testutil.UpdateSrvKeyspaces(ctx, t, ts, tt.srvKeyspaces)

			if tt.topoErr != nil {
				topofactory.SetError(tt.topoErr)
			}

			defer func() {
				if tt.expectedRemainingKeyspaces == nil {
					return
				}

				topofactory.SetError(nil)

				keyspaces, err := ts.GetKeyspaces(ctx)
				require.NoError(t, err, "cannot get keyspaces names after DeleteKeyspace call")
				assert.ElementsMatch(t, tt.expectedRemainingKeyspaces, keyspaces)

				if tt.expectedRemainingShards == nil {
					return
				}

				remainingShards := make(map[string][]string, len(keyspaces))

				for _, ks := range keyspaces {
					shards, err := ts.GetShardNames(ctx, ks)
					require.NoError(t, err, "cannot get shard names for keyspace %s", ks)

					remainingShards[ks] = shards
				}

				utils.MustMatch(t, tt.expectedRemainingShards, remainingShards)
			}()

			if tt.before != nil {
				var after func()
				if ctx, after = tt.before(t, ctx, ts, tt); after != nil {
					defer after()
				}
			}

			requestCtx, requestCancel := context.WithTimeout(ctx, time.Millisecond*50)
			defer requestCancel()
			resp, err := vtctld.DeleteKeyspace(requestCtx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)

				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, tt.expected, resp)
		})
	}
}

func TestDeleteShards(t *testing.T) {
	t.Parallel()

	type testcase struct {
		name                    string
		shards                  []*vtctldatapb.Shard
		tablets                 []*topodatapb.Tablet
		replicationGraphs       []*topo.ShardReplicationInfo
		srvKeyspaces            map[string]map[string]*topodatapb.SrvKeyspace
		topoErr                 error
		before                  func(t *testing.T, ctx context.Context, ts *topo.Server, tt testcase) (context.Context, func())
		req                     *vtctldatapb.DeleteShardsRequest
		expected                *vtctldatapb.DeleteShardsResponse
		expectedRemainingShards []*vtctldatapb.Shard
		shouldErr               bool
	}
	tests := []testcase{
		{
			name: "success",
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
				},
			},
			tablets: nil,
			topoErr: nil,
			req: &vtctldatapb.DeleteShardsRequest{
				Shards: []*vtctldatapb.Shard{
					{
						Keyspace: "testkeyspace",
						Name:     "-",
					},
				},
			},
			expected:                &vtctldatapb.DeleteShardsResponse{},
			expectedRemainingShards: []*vtctldatapb.Shard{},
			shouldErr:               false,
		},
		{
			name:    "shard not found",
			shards:  nil,
			tablets: nil,
			topoErr: nil,
			req: &vtctldatapb.DeleteShardsRequest{
				Shards: []*vtctldatapb.Shard{
					{
						Keyspace: "testkeyspace",
						Name:     "-",
					},
				},
			},
			expected:  nil,
			shouldErr: true,
		},
		{
			name: "multiple shards",
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
				},
				{
					Keyspace: "otherkeyspace",
					Name:     "-80",
				},
				{
					Keyspace: "otherkeyspace",
					Name:     "80-",
				},
			},
			tablets: nil,
			topoErr: nil,
			req: &vtctldatapb.DeleteShardsRequest{
				Shards: []*vtctldatapb.Shard{
					{
						Keyspace: "testkeyspace",
						Name:     "-",
					},
					{
						Keyspace: "otherkeyspace",
						Name:     "-80",
					},
				},
			},
			expected: &vtctldatapb.DeleteShardsResponse{},
			expectedRemainingShards: []*vtctldatapb.Shard{
				{
					Keyspace: "otherkeyspace",
					Name:     "80-",
				},
			},
			shouldErr: false,
		},
		{
			name: "repeated shard",
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
				},
				{
					Keyspace: "otherkeyspace",
					Name:     "-",
				},
			},
			tablets: nil,
			topoErr: nil,
			req: &vtctldatapb.DeleteShardsRequest{
				Shards: []*vtctldatapb.Shard{
					{
						Keyspace: "testkeyspace",
						Name:     "-",
					},
					{
						Keyspace: "otherkeyspace",
						Name:     "-",
					},
					{
						Keyspace: "testkeyspace",
						Name:     "-",
					},
				},
			},
			expected:                &vtctldatapb.DeleteShardsResponse{},
			expectedRemainingShards: []*vtctldatapb.Shard{},
			shouldErr:               false,
		},
		{
			name: "topo is down",
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
				},
			},
			tablets: nil,
			topoErr: assert.AnError,
			req: &vtctldatapb.DeleteShardsRequest{
				Shards: []*vtctldatapb.Shard{
					{
						Keyspace: "testkeyspace",
						Name:     "-",
					},
				},
			},
			expected: nil,
			expectedRemainingShards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
				},
			},
			shouldErr: true,
		},
		{
			name: "shard is serving/EvenIfServing=false",
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
				},
			},
			tablets: nil,
			srvKeyspaces: map[string]map[string]*topodatapb.SrvKeyspace{
				"zone1": {
					"testkeyspace": &topodatapb.SrvKeyspace{
						Partitions: []*topodatapb.SrvKeyspace_KeyspacePartition{
							{
								ServedType: topodatapb.TabletType_PRIMARY,
								ShardReferences: []*topodatapb.ShardReference{
									{
										Name:     "-",
										KeyRange: &topodatapb.KeyRange{},
									},
								},
							},
						},
					},
				},
			},
			topoErr: nil,
			req: &vtctldatapb.DeleteShardsRequest{
				Shards: []*vtctldatapb.Shard{
					{
						Keyspace: "testkeyspace",
						Name:     "-",
					},
				},
			},
			expected: nil,
			expectedRemainingShards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
				},
			},
			shouldErr: true,
		},
		{
			name: "shard is serving/EvenIfServing=true",
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
				},
			},
			tablets: nil,
			srvKeyspaces: map[string]map[string]*topodatapb.SrvKeyspace{
				"zone1": {
					"testkeyspace": &topodatapb.SrvKeyspace{
						Partitions: []*topodatapb.SrvKeyspace_KeyspacePartition{
							{
								ServedType: topodatapb.TabletType_PRIMARY,
								ShardReferences: []*topodatapb.ShardReference{
									{
										Name:     "-",
										KeyRange: &topodatapb.KeyRange{},
									},
								},
							},
						},
					},
				},
			},
			topoErr: nil,
			req: &vtctldatapb.DeleteShardsRequest{
				Shards: []*vtctldatapb.Shard{
					{
						Keyspace: "testkeyspace",
						Name:     "-",
					},
				},
				EvenIfServing: true,
			},
			expected:                &vtctldatapb.DeleteShardsResponse{},
			expectedRemainingShards: []*vtctldatapb.Shard{},
			shouldErr:               false,
		},
		{
			name: "ShardReplication in topo",
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
				},
			},
			tablets: nil,
			replicationGraphs: []*topo.ShardReplicationInfo{
				topo.NewShardReplicationInfo(&topodatapb.ShardReplication{
					Nodes: []*topodatapb.ShardReplication_Node{
						{
							TabletAlias: &topodatapb.TabletAlias{
								Cell: "zone1",
								Uid:  100,
							},
						},
					},
				}, "zone1", "testkeyspace", "-"),
				topo.NewShardReplicationInfo(&topodatapb.ShardReplication{
					Nodes: []*topodatapb.ShardReplication_Node{
						{
							TabletAlias: &topodatapb.TabletAlias{
								Cell: "zone2",
								Uid:  200,
							},
						},
					},
				}, "zone2", "testkeyspace", "-"),
				topo.NewShardReplicationInfo(&topodatapb.ShardReplication{
					Nodes: []*topodatapb.ShardReplication_Node{
						{
							TabletAlias: &topodatapb.TabletAlias{
								Cell: "zone3",
								Uid:  300,
							},
						},
					},
				}, "zone3", "testkeyspace", "-"),
			},
			topoErr: nil,
			req: &vtctldatapb.DeleteShardsRequest{
				Shards: []*vtctldatapb.Shard{
					{
						Keyspace: "testkeyspace",
						Name:     "-",
					},
				},
			},
			expected:                &vtctldatapb.DeleteShardsResponse{},
			expectedRemainingShards: []*vtctldatapb.Shard{},
			shouldErr:               false,
		},
		{
			name: "shard has tablets/Recursive=false",
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
				},
			},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
			},
			topoErr: nil,
			req: &vtctldatapb.DeleteShardsRequest{
				Shards: []*vtctldatapb.Shard{
					{
						Keyspace: "testkeyspace",
						Name:     "-",
					},
				},
			},
			expected: nil,
			expectedRemainingShards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
				},
			},
			shouldErr: true,
		},
		{
			name: "shard has tablets/Recursive=true",
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
				},
			},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
			},
			topoErr: nil,
			req: &vtctldatapb.DeleteShardsRequest{
				Shards: []*vtctldatapb.Shard{
					{
						Keyspace: "testkeyspace",
						Name:     "-",
					},
				},
				Recursive: true,
			},
			expected:                &vtctldatapb.DeleteShardsResponse{},
			expectedRemainingShards: []*vtctldatapb.Shard{},
			shouldErr:               false,
		},
		{
			name: "tablets in topo belonging to other shard",
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-80",
				},
				{
					Keyspace: "testkeyspace",
					Name:     "80-",
				},
			},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "testkeyspace",
					Shard:    "80-",
				},
			},
			topoErr: nil,
			req: &vtctldatapb.DeleteShardsRequest{
				Shards: []*vtctldatapb.Shard{
					{
						Keyspace: "testkeyspace",
						Name:     "-80",
					},
				},
			},
			expected: &vtctldatapb.DeleteShardsResponse{},
			expectedRemainingShards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "80-",
				},
			},
			shouldErr: false,
		},
		{
			name: "shard is locked",
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
				},
			},
			tablets: nil,
			topoErr: nil,
			before: func(t *testing.T, ctx context.Context, ts *topo.Server, tt testcase) (context.Context, func()) {
				shard := tt.req.Shards[0]
				lctx, unlock, err := ts.LockShard(ctx, shard.Keyspace, shard.Name, "test.DeleteShard")
				require.NoError(t, err, "failed to lock shard %s/%s before test", shard.Keyspace, shard.Name)
				return lctx, func() {
					unlock(&err)
					if !topo.IsErrType(err, topo.NoNode) {
						assert.NoError(t, err, "error while unlocking shard %s/%s after test", shard.Keyspace, shard.Name)
					}
				}
			},
			req: &vtctldatapb.DeleteShardsRequest{
				Shards: []*vtctldatapb.Shard{
					{
						Keyspace: "testkeyspace",
						Name:     "-",
					},
				},
			},
			expected: nil,
			expectedRemainingShards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
				},
			},
			shouldErr: true,
		},
		{
			name: "shard is locked with force",
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
				},
			},
			tablets: nil,
			topoErr: nil,
			before: func(t *testing.T, ctx context.Context, ts *topo.Server, tt testcase) (context.Context, func()) {
				shard := tt.req.Shards[0]
				lctx, unlock, err := ts.LockShard(ctx, shard.Keyspace, shard.Name, "test.DeleteShard")
				require.NoError(t, err, "failed to lock shard %s/%s before test", shard.Keyspace, shard.Name)
				return lctx, func() {
					unlock(&err)
					if !topo.IsErrType(err, topo.NoNode) {
						assert.NoError(t, err, "error while unlocking shard %s/%s after test", shard.Keyspace, shard.Name)
					}
				}
			},
			req: &vtctldatapb.DeleteShardsRequest{
				Shards: []*vtctldatapb.Shard{
					{
						Keyspace: "testkeyspace",
						Name:     "-",
					},
				},
				Force: true,
			},
			expected:                &vtctldatapb.DeleteShardsResponse{},
			expectedRemainingShards: []*vtctldatapb.Shard{},
			shouldErr:               false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cells := []string{"zone1", "zone2", "zone3"}

			ctx := t.Context()

			ts, topofactory := memorytopo.NewServerAndFactory(ctx, cells...)
			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})

			testutil.AddShards(ctx, t, ts, tt.shards...)
			testutil.AddTablets(ctx, t, ts, nil, tt.tablets...)
			testutil.SetupReplicationGraphs(ctx, t, ts, tt.replicationGraphs...)
			testutil.UpdateSrvKeyspaces(ctx, t, ts, tt.srvKeyspaces)

			if tt.topoErr != nil {
				topofactory.SetError(tt.topoErr)
			}

			if tt.expectedRemainingShards != nil {
				defer func() {
					topofactory.SetError(nil)

					var actualShards []*vtctldatapb.Shard

					keyspaces, err := ts.GetKeyspaces(ctx)
					require.NoError(t, err, "cannot get keyspace names to check remaining shards")

					for _, ks := range keyspaces {
						shards, err := ts.GetShardNames(ctx, ks)
						require.NoError(t, err, "cannot get shard names for keyspace %s", ks)

						for _, shard := range shards {
							actualShards = append(actualShards, &vtctldatapb.Shard{
								Keyspace: ks,
								Name:     shard,
							})
						}
					}

					assert.ElementsMatch(t, tt.expectedRemainingShards, actualShards)
				}()
			}

			if tt.before != nil {
				var after func()
				if ctx, after = tt.before(t, ctx, ts, tt); after != nil {
					defer after()
				}
			}

			resp, err := vtctld.DeleteShards(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)

				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, tt.expected, resp)
		})
	}
}

func TestDeleteSrvKeyspace(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		vschemas  map[string]*vschemapb.SrvVSchema
		req       *vtctldatapb.DeleteSrvVSchemaRequest
		shouldErr bool
	}{
		{
			name: "success",
			vschemas: map[string]*vschemapb.SrvVSchema{
				"zone1": {
					Keyspaces: map[string]*vschemapb.Keyspace{
						"ks1": {},
						"ks2": {},
					},
					RoutingRules: &vschemapb.RoutingRules{Rules: []*vschemapb.RoutingRule{}},
				},
				"zone2": {
					Keyspaces: map[string]*vschemapb.Keyspace{
						"ks3": {},
					},
					RoutingRules: &vschemapb.RoutingRules{Rules: []*vschemapb.RoutingRule{}},
				},
			},
			req: &vtctldatapb.DeleteSrvVSchemaRequest{
				Cell: "zone2",
			},
		},
		{
			name: "cell not found",
			vschemas: map[string]*vschemapb.SrvVSchema{
				"zone1": {
					Keyspaces: map[string]*vschemapb.Keyspace{
						"ks1": {},
						"ks2": {},
					},
					RoutingRules: &vschemapb.RoutingRules{Rules: []*vschemapb.RoutingRule{}},
				},
				"zone2": {
					Keyspaces: map[string]*vschemapb.Keyspace{
						"ks3": {},
					},
					RoutingRules: &vschemapb.RoutingRules{Rules: []*vschemapb.RoutingRule{}},
				},
			},
			req: &vtctldatapb.DeleteSrvVSchemaRequest{
				Cell: "zone404",
			},
			shouldErr: true,
		},
		{
			name:      "empty cell argument",
			req:       &vtctldatapb.DeleteSrvVSchemaRequest{},
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cells := make([]string, 0, len(tt.vschemas))
			finalVSchemas := make(map[string]*vschemapb.SrvVSchema, len(tt.vschemas)) // the set of vschemas that should be left after the Delete
			for cell, vschema := range tt.vschemas {
				cells = append(cells, cell)

				if cell == tt.req.Cell {
					vschema = nil
				}

				finalVSchemas[cell] = vschema
			}

			ctx := t.Context()
			ts := memorytopo.NewServer(ctx, cells...)
			for cell, vschema := range tt.vschemas {
				err := ts.UpdateSrvVSchema(ctx, cell, vschema)
				require.NoError(t, err, "failed to update SrvVSchema in cell = %v, vschema = %+v", cell, vschema)
			}

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			_, err := vtctld.DeleteSrvVSchema(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)

			resp, err := vtctld.GetSrvVSchemas(ctx, &vtctldatapb.GetSrvVSchemasRequest{})
			require.NoError(t, err, "GetSrvVSchemas error")
			utils.MustMatch(t, resp.SrvVSchemas, finalVSchemas)
		})
	}
}

func TestDeleteTablets(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name                     string
		tablets                  []*topodatapb.Tablet
		shardFieldUpdates        map[string]func(*topo.ShardInfo) error
		lockedShards             []*vtctldatapb.Shard
		topoError                error
		req                      *vtctldatapb.DeleteTabletsRequest
		expected                 *vtctldatapb.DeleteTabletsResponse
		expectedRemainingTablets []*topodatapb.Tablet
		shouldErr                bool
	}{
		{
			name: "single replica",
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
			},
			lockedShards: nil,
			topoError:    nil,
			req: &vtctldatapb.DeleteTabletsRequest{
				TabletAliases: []*topodatapb.TabletAlias{
					{
						Cell: "zone1",
						Uid:  100,
					},
				},
			},
			expected:                 &vtctldatapb.DeleteTabletsResponse{},
			expectedRemainingTablets: []*topodatapb.Tablet{},
			shouldErr:                false,
		},
		{
			name: "single primary/no AllowPrimary",
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type:     topodatapb.TabletType_PRIMARY,
					Keyspace: "testkeyspace",
					Shard:    "-",
					PrimaryTermStartTime: &vttime.Time{
						Seconds:     100,
						Nanoseconds: 10,
					},
				},
			},
			lockedShards: nil,
			topoError:    nil,
			req: &vtctldatapb.DeleteTabletsRequest{
				TabletAliases: []*topodatapb.TabletAlias{
					{
						Cell: "zone1",
						Uid:  100,
					},
				},
			},
			expected:  nil,
			shouldErr: true,
		},
		{
			name: "single primary/with AllowPrimary",
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type:     topodatapb.TabletType_PRIMARY,
					Keyspace: "testkeyspace",
					Shard:    "-",
					PrimaryTermStartTime: &vttime.Time{
						Seconds:     100,
						Nanoseconds: 10,
					},
				},
			},
			lockedShards: nil,
			topoError:    nil,
			req: &vtctldatapb.DeleteTabletsRequest{
				TabletAliases: []*topodatapb.TabletAlias{
					{
						Cell: "zone1",
						Uid:  100,
					},
				},
				AllowPrimary: true,
			},
			expected:                 &vtctldatapb.DeleteTabletsResponse{},
			expectedRemainingTablets: []*topodatapb.Tablet{},
			shouldErr:                false,
		},
		{
			name: "multiple tablets",
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  101,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  102,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
			},
			lockedShards: nil,
			topoError:    nil,
			req: &vtctldatapb.DeleteTabletsRequest{
				TabletAliases: []*topodatapb.TabletAlias{
					{
						Cell: "zone1",
						Uid:  100,
					},
					{
						Cell: "zone1",
						Uid:  102,
					},
				},
			},
			expected: &vtctldatapb.DeleteTabletsResponse{},
			expectedRemainingTablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  101,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
			},
			shouldErr: false,
		},
		{
			name: "stale primary record",
			tablets: []*topodatapb.Tablet{
				{
					// The stale primary we're going to delete.
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type:     topodatapb.TabletType_PRIMARY,
					Keyspace: "testkeyspace",
					Shard:    "-",
					PrimaryTermStartTime: &vttime.Time{
						Seconds:     100,
						Nanoseconds: 10,
					},
				},
				{
					// The real shard primary, which we'll update in the shard
					// record below.
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  101,
					},
					Type:     topodatapb.TabletType_PRIMARY,
					Keyspace: "testkeyspace",
					Shard:    "-",
					PrimaryTermStartTime: &vttime.Time{
						Seconds:     1001,
						Nanoseconds: 101,
					},
				},
			},
			shardFieldUpdates: map[string]func(*topo.ShardInfo) error{
				"testkeyspace/-": func(si *topo.ShardInfo) error {
					si.PrimaryAlias = &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  101,
					}
					si.PrimaryTermStartTime = &vttime.Time{
						Seconds:     1001,
						Nanoseconds: 101,
					}

					return nil
				},
			},
			lockedShards: nil,
			topoError:    nil,
			req: &vtctldatapb.DeleteTabletsRequest{
				TabletAliases: []*topodatapb.TabletAlias{
					{
						Cell: "zone1",
						Uid:  100,
					},
				},
			},
			expected: &vtctldatapb.DeleteTabletsResponse{},
			expectedRemainingTablets: []*topodatapb.Tablet{
				{
					// The true shard primary still exists (phew!)
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  101,
					},
					Type:     topodatapb.TabletType_PRIMARY,
					Keyspace: "testkeyspace",
					Shard:    "-",
					PrimaryTermStartTime: &vttime.Time{
						Seconds:     1001,
						Nanoseconds: 101,
					},
				},
			},
			shouldErr: false,
		},
		{
			name: "tablet not found",
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
			},
			lockedShards: nil,
			topoError:    nil,
			req: &vtctldatapb.DeleteTabletsRequest{
				TabletAliases: []*topodatapb.TabletAlias{
					{
						Cell: "zone1",
						Uid:  200,
					},
				},
			},
			expected: nil,
			expectedRemainingTablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
			},
			shouldErr: true,
		},
		{
			name: "shard is locked",
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type:     topodatapb.TabletType_PRIMARY,
					Keyspace: "testkeyspace",
					Shard:    "-",
					PrimaryTermStartTime: &vttime.Time{
						Seconds:     100,
						Nanoseconds: 10,
					},
				},
			},
			lockedShards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
				},
			},
			topoError: nil,
			req: &vtctldatapb.DeleteTabletsRequest{
				TabletAliases: []*topodatapb.TabletAlias{
					{
						Cell: "zone1",
						Uid:  100,
					},
				},
				AllowPrimary: true,
			},
			expected: nil,
			expectedRemainingTablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type:     topodatapb.TabletType_PRIMARY,
					Keyspace: "testkeyspace",
					Shard:    "-",
					PrimaryTermStartTime: &vttime.Time{
						Seconds:     100,
						Nanoseconds: 10,
					},
				},
			},
			shouldErr: true,
		},
		{
			name: "another shard is locked",
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type:     topodatapb.TabletType_PRIMARY,
					Keyspace: "testkeyspace",
					Shard:    "-80",
					PrimaryTermStartTime: &vttime.Time{
						Seconds:     100,
						Nanoseconds: 10,
					},
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  200,
					},
					Type:     topodatapb.TabletType_PRIMARY,
					Keyspace: "testkeyspace",
					Shard:    "80-",
					PrimaryTermStartTime: &vttime.Time{
						Seconds:     200,
						Nanoseconds: 20,
					},
				},
			},
			lockedShards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "80-",
				},
			},
			topoError: nil,
			req: &vtctldatapb.DeleteTabletsRequest{
				TabletAliases: []*topodatapb.TabletAlias{
					{
						// testkeyspace/-80
						Cell: "zone1",
						Uid:  100,
					},
				},
				AllowPrimary: true,
			},
			expected: &vtctldatapb.DeleteTabletsResponse{},
			expectedRemainingTablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  200,
					},
					Type:     topodatapb.TabletType_PRIMARY,
					Keyspace: "testkeyspace",
					Shard:    "80-",
					PrimaryTermStartTime: &vttime.Time{
						Seconds:     200,
						Nanoseconds: 20,
					},
				},
			},
			shouldErr: false,
		},
		{
			name: "topo server is down",
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
			},
			lockedShards: nil,
			topoError:    assert.AnError,
			req: &vtctldatapb.DeleteTabletsRequest{
				TabletAliases: []*topodatapb.TabletAlias{
					{
						Cell: "zone1",
						Uid:  200,
					},
				},
			},
			expected: nil,
			expectedRemainingTablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
			},
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			if tt.req == nil {
				t.Skip("focusing on other tests")
			}

			ctx := t.Context()
			ts, topofactory := memorytopo.NewServerAndFactory(ctx, "zone1")
			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})

			// Setup tablets and shards
			testutil.AddTablets(ctx, t, ts, nil, tt.tablets...)

			for key, updateFn := range tt.shardFieldUpdates {
				ks, shard, err := topoproto.ParseKeyspaceShard(key)
				require.NoError(t, err, "bad keyspace/shard provided in shardFieldUpdates: %s", key)

				_, err = ts.UpdateShardFields(ctx, ks, shard, updateFn)
				require.NoError(t, err, "failed to update shard fields for %s", key)
			}

			// Set locks
			for _, shard := range tt.lockedShards {
				lctx, unlock, lerr := ts.LockShard(ctx, shard.Keyspace, shard.Name, "testing locked shard")
				require.NoError(t, lerr, "cannot lock shard %s/%s", shard.Keyspace, shard.Name)
				// unlock at the end of the test, we don't care about this error
				// value anymore
				defer unlock(&lerr)

				// we do, however, care that the lock context gets propagated
				// both to additional calls to lock, and to the actual RPC call.
				ctx = lctx
			}

			// Set errors
			if tt.topoError != nil {
				topofactory.SetError(tt.topoError)
			}

			checkRemainingTablets := func() {
				topofactory.SetError(nil)

				resp, err := vtctld.GetTablets(ctx, &vtctldatapb.GetTabletsRequest{})
				require.NoError(t, err, "cannot look up tablets from topo after issuing DeleteTablets request")
				utils.MustMatch(t, tt.expectedRemainingTablets, resp.Tablets)
			}

			// Run the test
			resp, err := vtctld.DeleteTablets(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)

				if tt.expectedRemainingTablets != nil {
					checkRemainingTablets()
				}

				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, tt.expected, resp)
			checkRemainingTablets()
		})
	}
}

// TestFillReparentResponseFromEvent exercises fillReparentResponseFromEvent,
// including the nil-pointer guards on each output parameter.
func TestFillReparentResponseFromEvent(t *testing.T) {
	t.Parallel()

	makeEv := func(keyspace, shard string, newPrimary *topodatapb.Tablet) *events.Reparent {
		ev := &events.Reparent{}
		ev.ShardInfo = *topo.NewShardInfo(keyspace, shard, &topodatapb.Shard{}, nil)
		ev.NewPrimary = newPrimary
		return ev
	}

	t.Run("nil ev is a no-op", func(t *testing.T) {
		t.Parallel()
		k, s := "ks", "-"
		var pp *topodatapb.TabletAlias
		fillReparentResponseFromEvent(&k, &s, &pp, nil)
		assert.Equal(t, "ks", k)
		assert.Equal(t, "-", s)
		assert.Nil(t, pp)
	})

	t.Run("nil keyspace pointer does not panic", func(t *testing.T) {
		t.Parallel()
		s := "-"
		var pp *topodatapb.TabletAlias
		assert.NotPanics(t, func() {
			fillReparentResponseFromEvent(nil, &s, &pp, makeEv("ks", "-", nil))
		})
		assert.Equal(t, "-", s) // shard still written
	})

	t.Run("nil shard pointer does not panic", func(t *testing.T) {
		t.Parallel()
		k := "ks"
		var pp *topodatapb.TabletAlias
		assert.NotPanics(t, func() {
			fillReparentResponseFromEvent(&k, nil, &pp, makeEv("ks", "-", nil))
		})
		assert.Equal(t, "ks", k) // keyspace still written
	})

	t.Run("nil promotedPrimary pointer does not panic", func(t *testing.T) {
		t.Parallel()
		k, s := "ks", "-"
		tablet := &topodatapb.Tablet{Alias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 100}}
		assert.NotPanics(t, func() {
			fillReparentResponseFromEvent(&k, &s, nil, makeEv("ks", "-", tablet))
		})
		assert.Equal(t, "ks", k)
		assert.Equal(t, "-", s)
	})

	t.Run("populates all fields when ev is fully populated", func(t *testing.T) {
		t.Parallel()
		k, s := "default", "0"
		var pp *topodatapb.TabletAlias
		tablet := &topodatapb.Tablet{Alias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 100}}
		fillReparentResponseFromEvent(&k, &s, &pp, makeEv("ks", "-", tablet))
		assert.Equal(t, "ks", k)
		assert.Equal(t, "-", s)
		assert.Equal(t, tablet.Alias, pp)
	})

	t.Run("preserves defaults when ShardInfo is zero-valued", func(t *testing.T) {
		t.Parallel()
		k, s := "ks", "-"
		var pp *topodatapb.TabletAlias
		fillReparentResponseFromEvent(&k, &s, &pp, &events.Reparent{}) // zero ShardInfo
		assert.Equal(t, "ks", k)
		assert.Equal(t, "-", s)
		assert.Nil(t, pp)
	})

	t.Run("zero ShardInfo early return skips promotedPrimary even if NewPrimary is set", func(t *testing.T) {
		t.Parallel()
		k, s := "ks", "-"
		var pp *topodatapb.TabletAlias
		ev := &events.Reparent{}
		ev.NewPrimary = &topodatapb.Tablet{Alias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 100}}
		fillReparentResponseFromEvent(&k, &s, &pp, ev)
		assert.Equal(t, "ks", k)
		assert.Equal(t, "-", s)
		assert.Nil(t, pp) // early return on nil Shard; NewPrimary not copied
	})
}

func TestEmergencyReparentShard(t *testing.T) {
	t.Parallel()

	ctx := t.Context()

	tests := []struct {
		name    string
		ts      *topo.Server
		tmc     tmclient.TabletManagerClient
		tablets []*topodatapb.Tablet

		req                 *vtctldatapb.EmergencyReparentShardRequest
		expected            *vtctldatapb.EmergencyReparentShardResponse
		expectEventsToOccur bool
		shouldErr           bool
	}{
		{
			name: "successful reparent",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type: topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: &vttime.Time{
						Seconds: 100,
					},
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  200,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  101,
					},
					Type:     topodatapb.TabletType_RDONLY,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
			},
			tmc: &testutil.TabletManagerClient{
				DemotePrimaryResults: map[string]struct {
					Status *replicationdatapb.PrimaryStatus
					Error  error
				}{
					"zone1-0000000100": {
						Status: &replicationdatapb.PrimaryStatus{
							Position: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
						},
					},
				},
				PopulateReparentJournalResults: map[string]error{
					"zone1-0000000200": nil,
				},
				PromoteReplicaResults: map[string]struct {
					Result string
					Error  error
				}{
					"zone1-0000000200": {},
				},
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000200": {},
				},
				SetReplicationSourceResults: map[string]error{
					"zone1-0000000100": nil,
					"zone1-0000000101": nil,
				},
				StopReplicationAndGetStatusResults: map[string]struct {
					StopStatus *replicationdatapb.StopReplicationStatus
					Error      error
				}{
					"zone1-0000000100": {
						Error: mysql.ErrNotReplica,
					},
					"zone1-0000000101": {
						Error: assert.AnError,
					},
					"zone1-0000000200": {
						StopStatus: &replicationdatapb.StopReplicationStatus{
							Before: &replicationdatapb.Status{IoState: int32(replication.ReplicationStateRunning), SqlState: int32(replication.ReplicationStateRunning)},
							After: &replicationdatapb.Status{
								SourceUuid:       "3E11FA47-71CA-11E1-9E33-C80AA9429562",
								RelayLogPosition: "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
								Position:         "MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
							},
						},
					},
				},
				WaitForPositionResults: map[string]map[string]error{
					"zone1-0000000100": {
						"MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5": nil,
					},
					"zone1-0000000200": {
						"MySQL56/3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5": nil,
					},
				},
			},
			req: &vtctldatapb.EmergencyReparentShardRequest{
				Keyspace: "testkeyspace",
				Shard:    "-",
				NewPrimary: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  200,
				},
				WaitReplicasTimeout: protoutil.DurationToProto(time.Millisecond * 10),
			},
			expected: &vtctldatapb.EmergencyReparentShardResponse{
				Keyspace: "testkeyspace",
				Shard:    "-",
				PromotedPrimary: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  200,
				},
			},
			expectEventsToOccur: true,
			shouldErr:           false,
		},
		{
			// Note: this is testing the error-handling done in
			// (*VtctldServer).EmergencyReparentShard, not the logic of an ERS.
			// That logic is tested in reparentutil, and not here. Therefore,
			// the simplest way to trigger a failure is to attempt an ERS on a
			// shard that does not exist.
			name:    "failed reparent",
			ts:      memorytopo.NewServer(ctx, "zone1"),
			tablets: nil,

			req: &vtctldatapb.EmergencyReparentShardRequest{
				Keyspace: "testkeyspace",
				Shard:    "-",
			},
			expectEventsToOccur: false,
			shouldErr:           true,
		},
		{
			name: "invalid WaitReplicasTimeout",
			req: &vtctldatapb.EmergencyReparentShardRequest{
				WaitReplicasTimeout: &vttime.Duration{
					Seconds: -1,
					Nanos:   1,
				},
			},
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			testutil.AddTablets(ctx, t, tt.ts, &testutil.AddTabletOptions{
				AlsoSetShardPrimary:  true,
				ForceSetShardPrimary: true,
				SkipShardCreation:    false,
			}, tt.tablets...)

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, tt.ts, tt.tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			resp, err := vtctld.EmergencyReparentShard(ctx, tt.req)

			// We defer this because we want to check in both error and non-
			// error cases, but after the main set of assertions for those
			// cases.
			defer func() {
				if !tt.expectEventsToOccur {
					testutil.AssertNoLogutilEventsOccurred(t, resp, "expected no events to occur during ERS")

					return
				}

				testutil.AssertLogutilEventsOccurred(t, resp, "expected events to occur during ERS")
			}()

			if tt.shouldErr {
				assert.Error(t, err)

				return
			}

			require.NoError(t, err)
			testutil.AssertEmergencyReparentShardResponsesEqual(t, tt.expected, resp)
		})
	}
}

// TestEmergencyReparentShardRequiredPosition checks that vtctld decodes the
// required position, with or without the flavor prefix, and gives it to ERS.
// No replica has the position, and ERS rejects the reparent.
func TestEmergencyReparentShardRequiredPosition(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	ts := memorytopo.NewServer(ctx, "zone1")
	tablets := []*topodatapb.Tablet{
		{
			Alias:                &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
			Type:                 topodatapb.TabletType_PRIMARY,
			PrimaryTermStartTime: &vttime.Time{Seconds: 100},
			Keyspace:             "testkeyspace",
			Shard:                "-",
		},
		{
			Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 200},
			Type:     topodatapb.TabletType_REPLICA,
			Keyspace: "testkeyspace",
			Shard:    "-",
		},
	}
	testutil.AddTablets(ctx, t, ts, &testutil.AddTabletOptions{
		AlsoSetShardPrimary:  true,
		ForceSetShardPrimary: true,
	}, tablets...)

	const received = "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"
	tmc := &testutil.TabletManagerClient{
		StopReplicationAndGetStatusResults: map[string]struct {
			StopStatus *replicationdatapb.StopReplicationStatus
			Error      error
		}{
			"zone1-0000000100": {Error: mysql.ErrNotReplica},
			"zone1-0000000200": {
				StopStatus: &replicationdatapb.StopReplicationStatus{
					Before: &replicationdatapb.Status{IoState: int32(replication.ReplicationStateRunning), SqlState: int32(replication.ReplicationStateRunning)},
					After: &replicationdatapb.Status{
						SourceUuid:       "3e11fa47-71ca-11e1-9e33-c80aa9429562",
						RelayLogPosition: received,
						Position:         received,
					},
				},
			},
		},
		// Leave every wait unconfigured. ERS must fail before any relay log wait.
		StartReplicationResults: map[string]error{"zone1-0000000200": nil},
	}
	vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
		return NewVtctldServer(vtenv.NewTestEnv(), ts)
	})

	const missing = "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-100"
	for _, tc := range []struct {
		name     string
		required string
	}{
		{name: "with flavor prefix", required: missing},
		{name: "bare GTID set", required: strings.TrimPrefix(missing, "MySQL56/")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := vtctld.EmergencyReparentShard(ctx, &vtctldatapb.EmergencyReparentShardRequest{
				Keyspace:            "testkeyspace",
				Shard:               "-",
				WaitReplicasTimeout: protoutil.DurationToProto(time.Millisecond * 10),
				RequiredPosition:    tc.required,
			})
			require.ErrorContains(t, err, "required position "+strings.TrimPrefix(missing, "MySQL56/"))
			assert.Equal(t, vtrpc.Code_FAILED_PRECONDITION, vterrors.Code(err))
		})
	}
}

// TestEmergencyReparentShardInvalidRequiredPosition checks validation before topology access.
func TestEmergencyReparentShardInvalidRequiredPosition(t *testing.T) {
	t.Parallel()

	// Leave topology and the tablet client nil. A reparent attempt panics,
	// and the recovered error fails the message check below.
	server := &VtctldServer{}
	resp, err := server.EmergencyReparentShard(t.Context(), &vtctldatapb.EmergencyReparentShardRequest{
		Keyspace:         "ks",
		Shard:            "0",
		RequiredPosition: "not-a-position",
	})
	require.ErrorContains(t, err, `invalid required position: invalid MySQL 5.6 GTID set ("not-a-position")`)
	assert.Equal(t, vtrpc.Code_INVALID_ARGUMENT, vterrors.Code(err))
	assert.Nil(t, resp)
}

// TestEmergencyReparentShardResponsePreservesReqOnEarlyFailure is a regression
// test for the case where reparentShardLocked returns an error before populating
// ev.ShardInfo. In that situation the response must still carry the keyspace/shard
// from the request rather than empty strings.
//
// The test injects a topo Get error on the shard data path (after the shard lock
// is acquired) so that GetShard fails before ev.ShardInfo is assigned. With the
// unfixed code this produces resp.Keyspace == "" and resp.Shard == "".
func TestEmergencyReparentShardResponsePreservesReqOnEarlyFailure(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	ts, factory := memorytopo.NewServerAndFactory(ctx, "zone1")

	testutil.AddTablets(ctx, t, ts, &testutil.AddTabletOptions{
		AlsoSetShardPrimary:  true,
		ForceSetShardPrimary: true,
	}, &topodatapb.Tablet{
		Alias: &topodatapb.TabletAlias{
			Cell: "zone1",
			Uid:  100,
		},
		Type: topodatapb.TabletType_PRIMARY,
		PrimaryTermStartTime: &vttime.Time{
			Seconds: 100,
		},
		Keyspace: "testkeyspace",
		Shard:    "-",
	})

	// Inject a failure on shard data reads after the shard is created. This causes
	// reparentShardLocked to fail at GetShard before ev.ShardInfo = *shardInfo is
	// reached, leaving ev.ShardInfo zero-valued while ev itself is non-nil.
	factory.AddOperationError(memorytopo.Get, `.*shards/-/Shard$`, topo.NewError(topo.NoNode, "injected"))

	vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, &testutil.TabletManagerClient{}, func(ts *topo.Server) vtctlservicepb.VtctldServer {
		return NewVtctldServer(vtenv.NewTestEnv(), ts)
	})

	resp, err := vtctld.EmergencyReparentShard(ctx, &vtctldatapb.EmergencyReparentShardRequest{
		Keyspace: "testkeyspace",
		Shard:    "-",
	})
	require.Error(t, err)
	require.NotNil(t, resp)
	testutil.AssertEmergencyReparentShardResponsesEqual(t, &vtctldatapb.EmergencyReparentShardResponse{
		Keyspace: "testkeyspace",
		Shard:    "-",
	}, resp)
}

func TestExecuteFetchAsApp(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		tablet    *topodatapb.Tablet
		tmc       *testutil.TabletManagerClient
		req       *vtctldatapb.ExecuteFetchAsAppRequest
		expected  *vtctldatapb.ExecuteFetchAsAppResponse
		shouldErr bool
	}{
		{
			name: "ok",
			tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			tmc: &testutil.TabletManagerClient{
				ExecuteFetchAsAppResults: map[string]struct {
					Response *querypb.QueryResult
					Error    error
				}{
					"zone1-0000000100": {
						Response: &querypb.QueryResult{
							InsertId: 100,
						},
					},
				},
			},
			req: &vtctldatapb.ExecuteFetchAsAppRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				Query: "select 1;",
			},
			expected: &vtctldatapb.ExecuteFetchAsAppResponse{
				Result: &querypb.QueryResult{
					InsertId: 100,
				},
			},
		},
		{
			name: "tablet not found",
			tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			tmc: &testutil.TabletManagerClient{
				ExecuteFetchAsAppResults: map[string]struct {
					Response *querypb.QueryResult
					Error    error
				}{
					"zone1-0000000100": {
						Response: &querypb.QueryResult{
							InsertId: 100,
						},
					},
				},
			},
			req: &vtctldatapb.ExecuteFetchAsAppRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  404,
				},
				Query: "select 1;",
			},
			shouldErr: true,
		},
		{
			name: "query error",
			tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			tmc: &testutil.TabletManagerClient{
				ExecuteFetchAsAppResults: map[string]struct {
					Response *querypb.QueryResult
					Error    error
				}{
					"zone1-0000000100": {
						Error: assert.AnError,
					},
				},
			},
			req: &vtctldatapb.ExecuteFetchAsAppRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				Query: "select 1;",
			},
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			ts := memorytopo.NewServer(ctx, "zone1")
			testutil.AddTablet(ctx, t, ts, tt.tablet, nil)

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, tt.tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			resp, err := vtctld.ExecuteFetchAsApp(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, tt.expected, resp)
		})
	}
}

func TestExecuteFetchAsDBA(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		tablet    *topodatapb.Tablet
		tmc       *testutil.TabletManagerClient
		req       *vtctldatapb.ExecuteFetchAsDBARequest
		expected  *vtctldatapb.ExecuteFetchAsDBAResponse
		shouldErr bool
	}{
		{
			name: "ok",
			tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			tmc: &testutil.TabletManagerClient{
				ExecuteFetchAsDbaResults: map[string]struct {
					Response *querypb.QueryResult
					Error    error
				}{
					"zone1-0000000100": {
						Response: &querypb.QueryResult{
							InsertId: 100,
						},
					},
				},
			},
			req: &vtctldatapb.ExecuteFetchAsDBARequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				Query: "select 1;",
			},
			expected: &vtctldatapb.ExecuteFetchAsDBAResponse{
				Result: &querypb.QueryResult{
					InsertId: 100,
				},
			},
		},
		{
			name: "tablet not found",
			tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			tmc: &testutil.TabletManagerClient{
				ExecuteFetchAsDbaResults: map[string]struct {
					Response *querypb.QueryResult
					Error    error
				}{
					"zone1-0000000100": {
						Response: &querypb.QueryResult{
							InsertId: 100,
						},
					},
				},
			},
			req: &vtctldatapb.ExecuteFetchAsDBARequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  404,
				},
				Query: "select 1;",
			},
			shouldErr: true,
		},
		{
			name: "query error",
			tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			tmc: &testutil.TabletManagerClient{
				ExecuteFetchAsDbaResults: map[string]struct {
					Response *querypb.QueryResult
					Error    error
				}{
					"zone1-0000000100": {
						Error: assert.AnError,
					},
				},
			},
			req: &vtctldatapb.ExecuteFetchAsDBARequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				Query: "select 1;",
			},
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			ts := memorytopo.NewServer(ctx, "zone1")
			testutil.AddTablet(ctx, t, ts, tt.tablet, nil)

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, tt.tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			resp, err := vtctld.ExecuteFetchAsDBA(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, tt.expected, resp)
		})
	}
}

func TestExecuteMultiFetchAsDBA(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		tablet    *topodatapb.Tablet
		tmc       *testutil.TabletManagerClient
		req       *vtctldatapb.ExecuteMultiFetchAsDBARequest
		expected  *vtctldatapb.ExecuteMultiFetchAsDBAResponse
		shouldErr bool
	}{
		{
			name: "ok",
			tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			tmc: &testutil.TabletManagerClient{
				ExecuteMultiFetchAsDbaResults: map[string]struct {
					Response []*querypb.QueryResult
					Error    error
				}{
					"zone1-0000000100": {
						Response: []*querypb.QueryResult{
							{InsertId: 100},
							{InsertId: 101},
						},
					},
				},
			},
			req: &vtctldatapb.ExecuteMultiFetchAsDBARequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				Sql: "select 1; select 2",
			},
			expected: &vtctldatapb.ExecuteMultiFetchAsDBAResponse{
				Results: []*querypb.QueryResult{
					{InsertId: 100},
					{InsertId: 101},
				},
			},
		},
		{
			name: "tablet not found",
			tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			tmc: &testutil.TabletManagerClient{
				ExecuteMultiFetchAsDbaResults: map[string]struct {
					Response []*querypb.QueryResult
					Error    error
				}{
					"zone1-0000000100": {
						Response: []*querypb.QueryResult{
							{InsertId: 100},
							{InsertId: 101},
						},
					},
				},
			},
			req: &vtctldatapb.ExecuteMultiFetchAsDBARequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  404,
				},
				Sql: "select 1; select 2;",
			},
			shouldErr: true,
		},
		{
			name: "query error",
			tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			tmc: &testutil.TabletManagerClient{
				ExecuteMultiFetchAsDbaResults: map[string]struct {
					Response []*querypb.QueryResult
					Error    error
				}{
					"zone1-0000000100": {
						Error: assert.AnError,
					},
				},
			},
			req: &vtctldatapb.ExecuteMultiFetchAsDBARequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				Sql: "select 1; select 2",
			},
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			ts := memorytopo.NewServer(ctx, "zone1")
			testutil.AddTablet(ctx, t, ts, tt.tablet, nil)

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, tt.tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			resp, err := vtctld.ExecuteMultiFetchAsDBA(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, tt.expected, resp)
		})
	}
}

func TestExecuteHook(t *testing.T) {
	t.Parallel()

	ctx := t.Context()

	tests := []struct {
		name      string
		ts        *topo.Server
		tmc       tmclient.TabletManagerClient
		tablets   []*topodatapb.Tablet
		req       *vtctldatapb.ExecuteHookRequest
		shouldErr bool
	}{
		{
			name: "ok",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc: &testutil.TabletManagerClient{
				ExecuteHookResults: map[string]struct {
					Response *hk.HookResult
					Error    error
				}{
					"zone1-0000000100": {
						Response: &hk.HookResult{},
					},
				},
			},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
				},
			},
			req: &vtctldatapb.ExecuteHookRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				TabletHookRequest: &tabletmanagerdatapb.ExecuteHookRequest{},
			},
		},
		{
			name: "nil hook request",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc: &testutil.TabletManagerClient{
				ExecuteHookResults: map[string]struct {
					Response *hk.HookResult
					Error    error
				}{
					"zone1-0000000100": {
						Response: &hk.HookResult{},
					},
				},
			},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
				},
			},
			req: &vtctldatapb.ExecuteHookRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				TabletHookRequest: nil,
			},
			shouldErr: true,
		},
		{
			name: "hook with slash",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc: &testutil.TabletManagerClient{
				ExecuteHookResults: map[string]struct {
					Response *hk.HookResult
					Error    error
				}{
					"zone1-0000000100": {
						Response: &hk.HookResult{},
					},
				},
			},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
				},
			},
			req: &vtctldatapb.ExecuteHookRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				TabletHookRequest: &tabletmanagerdatapb.ExecuteHookRequest{
					Name: "hooks/cannot/contain/slashes",
				},
			},
			shouldErr: true,
		},
		{
			name: "no such tablet",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc: &testutil.TabletManagerClient{
				ExecuteHookResults: map[string]struct {
					Response *hk.HookResult
					Error    error
				}{
					"zone1-0000000100": {
						Response: &hk.HookResult{},
					},
				},
			},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
				},
			},
			req: &vtctldatapb.ExecuteHookRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  404,
				},
				TabletHookRequest: &tabletmanagerdatapb.ExecuteHookRequest{},
			},
			shouldErr: true,
		},
		{
			name: "tablet hook failure",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc: &testutil.TabletManagerClient{
				ExecuteHookResults: map[string]struct {
					Response *hk.HookResult
					Error    error
				}{
					"zone1-0000000100": {
						Error: assert.AnError,
					},
				},
			},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
				},
			},
			req: &vtctldatapb.ExecuteHookRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				TabletHookRequest: &tabletmanagerdatapb.ExecuteHookRequest{},
			},
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			testutil.AddTablets(ctx, t, tt.ts, nil, tt.tablets...)
			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, tt.ts, tt.tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})

			_, err := vtctld.ExecuteHook(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			assert.NoError(t, err)
		})
	}
}

func TestGetUnresolvedTransactions(t *testing.T) {
	ks := "testkeyspace"
	shard1Target := &querypb.Target{
		Keyspace:   ks,
		Shard:      "-80",
		TabletType: topodatapb.TabletType_PRIMARY,
	}
	shard2Target := &querypb.Target{
		Keyspace:   ks,
		Shard:      "80-",
		TabletType: topodatapb.TabletType_PRIMARY,
	}

	tests := []struct {
		name      string
		tmc       *testutil.TabletManagerClient
		keyspace  string
		expected  []*querypb.TransactionMetadata
		shouldErr bool
	}{
		{
			name: "unresolved transaction on both shards",
			tmc: &testutil.TabletManagerClient{
				GetUnresolvedTransactionsResults: map[string][]*querypb.TransactionMetadata{
					"-80": {{Dtid: "aa", Participants: []*querypb.Target{shard2Target}}},
					"80-": {{Dtid: "bb", Participants: []*querypb.Target{shard1Target}}},
				},
			},
			keyspace: "testkeyspace",
			expected: []*querypb.TransactionMetadata{
				{Dtid: "aa", Participants: []*querypb.Target{shard2Target, shard1Target}},
				{Dtid: "bb", Participants: []*querypb.Target{shard1Target, shard2Target}},
			},
		},
		{
			name: "unresolved transaction on one shard",
			tmc: &testutil.TabletManagerClient{
				GetUnresolvedTransactionsResults: map[string][]*querypb.TransactionMetadata{
					"80-": {{Dtid: "bb", Participants: []*querypb.Target{shard1Target}}},
				},
			},
			keyspace: "testkeyspace",
			expected: []*querypb.TransactionMetadata{
				{Dtid: "bb", Participants: []*querypb.Target{shard1Target, shard2Target}},
			},
		},
		{
			name:      "keyspace not found",
			tmc:       &testutil.TabletManagerClient{},
			keyspace:  "unknown",
			shouldErr: true,
		},
	}

	tablets := []*topodatapb.Tablet{{
		Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
		Keyspace: ks,
		Shard:    "-80",
		Type:     topodatapb.TabletType_PRIMARY,
	}, {
		Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 200},
		Keyspace: ks,
		Shard:    "80-",
		Type:     topodatapb.TabletType_PRIMARY,
	}}
	ts := memorytopo.NewServer(t.Context(), "zone1")
	testutil.AddTablets(t.Context(), t, ts, &testutil.AddTabletOptions{AlsoSetShardPrimary: true}, tablets...)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, tt.tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			req := &vtctldatapb.GetUnresolvedTransactionsRequest{Keyspace: tt.keyspace}
			resp, err := vtctld.GetUnresolvedTransactions(ctx, req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			slices.SortFunc(resp.Transactions, func(a, b *querypb.TransactionMetadata) int {
				return strings.Compare(a.Dtid, b.Dtid)
			})
			utils.MustMatch(t, tt.expected, resp.Transactions)
		})
	}
}

func TestConcludeTransaction(t *testing.T) {
	ks := "testkeyspace"

	tests := []struct {
		name        string
		tmc         *testutil.TabletManagerClient
		dtid        string
		expErr      string
		participant []*querypb.Target
	}{{
		name:   "invalid dtid",
		tmc:    &testutil.TabletManagerClient{},
		dtid:   "dtid01",
		expErr: "invalid parts in dtid: dtid01",
	}, {
		name:   "invalid transaction id",
		tmc:    &testutil.TabletManagerClient{},
		dtid:   "ks:80-:013c",
		expErr: "invalid transaction id in dtid: ks:80-:013c",
	}, {
		name: "only dtid",
		tmc: &testutil.TabletManagerClient{
			ReadTransactionResult: map[string]*querypb.TransactionMetadata{
				"80-": {Dtid: "bb"},
			},
		},
		dtid: "testkeyspace:80-:1234",
	}, {
		name: "only dtid - empty metadata",
		tmc: &testutil.TabletManagerClient{
			ReadTransactionResult: map[string]*querypb.TransactionMetadata{},
		},
		dtid: "testkeyspace:80-:1234",
	}, {
		name:   "only dtid - fail",
		tmc:    &testutil.TabletManagerClient{},
		dtid:   "testkeyspace:80-:1234",
		expErr: "no ReadTransaction result on fake TabletManagerClient",
	}, {
		name:        "with participant",
		tmc:         &testutil.TabletManagerClient{},
		dtid:        "testkeyspace:80-:1234",
		participant: []*querypb.Target{{Keyspace: ks, Shard: "-80"}},
	}, {
		name:        "call error",
		tmc:         &testutil.TabletManagerClient{CallError: true},
		dtid:        "testkeyspace:80-:1234",
		participant: []*querypb.Target{{Keyspace: ks, Shard: "-80"}},
		expErr:      "blocked call for ConcludeTransaction on fake TabletManagerClient",
	}}

	tablets := []*topodatapb.Tablet{{
		Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
		Keyspace: ks,
		Shard:    "-80",
		Type:     topodatapb.TabletType_PRIMARY,
	}, {
		Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 200},
		Keyspace: ks,
		Shard:    "80-",
		Type:     topodatapb.TabletType_PRIMARY,
	}}
	ts := memorytopo.NewServer(t.Context(), "zone1")
	testutil.AddTablets(t.Context(), t, ts, &testutil.AddTabletOptions{AlsoSetShardPrimary: true}, tablets...)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, tt.tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			req := &vtctldatapb.ConcludeTransactionRequest{Dtid: tt.dtid, Participants: tt.participant}
			_, err := vtctld.ConcludeTransaction(ctx, req)
			if tt.expErr != "" {
				require.ErrorContains(t, err, tt.expErr)
				return
			}

			require.NoError(t, err)
		})
	}
}

func TestGetTransactionInfo(t *testing.T) {
	ks := "testkeyspace"
	tests := []struct {
		name       string
		tmc        *testutil.TabletManagerClient
		dtid       string
		expErr     string
		respWanted *vtctldatapb.GetTransactionInfoResponse
	}{
		{
			name:   "invalid dtid",
			tmc:    &testutil.TabletManagerClient{},
			dtid:   "dtid01",
			expErr: "invalid parts in dtid: dtid01",
		}, {
			name:   "invalid transaction id",
			tmc:    &testutil.TabletManagerClient{},
			dtid:   "ks:80-:013c",
			expErr: "invalid transaction id in dtid: ks:80-:013c",
		}, {
			name: "Success",
			tmc: &testutil.TabletManagerClient{
				ReadTransactionResult: map[string]*querypb.TransactionMetadata{
					"80-": {
						Dtid: "bb",
						Participants: []*querypb.Target{
							{Keyspace: ks, Shard: "-80", TabletType: topodatapb.TabletType_PRIMARY},
						},
					},
				},
				GetTransactionInfoResult: map[string]*tabletmanagerdatapb.GetTransactionInfoResponse{
					"-80": {
						State:      "FAILED",
						Statements: []string{"stmt1", "stmt2"},
					},
					"80-": {}, // Empty result is expected when the transaction has been resolved on that shard or if its the resource manager.
				},
			},
			dtid: "testkeyspace:80-:1234",
			respWanted: &vtctldatapb.GetTransactionInfoResponse{
				Metadata: &querypb.TransactionMetadata{
					Dtid: "bb",
					Participants: []*querypb.Target{
						{Keyspace: ks, Shard: "-80", TabletType: topodatapb.TabletType_PRIMARY},
						{Keyspace: ks, Shard: "80-", TabletType: topodatapb.TabletType_PRIMARY},
					},
				},
				ShardStates: []*vtctldatapb.ShardTransactionState{
					{
						Shard:      "-80",
						State:      "FAILED",
						Statements: []string{"stmt1", "stmt2"},
					},
					{
						Shard: "80-",
					},
				},
			},
		}, {
			name: "Success - empty metadata",
			tmc: &testutil.TabletManagerClient{
				ReadTransactionResult: map[string]*querypb.TransactionMetadata{},
			},
			dtid:       "testkeyspace:80-:1234",
			respWanted: nil, // We expected an empty response if the metadata is not found.
		},
	}

	tablets := []*topodatapb.Tablet{{
		Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
		Keyspace: ks,
		Shard:    "-80",
		Type:     topodatapb.TabletType_PRIMARY,
	}, {
		Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 200},
		Keyspace: ks,
		Shard:    "80-",
		Type:     topodatapb.TabletType_PRIMARY,
	}}
	ts := memorytopo.NewServer(t.Context(), "zone1")
	testutil.AddTablets(t.Context(), t, ts, &testutil.AddTabletOptions{AlsoSetShardPrimary: true}, tablets...)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, tt.tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			req := &vtctldatapb.GetTransactionInfoRequest{Dtid: tt.dtid}
			resp, err := vtctld.GetTransactionInfo(ctx, req)
			if tt.expErr != "" {
				require.ErrorContains(t, err, tt.expErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.respWanted, resp)
		})
	}
}

func TestFindAllShardsInKeyspace(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	ts := memorytopo.NewServer(ctx, "cell1")
	vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
		return NewVtctldServer(vtenv.NewTestEnv(), ts)
	})

	ks := &vtctldatapb.Keyspace{
		Name:     "testkeyspace",
		Keyspace: &topodatapb.Keyspace{},
	}
	testutil.AddKeyspace(ctx, t, ts, ks)

	si1, err := ts.GetOrCreateShard(ctx, ks.Name, "-80")
	require.NoError(t, err)
	si2, err := ts.GetOrCreateShard(ctx, ks.Name, "80-")
	require.NoError(t, err)

	resp, err := vtctld.FindAllShardsInKeyspace(ctx, &vtctldatapb.FindAllShardsInKeyspaceRequest{Keyspace: ks.Name})
	require.NoError(t, err)
	assert.NotNil(t, resp)

	expected := map[string]*vtctldatapb.Shard{
		"-80": {
			Keyspace: ks.Name,
			Name:     "-80",
			Shard:    si1.Shard,
		},
		"80-": {
			Keyspace: ks.Name,
			Name:     "80-",
			Shard:    si2.Shard,
		},
	}

	utils.MustMatch(t, expected, resp.Shards)

	_, err = vtctld.FindAllShardsInKeyspace(ctx, &vtctldatapb.FindAllShardsInKeyspaceRequest{Keyspace: "nothing"})
	assert.Error(t, err)
}

func TestGetBackups(t *testing.T) {
	ctx := t.Context()
	ts := memorytopo.NewServer(ctx)
	vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
		return NewVtctldServer(vtenv.NewTestEnv(), ts)
	})

	testutil.BackupStorage.Backups = map[string][]string{
		"testkeyspace/-": {"backup1", "backup2"},
	}

	expected := &vtctldatapb.GetBackupsResponse{
		Backups: []*mysqlctlpb.BackupInfo{
			{
				Directory: "testkeyspace/-",
				Name:      "backup1",
				Keyspace:  "testkeyspace",
				Shard:     "-",
			},
			{
				Directory: "testkeyspace/-",
				Name:      "backup2",
				Keyspace:  "testkeyspace",
				Shard:     "-",
			},
		},
	}

	resp, err := vtctld.GetBackups(ctx, &vtctldatapb.GetBackupsRequest{
		Keyspace: "testkeyspace",
		Shard:    "-",
	})
	require.NoError(t, err)
	utils.MustMatch(t, expected, resp)

	t.Run("no backupstorage", func(t *testing.T) {
		backupstorage.BackupStorageImplementation = "doesnotexist"
		defer func() { backupstorage.BackupStorageImplementation = testutil.BackupStorageImplementation }()

		_, err := vtctld.GetBackups(ctx, &vtctldatapb.GetBackupsRequest{
			Keyspace: "testkeyspace",
			Shard:    "-",
		})
		assert.Error(t, err)
	})

	t.Run("listbackups error", func(t *testing.T) {
		testutil.BackupStorage.ListBackupsError = assert.AnError
		defer func() { testutil.BackupStorage.ListBackupsError = nil }()

		_, err := vtctld.GetBackups(ctx, &vtctldatapb.GetBackupsRequest{
			Keyspace: "testkeyspace",
			Shard:    "-",
		})
		assert.Error(t, err)
	})

	t.Run("parsing times and aliases", func(t *testing.T) {
		testutil.BackupStorage.Backups["ks2/-80"] = []string{
			"2021-06-11.123456.zone1-101",
		}

		resp, err := vtctld.GetBackups(ctx, &vtctldatapb.GetBackupsRequest{
			Keyspace: "ks2",
			Shard:    "-80",
		})
		require.NoError(t, err)
		expected := &vtctldatapb.GetBackupsResponse{
			Backups: []*mysqlctlpb.BackupInfo{
				{
					Directory: "ks2/-80",
					Name:      "2021-06-11.123456.zone1-101",
					Keyspace:  "ks2",
					Shard:     "-80",
					Time:      protoutil.TimeToProto(time.Date(2021, time.June, 11, 12, 34, 56, 0, time.UTC)),
					TabletAlias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  101,
					},
				},
			},
		}
		utils.MustMatch(t, expected, resp)
	})

	t.Run("limiting", func(t *testing.T) {
		unlimited, err := vtctld.GetBackups(ctx, &vtctldatapb.GetBackupsRequest{
			Keyspace: "testkeyspace",
			Shard:    "-",
		})
		require.NoError(t, err)

		limited, err := vtctld.GetBackups(ctx, &vtctldatapb.GetBackupsRequest{
			Keyspace: "testkeyspace",
			Shard:    "-",
			Limit:    1,
		})
		require.NoError(t, err)

		assert.Len(t, limited.Backups, 1, "expected limited backups to have length 1")
		assert.Less(t, len(limited.Backups), len(unlimited.Backups), "expected limited backups to be less than unlimited")
		utils.MustMatch(t, limited.Backups[0], unlimited.Backups[len(unlimited.Backups)-1], "expected limiting to keep N most recent")
	})
}

func TestGetKeyspace(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	ts := memorytopo.NewServer(ctx, "cell1")
	vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
		return NewVtctldServer(vtenv.NewTestEnv(), ts)
	})

	expected := &vtctldatapb.GetKeyspaceResponse{
		Keyspace: &vtctldatapb.Keyspace{
			Name:     "testkeyspace",
			Keyspace: &topodatapb.Keyspace{},
		},
	}
	testutil.AddKeyspace(ctx, t, ts, expected.Keyspace)

	ks, err := vtctld.GetKeyspace(ctx, &vtctldatapb.GetKeyspaceRequest{Keyspace: expected.Keyspace.Name})
	require.NoError(t, err)
	utils.MustMatch(t, expected, ks)

	_, err = vtctld.GetKeyspace(ctx, &vtctldatapb.GetKeyspaceRequest{Keyspace: "notfound"})
	assert.Error(t, err)
}

func TestGetCellInfoNames(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	ts := memorytopo.NewServer(ctx, "cell1", "cell2", "cell3")
	vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
		return NewVtctldServer(vtenv.NewTestEnv(), ts)
	})

	resp, err := vtctld.GetCellInfoNames(ctx, &vtctldatapb.GetCellInfoNamesRequest{})
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"cell1", "cell2", "cell3"}, resp.Names)

	ts = memorytopo.NewServer(ctx)
	vtctld = testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
		return NewVtctldServer(vtenv.NewTestEnv(), ts)
	})

	resp, err = vtctld.GetCellInfoNames(ctx, &vtctldatapb.GetCellInfoNamesRequest{})
	require.NoError(t, err)
	assert.Empty(t, resp.Names)

	ts, topofactory := memorytopo.NewServerAndFactory(ctx, "cell1")
	vtctld = testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
		return NewVtctldServer(vtenv.NewTestEnv(), ts)
	})

	topofactory.SetError(assert.AnError)
	_, err = vtctld.GetCellInfoNames(ctx, &vtctldatapb.GetCellInfoNamesRequest{})
	assert.Error(t, err)
}

func TestGetCellInfo(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	ts := memorytopo.NewServer(ctx)
	vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
		return NewVtctldServer(vtenv.NewTestEnv(), ts)
	})

	expected := &topodatapb.CellInfo{
		ServerAddress: "example.com",
		Root:          "vitess",
	}
	input := expected.CloneVT()
	require.NoError(t, ts.CreateCellInfo(ctx, "cell1", input))

	resp, err := vtctld.GetCellInfo(ctx, &vtctldatapb.GetCellInfoRequest{Cell: "cell1"})
	require.NoError(t, err)
	utils.MustMatch(t, expected, resp.CellInfo)

	_, err = vtctld.GetCellInfo(ctx, &vtctldatapb.GetCellInfoRequest{Cell: "does_not_exist"})
	require.Error(t, err)

	_, err = vtctld.GetCellInfo(ctx, &vtctldatapb.GetCellInfoRequest{})
	assert.Error(t, err)
}

func TestGetCellsAliases(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	ts := memorytopo.NewServer(ctx, "c11", "c12", "c13", "c21", "c22")
	vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
		return NewVtctldServer(vtenv.NewTestEnv(), ts)
	})

	alias1 := &topodatapb.CellsAlias{
		Cells: []string{"c11", "c12", "c13"},
	}
	alias2 := &topodatapb.CellsAlias{
		Cells: []string{"c21", "c22"},
	}

	for i, alias := range []*topodatapb.CellsAlias{alias1, alias2} {
		input := alias.CloneVT()
		name := fmt.Sprintf("a%d", i+1)
		require.NoError(t, ts.CreateCellsAlias(ctx, name, input), "cannot create cells alias %d (idx = %d) = %+v", i+1, i, input)
	}

	expected := map[string]*topodatapb.CellsAlias{
		"a1": alias1,
		"a2": alias2,
	}

	resp, err := vtctld.GetCellsAliases(ctx, &vtctldatapb.GetCellsAliasesRequest{})
	require.NoError(t, err)
	utils.MustMatch(t, expected, resp.Aliases)

	ts, topofactory := memorytopo.NewServerAndFactory(ctx)
	vtctld = testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
		return NewVtctldServer(vtenv.NewTestEnv(), ts)
	})

	topofactory.SetError(assert.AnError)
	_, err = vtctld.GetCellsAliases(ctx, &vtctldatapb.GetCellsAliasesRequest{})
	assert.Error(t, err)
}

func TestGetFullStatus(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		cells      []string
		tablets    []*topodatapb.Tablet
		req        *vtctldatapb.GetFullStatusRequest
		serverUUID string
		shouldErr  bool
	}{
		{
			name:  "success",
			cells: []string{"zone1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "ks",
					Shard:    "0",
					Type:     topodatapb.TabletType_REPLICA,
				},
			},
			req: &vtctldatapb.GetFullStatusRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			serverUUID: "abcd",
			shouldErr:  false,
		},
		{
			name:  "tablet not found",
			cells: []string{"zone1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  200,
					},
					Keyspace: "ks",
					Shard:    "0",
					Type:     topodatapb.TabletType_REPLICA,
				},
			},
			req: &vtctldatapb.GetFullStatusRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			ts := memorytopo.NewServer(ctx, tt.cells...)
			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, &testutil.TabletManagerClient{
				TopoServer: ts,
				FullStatusResult: &replicationdatapb.FullStatus{
					ServerUuid: tt.serverUUID,
				},
			}, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})

			testutil.AddTablets(ctx, t, ts, &testutil.AddTabletOptions{
				AlsoSetShardPrimary: true,
			}, tt.tablets...)

			resp, err := vtctld.GetFullStatus(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, tt.serverUUID, resp.Status.ServerUuid)
		})
	}
}

func TestGetKeyspaces(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	ts, topofactory := memorytopo.NewServerAndFactory(ctx, "cell1")
	vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
		return NewVtctldServer(vtenv.NewTestEnv(), ts)
	})

	resp, err := vtctld.GetKeyspaces(ctx, &vtctldatapb.GetKeyspacesRequest{})
	require.NoError(t, err)
	assert.Empty(t, resp.Keyspaces)

	expected := []*vtctldatapb.Keyspace{
		{
			Name:     "ks1",
			Keyspace: &topodatapb.Keyspace{},
		},
		{
			Name:     "ks2",
			Keyspace: &topodatapb.Keyspace{},
		},
		{
			Name:     "ks3",
			Keyspace: &topodatapb.Keyspace{},
		},
	}
	for _, ks := range expected {
		testutil.AddKeyspace(ctx, t, ts, ks)
	}

	resp, err = vtctld.GetKeyspaces(ctx, &vtctldatapb.GetKeyspacesRequest{})
	require.NoError(t, err)
	utils.MustMatch(t, expected, resp.Keyspaces)

	topofactory.SetError(errors.New("error from toposerver"))

	_, err = vtctld.GetKeyspaces(ctx, &vtctldatapb.GetKeyspacesRequest{})
	assert.Error(t, err)
}

func TestGetPermissions(t *testing.T) {
	t.Parallel()

	testGetPermissionsReply := &tabletmanagerdatapb.Permissions{
		UserPermissions: []*tabletmanagerdatapb.UserPermission{
			{
				Host: "host1",
				User: "user1",
				Privileges: map[string]string{
					"create": "yes",
					"delete": "no",
				},
			},
		},
		DbPermissions: []*tabletmanagerdatapb.DbPermission{
			{
				Host: "host2",
				Db:   "db1",
				User: "user2",
				Privileges: map[string]string{
					"create": "no",
					"delete": "yes",
				},
			},
		},
	}
	tests := []struct {
		name      string
		tablets   []*topodatapb.Tablet
		tmc       testutil.TabletManagerClient
		req       *vtctldatapb.GetPermissionsRequest
		shouldErr bool
	}{
		{
			name: "ok",
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
				},
			},
			tmc: testutil.TabletManagerClient{
				GetPermissionsResults: map[string]struct {
					Permissions *tabletmanagerdatapb.Permissions
					Error       error
				}{
					"zone1-0000000100": {
						Permissions: testGetPermissionsReply,
						Error:       nil,
					},
				},
			},
			req: &vtctldatapb.GetPermissionsRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
		},
		{
			name: "no tablet",
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  404,
					},
				},
			},
			tmc: testutil.TabletManagerClient{
				GetPermissionsResults: map[string]struct {
					Permissions *tabletmanagerdatapb.Permissions
					Error       error
				}{
					"zone1-0000000100": {
						Permissions: testGetPermissionsReply,
						Error:       nil,
					},
				},
			},
			req: &vtctldatapb.GetPermissionsRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			shouldErr: true,
		},
		{
			name: "tmc call failed",
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
				},
			},
			tmc: testutil.TabletManagerClient{
				GetPermissionsResults: map[string]struct {
					Permissions *tabletmanagerdatapb.Permissions
					Error       error
				}{
					"zone1-0000000100": {
						Permissions: testGetPermissionsReply,
						Error:       assert.AnError,
					},
				},
			},
			req: &vtctldatapb.GetPermissionsRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()

			ts := memorytopo.NewServer(ctx, "zone1")
			testutil.AddTablets(ctx, t, ts, nil, tt.tablets...)

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, &tt.tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			resp, err := vtctld.GetPermissions(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}
			// we should expect same user and DB permissions as assigned
			assert.Equal(t, "host2", resp.Permissions.DbPermissions[0].Host)
			assert.Equal(t, "host1", resp.Permissions.UserPermissions[0].Host)

			require.NoError(t, err)
		})
	}
}

func TestGetRoutingRules(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		topoDown  bool
		rrIn      *vschemapb.RoutingRules
		expected  *vschemapb.RoutingRules
		shouldErr bool
	}{
		{
			name: "success",
			rrIn: &vschemapb.RoutingRules{
				Rules: []*vschemapb.RoutingRule{
					{
						FromTable: "t1",
						ToTables:  []string{"t2", "t3"},
					},
				},
			},
			expected: &vschemapb.RoutingRules{
				Rules: []*vschemapb.RoutingRule{
					{
						FromTable: "t1",
						ToTables:  []string{"t2", "t3"},
					},
				},
			},
		},
		{
			name:     "empty routing rules",
			rrIn:     nil,
			expected: &vschemapb.RoutingRules{},
		},
		{
			name:      "topo error",
			topoDown:  true,
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()

			ts, factory := memorytopo.NewServerAndFactory(ctx)
			if tt.rrIn != nil {
				err := ts.SaveRoutingRules(ctx, tt.rrIn)
				require.NoError(t, err, "could not save routing rules: %+v", tt.rrIn)
			}

			if tt.topoDown {
				factory.SetError(errors.New("topo down for testing"))
			}

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			resp, err := vtctld.GetRoutingRules(ctx, &vtctldatapb.GetRoutingRulesRequest{})
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, resp.RoutingRules, tt.expected)
		})
	}
}

func TestGetSchema(t *testing.T) {
	ctx := t.Context()
	ts := memorytopo.NewServer(ctx, "zone1")
	tmc := testutil.TabletManagerClient{
		GetSchemaResults: map[string]struct {
			Schema *tabletmanagerdatapb.SchemaDefinition
			Error  error
		}{},
	}
	vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, &tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
		return NewVtctldServer(vtenv.NewTestEnv(), ts)
	})

	validAlias := &topodatapb.TabletAlias{
		Cell: "zone1",
		Uid:  100,
	}
	testutil.AddTablet(ctx, t, ts, &topodatapb.Tablet{
		Alias: validAlias,
	}, nil)
	otherAlias := &topodatapb.TabletAlias{
		Cell: "zone1",
		Uid:  101,
	}
	testutil.AddTablet(ctx, t, ts, &topodatapb.Tablet{
		Alias: otherAlias,
	}, nil)

	// we need to run this on each test case or they will pollute each other
	setupSchema := func() {
		tmc.GetSchemaResults[topoproto.TabletAliasString(validAlias)] = struct {
			Schema *tabletmanagerdatapb.SchemaDefinition
			Error  error
		}{
			Schema: &tabletmanagerdatapb.SchemaDefinition{
				DatabaseSchema: "CREATE DATABASE vt_testkeyspace",
				TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
					{
						Name: "t1",
						Schema: `CREATE TABLE t1 (
	id int(11) not null,
	PRIMARY KEY (id)
);`,
						Type:       "BASE",
						Columns:    []string{"id"},
						DataLength: 100,
						RowCount:   50,
						Fields: []*querypb.Field{
							{
								Name: "id",
								Type: querypb.Type_INT32,
							},
						},
					},
				},
			},
			Error: nil,
		}
	}

	tests := []*struct {
		name      string
		req       *vtctldatapb.GetSchemaRequest
		expected  *vtctldatapb.GetSchemaResponse
		shouldErr bool
	}{
		{
			name: "normal path",
			req: &vtctldatapb.GetSchemaRequest{
				TabletAlias: validAlias,
			},
			expected: &vtctldatapb.GetSchemaResponse{
				Schema: &tabletmanagerdatapb.SchemaDefinition{
					DatabaseSchema: "CREATE DATABASE vt_testkeyspace",
					TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
						{
							Name: "t1",
							Schema: `CREATE TABLE t1 (
	id int(11) not null,
	PRIMARY KEY (id)
);`,
							Type:       "BASE",
							Columns:    []string{"id"},
							DataLength: 100,
							RowCount:   50,
							Fields: []*querypb.Field{
								{
									Name: "id",
									Type: querypb.Type_INT32,
								},
							},
						},
					},
				},
			},
			shouldErr: false,
		},
		{
			name: "table names only",
			req: &vtctldatapb.GetSchemaRequest{
				TabletAlias:    validAlias,
				TableNamesOnly: true,
			},
			expected: &vtctldatapb.GetSchemaResponse{
				Schema: &tabletmanagerdatapb.SchemaDefinition{
					DatabaseSchema: "CREATE DATABASE vt_testkeyspace",
					TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
						{
							Name: "t1",
						},
					},
				},
			},
			shouldErr: false,
		},
		{
			name: "table sizes only",
			req: &vtctldatapb.GetSchemaRequest{
				TabletAlias:    validAlias,
				TableSizesOnly: true,
			},
			expected: &vtctldatapb.GetSchemaResponse{
				Schema: &tabletmanagerdatapb.SchemaDefinition{
					DatabaseSchema: "CREATE DATABASE vt_testkeyspace",
					TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
						{
							Name:       "t1",
							Type:       "BASE",
							DataLength: 100,
							RowCount:   50,
						},
					},
				},
			},
			shouldErr: false,
		},
		{
			name: "table names take precedence over table sizes",
			req: &vtctldatapb.GetSchemaRequest{
				TabletAlias:    validAlias,
				TableNamesOnly: true,
				TableSizesOnly: true,
			},
			expected: &vtctldatapb.GetSchemaResponse{
				Schema: &tabletmanagerdatapb.SchemaDefinition{
					DatabaseSchema: "CREATE DATABASE vt_testkeyspace",
					TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
						{
							Name: "t1",
						},
					},
				},
			},
			shouldErr: false,
		},
		// error cases
		{
			name: "no tablet",
			req: &vtctldatapb.GetSchemaRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "notfound",
					Uid:  100,
				},
			},
			expected:  nil,
			shouldErr: true,
		},
		{
			name: "no schema",
			req: &vtctldatapb.GetSchemaRequest{
				TabletAlias: otherAlias,
			},
			expected:  nil,
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setupSchema()

			resp, err := vtctld.GetSchema(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, tt.expected, resp)
		})
	}
}

func TestGetSchemaMigrations(t *testing.T) {
	t.Parallel()

	convertNamedRowsToProto3Result := func(rows []sqltypes.RowNamedValues) *querypb.QueryResult {
		var (
			result                 sqltypes.Result
			fieldNames, fieldTypes []string
		)
		for i, row := range rows {
			var unnamedRow sqltypes.Row
			if i == 0 {
				// Add to fields if this is the first row
				for name, value := range row {
					fieldNames = append(fieldNames, name)
					fieldTypes = append(fieldTypes, strings.ToLower(querypb.Type_name[int32(value.Type())]))
				}
			}

			for _, name := range fieldNames {
				value, ok := row[name]
				if !ok {
					value = sqltypes.NULL
				}

				unnamedRow = append(unnamedRow, value)
			}

			result.Rows = append(result.Rows, unnamedRow)
		}

		result.Fields = sqltypes.MakeTestFields(strings.Join(fieldNames, "|"), strings.Join(fieldTypes, "|"))
		return sqltypes.ResultToProto3(&result)
	}

	tests := []struct {
		name         string
		tablets      []*topodatapb.Tablet
		rowsByTablet map[string][]sqltypes.RowNamedValues
		failTopo     bool
		req          *vtctldatapb.GetSchemaMigrationsRequest
		expected     *vtctldatapb.GetSchemaMigrationsResponse
		shouldErr    bool
	}{
		{
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "ks",
					Shard:    "-",
					Type:     topodatapb.TabletType_PRIMARY,
				},
			},
			rowsByTablet: map[string][]sqltypes.RowNamedValues{
				"zone1-0000000100": {
					map[string]sqltypes.Value{
						"migration_uuid": sqltypes.NewVarChar("uuid1"),
						"keyspace":       sqltypes.NewVarChar("ks"),
						"shard":          sqltypes.NewVarChar("-"),
						"strategy":       sqltypes.NewVarChar(schematools.SchemaMigrationStrategyName(vtctldatapb.SchemaMigration_ONLINE)),
					},
				},
			},
			req: &vtctldatapb.GetSchemaMigrationsRequest{
				Keyspace: "ks",
			},
			expected: &vtctldatapb.GetSchemaMigrationsResponse{
				Migrations: []*vtctldatapb.SchemaMigration{
					{
						Uuid:       "uuid1",
						Keyspace:   "ks",
						Shard:      "-",
						Strategy:   vtctldatapb.SchemaMigration_ONLINE,
						EtaSeconds: -1,
					},
				},
			},
		},
		{
			name: "bad uuid input",
			req: &vtctldatapb.GetSchemaMigrationsRequest{
				Uuid: "not-a-uuid",
			},
			shouldErr: true,
		},
		{
			name:     "gettablets failure",
			failTopo: true,
			req: &vtctldatapb.GetSchemaMigrationsRequest{
				Keyspace: "notfound",
			},
			shouldErr: true,
		},
		{
			name: "execute fetch failure",
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "ks",
					Shard:    "-",
					Type:     topodatapb.TabletType_PRIMARY,
				},
			},
			rowsByTablet: map[string][]sqltypes.RowNamedValues{
				"zone1-0000000100": nil,
			},
			req: &vtctldatapb.GetSchemaMigrationsRequest{
				Keyspace: "ks",
			},
			shouldErr: true,
		},
		{
			name: "bad row data",
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "ks",
					Shard:    "-",
					Type:     topodatapb.TabletType_PRIMARY,
				},
			},
			rowsByTablet: map[string][]sqltypes.RowNamedValues{
				"zone1-0000000100": {
					{"requested_timestamp": sqltypes.NewVarChar("invalid timestamp")},
				},
			},
			req: &vtctldatapb.GetSchemaMigrationsRequest{
				Keyspace: "ks",
			},
			shouldErr: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			tmc := &testutil.TabletManagerClient{
				ExecuteFetchAsDbaResults: make(map[string]struct {
					Response *querypb.QueryResult
					Error    error
				}, len(test.rowsByTablet)),
			}

			if test.rowsByTablet == nil {
				test.rowsByTablet = map[string][]sqltypes.RowNamedValues{}
			}
			for alias, rows := range test.rowsByTablet {
				switch rows {
				case nil:
					tmc.ExecuteFetchAsDbaResults[alias] = struct {
						Response *querypb.QueryResult
						Error    error
					}{
						Error: assert.AnError,
					}
				default:
					tmc.ExecuteFetchAsDbaResults[alias] = struct {
						Response *querypb.QueryResult
						Error    error
					}{
						Response: convertNamedRowsToProto3Result(rows),
					}
				}
			}

			cells := []string{"zone1", "zone2", "zone3"}

			ctx := t.Context()
			ts, factory := memorytopo.NewServerAndFactory(ctx, cells...)
			testutil.AddTablets(ctx, t, ts, &testutil.AddTabletOptions{AlsoSetShardPrimary: true}, test.tablets...)
			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})

			if test.failTopo {
				factory.SetError(assert.AnError)
			}

			resp, err := vtctld.GetSchemaMigrations(ctx, test.req)
			if test.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, test.expected, resp)
		})
	}
}

func TestGetShard(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		topo      []*vtctldatapb.Shard
		topoError error
		req       *vtctldatapb.GetShardRequest
		expected  *vtctldatapb.GetShardResponse
		shouldErr bool
	}{
		{
			name: "success",
			topo: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
				},
			},
			topoError: nil,
			req: &vtctldatapb.GetShardRequest{
				Keyspace:  "testkeyspace",
				ShardName: "-",
			},
			expected: &vtctldatapb.GetShardResponse{
				Shard: &vtctldatapb.Shard{
					Keyspace: "testkeyspace",
					Name:     "-",
					Shard: &topodatapb.Shard{
						KeyRange:         &topodatapb.KeyRange{},
						IsPrimaryServing: true,
					},
				},
			},
			shouldErr: false,
		},
		{
			name:      "shard not found",
			topo:      nil,
			topoError: nil,
			req: &vtctldatapb.GetShardRequest{
				Keyspace:  "testkeyspace",
				ShardName: "-",
			},
			shouldErr: true,
		},
		{
			name: "unavailable topo server",
			topo: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
				},
			},
			topoError: assert.AnError,
			req:       &vtctldatapb.GetShardRequest{},
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cells := []string{"zone1", "zone2", "zone3"}

			ctx := t.Context()
			ts, topofactory := memorytopo.NewServerAndFactory(ctx, cells...)
			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})

			testutil.AddShards(ctx, t, ts, tt.topo...)

			if tt.topoError != nil {
				topofactory.SetError(tt.topoError)
			}

			resp, err := vtctld.GetShard(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			utils.MustMatch(t, tt.expected, resp)
		})
	}
}

func TestGetShardReplication(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name                   string
		shardReplicationByCell map[string]map[string]map[string]*topodatapb.ShardReplication
		topoError              error
		req                    *vtctldatapb.GetShardReplicationRequest
		expected               *vtctldatapb.GetShardReplicationResponse
		shouldErr              bool
	}{
		{
			name: "success",
			shardReplicationByCell: map[string]map[string]map[string]*topodatapb.ShardReplication{
				"zone1": {
					"ks1": {
						"0": &topodatapb.ShardReplication{
							Nodes: []*topodatapb.ShardReplication_Node{
								{TabletAlias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 100}},
								{TabletAlias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 101}},
							},
						},
					},
				},
				"zone2": {
					"ks1": {
						"0": &topodatapb.ShardReplication{
							Nodes: []*topodatapb.ShardReplication_Node{
								{TabletAlias: &topodatapb.TabletAlias{Cell: "zone2", Uid: 200}},
								{TabletAlias: &topodatapb.TabletAlias{Cell: "zone2", Uid: 201}},
							},
						},
					},
				},
			},
			req: &vtctldatapb.GetShardReplicationRequest{
				Keyspace: "ks1",
				Shard:    "0",
			},
			expected: &vtctldatapb.GetShardReplicationResponse{
				ShardReplicationByCell: map[string]*topodatapb.ShardReplication{
					"zone1": {
						Nodes: []*topodatapb.ShardReplication_Node{
							{TabletAlias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 100}},
							{TabletAlias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 101}},
						},
					},
					"zone2": {
						Nodes: []*topodatapb.ShardReplication_Node{
							{TabletAlias: &topodatapb.TabletAlias{Cell: "zone2", Uid: 200}},
							{TabletAlias: &topodatapb.TabletAlias{Cell: "zone2", Uid: 201}},
						},
					},
				},
			},
		},
		{
			name: "cell filtering",
			shardReplicationByCell: map[string]map[string]map[string]*topodatapb.ShardReplication{
				"zone1": {
					"ks1": {
						"0": &topodatapb.ShardReplication{
							Nodes: []*topodatapb.ShardReplication_Node{
								{TabletAlias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 100}},
								{TabletAlias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 101}},
							},
						},
					},
				},
				"zone2": {
					"ks1": {
						"0": &topodatapb.ShardReplication{
							Nodes: []*topodatapb.ShardReplication_Node{
								{TabletAlias: &topodatapb.TabletAlias{Cell: "zone2", Uid: 200}},
								{TabletAlias: &topodatapb.TabletAlias{Cell: "zone2", Uid: 201}},
							},
						},
					},
				},
			},
			req: &vtctldatapb.GetShardReplicationRequest{
				Keyspace: "ks1",
				Shard:    "0",
				Cells:    []string{"zone2"},
			},
			expected: &vtctldatapb.GetShardReplicationResponse{
				ShardReplicationByCell: map[string]*topodatapb.ShardReplication{
					"zone2": {
						Nodes: []*topodatapb.ShardReplication_Node{
							{TabletAlias: &topodatapb.TabletAlias{Cell: "zone2", Uid: 200}},
							{TabletAlias: &topodatapb.TabletAlias{Cell: "zone2", Uid: 201}},
						},
					},
				},
			},
		},
		{
			name: "all cells topo down",
			shardReplicationByCell: map[string]map[string]map[string]*topodatapb.ShardReplication{
				"zone1": {
					"ks1": {
						"0": &topodatapb.ShardReplication{
							Nodes: []*topodatapb.ShardReplication_Node{
								{TabletAlias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 100}},
								{TabletAlias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 101}},
							},
						},
					},
				},
				"zone2": {
					"ks1": {
						"0": &topodatapb.ShardReplication{
							Nodes: []*topodatapb.ShardReplication_Node{
								{TabletAlias: &topodatapb.TabletAlias{Cell: "zone2", Uid: 200}},
								{TabletAlias: &topodatapb.TabletAlias{Cell: "zone2", Uid: 201}},
							},
						},
					},
				},
			},
			req: &vtctldatapb.GetShardReplicationRequest{
				Keyspace: "ks1",
				Shard:    "0",
			},
			topoError: errors.New("topo down for testing"),
			shouldErr: true,
		},
		{
			name: "cell filtering topo down",
			shardReplicationByCell: map[string]map[string]map[string]*topodatapb.ShardReplication{
				"zone1": {
					"ks1": {
						"0": &topodatapb.ShardReplication{
							Nodes: []*topodatapb.ShardReplication_Node{
								{TabletAlias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 100}},
								{TabletAlias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 101}},
							},
						},
					},
				},
				"zone2": {
					"ks1": {
						"0": &topodatapb.ShardReplication{
							Nodes: []*topodatapb.ShardReplication_Node{
								{TabletAlias: &topodatapb.TabletAlias{Cell: "zone2", Uid: 200}},
								{TabletAlias: &topodatapb.TabletAlias{Cell: "zone2", Uid: 201}},
							},
						},
					},
				},
			},
			req: &vtctldatapb.GetShardReplicationRequest{
				Keyspace: "ks1",
				Shard:    "0",
				Cells:    []string{"zone2"},
			},
			topoError: errors.New("topo down for testing"),
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cells := make([]string, 0, len(tt.shardReplicationByCell))
			for cell := range tt.shardReplicationByCell {
				cells = append(cells, cell)
			}

			ctx := t.Context()
			ts, factory := memorytopo.NewServerAndFactory(ctx, cells...)

			for cell, shardReplication := range tt.shardReplicationByCell {
				for ks, shardRepl := range shardReplication {
					for shard, repl := range shardRepl {
						err := ts.UpdateShardReplicationFields(ctx, cell, ks, shard, func(sr *topodatapb.ShardReplication) error {
							sr.Nodes = repl.Nodes
							return nil
						})
						require.NoError(t, err, "UpdateShardReplicationFields(%s, %s, %s, %+v) failed", cell, ks, shard, repl)
					}
				}
			}

			if tt.topoError != nil {
				factory.SetError(tt.topoError)
			}

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			resp, err := vtctld.GetShardReplication(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, tt.expected, resp)
		})
	}
}

func TestGetSrvKeyspaceNames(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name               string
		srvKeyspacesByCell map[string]map[string]*topodatapb.SrvKeyspace
		topoError          error
		req                *vtctldatapb.GetSrvKeyspaceNamesRequest
		expected           *vtctldatapb.GetSrvKeyspaceNamesResponse
		shouldErr          bool
	}{
		{
			name: "success",
			srvKeyspacesByCell: map[string]map[string]*topodatapb.SrvKeyspace{
				"zone1": {
					"ks1": {},
					"ks2": {},
				},
				"zone2": {
					"ks1": {},
				},
			},
			req: &vtctldatapb.GetSrvKeyspaceNamesRequest{},
			expected: &vtctldatapb.GetSrvKeyspaceNamesResponse{
				Names: map[string]*vtctldatapb.GetSrvKeyspaceNamesResponse_NameList{
					"zone1": {
						Names: []string{"ks1", "ks2"},
					},
					"zone2": {
						Names: []string{"ks1"},
					},
				},
			},
		},
		{
			name: "cell filtering",
			srvKeyspacesByCell: map[string]map[string]*topodatapb.SrvKeyspace{
				"zone1": {
					"ks1": {},
					"ks2": {},
				},
				"zone2": {
					"ks1": {},
				},
			},
			req: &vtctldatapb.GetSrvKeyspaceNamesRequest{
				Cells: []string{"zone2"},
			},
			expected: &vtctldatapb.GetSrvKeyspaceNamesResponse{
				Names: map[string]*vtctldatapb.GetSrvKeyspaceNamesResponse_NameList{
					"zone2": {
						Names: []string{"ks1"},
					},
				},
			},
		},
		{
			name: "all cells topo down",
			srvKeyspacesByCell: map[string]map[string]*topodatapb.SrvKeyspace{
				"zone1": {
					"ks1": {},
					"ks2": {},
				},
				"zone2": {
					"ks1": {},
				},
			},
			req:       &vtctldatapb.GetSrvKeyspaceNamesRequest{},
			topoError: errors.New("topo down for testing"),
			shouldErr: true,
		},
		{
			name: "cell filtering topo down",
			srvKeyspacesByCell: map[string]map[string]*topodatapb.SrvKeyspace{
				"zone1": {
					"ks1": {},
					"ks2": {},
				},
				"zone2": {
					"ks1": {},
				},
			},
			req: &vtctldatapb.GetSrvKeyspaceNamesRequest{
				Cells: []string{"zone2"},
			},
			topoError: errors.New("topo down for testing"),
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cells := make([]string, 0, len(tt.srvKeyspacesByCell))
			for cell := range tt.srvKeyspacesByCell {
				cells = append(cells, cell)
			}

			ctx := t.Context()
			ts, factory := memorytopo.NewServerAndFactory(ctx, cells...)

			for cell, srvKeyspaces := range tt.srvKeyspacesByCell {
				for ks, srvks := range srvKeyspaces {
					err := ts.UpdateSrvKeyspace(ctx, cell, ks, srvks)
					require.NoError(t, err, "UpdateSrvKeyspace(%s, %s, %+v) failed", cell, ks, srvks)
				}
			}

			if tt.topoError != nil {
				factory.SetError(tt.topoError)
			}

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			resp, err := vtctld.GetSrvKeyspaceNames(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			for _, names := range resp.Names {
				sort.Strings(names.Names)
			}
			for _, names := range tt.expected.Names {
				sort.Strings(names.Names)
			}
			utils.MustMatch(t, tt.expected, resp)
		})
	}
}

func TestGetSrvKeyspaces(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		cells        []string
		srvKeyspaces []*testutil.SrvKeyspace
		topoErr      error
		req          *vtctldatapb.GetSrvKeyspacesRequest
		expected     *vtctldatapb.GetSrvKeyspacesResponse
		shouldErr    bool
	}{
		{
			name:  "success",
			cells: []string{"zone1", "zone2"},
			srvKeyspaces: []*testutil.SrvKeyspace{
				{
					Cell:        "zone1",
					Keyspace:    "testkeyspace",
					SrvKeyspace: &topodatapb.SrvKeyspace{},
				},
				{
					Cell:        "zone2",
					Keyspace:    "testkeyspace",
					SrvKeyspace: &topodatapb.SrvKeyspace{},
				},
			},
			req: &vtctldatapb.GetSrvKeyspacesRequest{
				Keyspace: "testkeyspace",
			},
			expected: &vtctldatapb.GetSrvKeyspacesResponse{
				SrvKeyspaces: map[string]*topodatapb.SrvKeyspace{
					"zone1": {},
					"zone2": {},
				},
			},
			shouldErr: false,
		},
		{
			name:  "filtering by cell",
			cells: []string{"zone1", "zone2"},
			srvKeyspaces: []*testutil.SrvKeyspace{
				{
					Cell:        "zone1",
					Keyspace:    "testkeyspace",
					SrvKeyspace: &topodatapb.SrvKeyspace{},
				},
				{
					Cell:        "zone2",
					Keyspace:    "testkeyspace",
					SrvKeyspace: &topodatapb.SrvKeyspace{},
				},
			},
			req: &vtctldatapb.GetSrvKeyspacesRequest{
				Keyspace: "testkeyspace",
				Cells:    []string{"zone1"},
			},
			expected: &vtctldatapb.GetSrvKeyspacesResponse{
				SrvKeyspaces: map[string]*topodatapb.SrvKeyspace{
					"zone1": {},
				},
			},
			shouldErr: false,
		},
		{
			name:  "no srvkeyspace for single cell",
			cells: []string{"zone1", "zone2"},
			srvKeyspaces: []*testutil.SrvKeyspace{
				{
					Cell:        "zone1",
					Keyspace:    "testkeyspace",
					SrvKeyspace: &topodatapb.SrvKeyspace{},
				},
			},
			req: &vtctldatapb.GetSrvKeyspacesRequest{
				Keyspace: "testkeyspace",
			},
			expected: &vtctldatapb.GetSrvKeyspacesResponse{
				SrvKeyspaces: map[string]*topodatapb.SrvKeyspace{
					"zone1": {},
					"zone2": nil,
				},
			},
			shouldErr: false,
		},
		{
			name:  "error getting cell names",
			cells: []string{"zone1"},
			srvKeyspaces: []*testutil.SrvKeyspace{
				{
					Cell:        "zone1",
					Keyspace:    "testkeyspace",
					SrvKeyspace: &topodatapb.SrvKeyspace{},
				},
			},
			topoErr: assert.AnError,
			req: &vtctldatapb.GetSrvKeyspacesRequest{
				Keyspace: "testkeyspace",
			},
			shouldErr: true,
		},
		{
			name:  "error getting srvkeyspace",
			cells: []string{"zone1"},
			srvKeyspaces: []*testutil.SrvKeyspace{
				{
					Cell:        "zone1",
					Keyspace:    "testkeyspace",
					SrvKeyspace: &topodatapb.SrvKeyspace{},
				},
			},
			topoErr: assert.AnError,
			req: &vtctldatapb.GetSrvKeyspacesRequest{
				Keyspace: "testkeyspace",
				Cells:    []string{"zone1"},
			},
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			if tt.req == nil {
				t.SkipNow()
			}

			ctx := t.Context()

			ts, topofactory := memorytopo.NewServerAndFactory(ctx, tt.cells...)

			testutil.AddSrvKeyspaces(t, ts, tt.srvKeyspaces...)
			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})

			if tt.topoErr != nil {
				topofactory.SetError(tt.topoErr)
			}

			resp, err := vtctld.GetSrvKeyspaces(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)

				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, tt.expected, resp)
		})
	}
}

func TestGetSrvVSchema(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	ts, topofactory := memorytopo.NewServerAndFactory(ctx, "zone1", "zone2")
	vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
		return NewVtctldServer(vtenv.NewTestEnv(), ts)
	})

	zone1SrvVSchema := &vschemapb.SrvVSchema{
		Keyspaces: map[string]*vschemapb.Keyspace{
			"testkeyspace": {
				Sharded:                true,
				RequireExplicitRouting: false,
			},
		},
		RoutingRules: &vschemapb.RoutingRules{
			Rules: []*vschemapb.RoutingRule{},
		},
	}
	zone2SrvVSchema := &vschemapb.SrvVSchema{
		Keyspaces: map[string]*vschemapb.Keyspace{
			"testkeyspace": {
				Sharded:                true,
				RequireExplicitRouting: false,
			},
			"unsharded": {
				Sharded:                false,
				RequireExplicitRouting: false,
			},
		},
		RoutingRules: &vschemapb.RoutingRules{
			Rules: []*vschemapb.RoutingRule{},
		},
	}

	err := ts.UpdateSrvVSchema(ctx, "zone1", zone1SrvVSchema)
	require.NoError(t, err, "cannot add zone1 srv vschema")
	err = ts.UpdateSrvVSchema(ctx, "zone2", zone2SrvVSchema)
	require.NoError(t, err, "cannot add zone2 srv vschema")

	expected := &vschemapb.SrvVSchema{ // have to copy our structs because of proto marshal artifacts
		Keyspaces: map[string]*vschemapb.Keyspace{
			"testkeyspace": {
				Sharded:                true,
				RequireExplicitRouting: false,
			},
		},
		RoutingRules: &vschemapb.RoutingRules{
			Rules: []*vschemapb.RoutingRule{},
		},
	}
	resp, err := vtctld.GetSrvVSchema(ctx, &vtctldatapb.GetSrvVSchemaRequest{Cell: "zone1"})
	require.NoError(t, err)
	utils.MustMatch(t, expected.Keyspaces, resp.SrvVSchema.Keyspaces, "GetSrvVSchema(zone1) mismatch")
	assert.ElementsMatch(t, expected.RoutingRules.Rules, resp.SrvVSchema.RoutingRules.Rules, "GetSrvVSchema(zone1) rules mismatch")

	expected = &vschemapb.SrvVSchema{ // have to copy our structs because of proto marshal artifacts
		Keyspaces: map[string]*vschemapb.Keyspace{
			"testkeyspace": {
				Sharded:                true,
				RequireExplicitRouting: false,
			},
			"unsharded": {
				Sharded:                false,
				RequireExplicitRouting: false,
			},
		},
		RoutingRules: &vschemapb.RoutingRules{
			Rules: []*vschemapb.RoutingRule{},
		},
	}
	resp, err = vtctld.GetSrvVSchema(ctx, &vtctldatapb.GetSrvVSchemaRequest{Cell: "zone2"})
	require.NoError(t, err)
	utils.MustMatch(t, expected.Keyspaces, resp.SrvVSchema.Keyspaces, "GetSrvVSchema(zone2) mismatch")
	assert.ElementsMatch(t, expected.RoutingRules.Rules, resp.SrvVSchema.RoutingRules.Rules, "GetSrvVSchema(zone2) rules mismatch")

	resp, err = vtctld.GetSrvVSchema(ctx, &vtctldatapb.GetSrvVSchemaRequest{Cell: "dne"})
	require.Error(t, err, "GetSrvVSchema(dne)")
	assert.Nil(t, resp, "GetSrvVSchema(dne)")

	topofactory.SetError(assert.AnError)
	_, err = vtctld.GetSrvVSchema(ctx, &vtctldatapb.GetSrvVSchemaRequest{Cell: "zone1"})
	assert.Error(t, err)
}

func TestGetSrvVSchemas(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		req       *vtctldatapb.GetSrvVSchemasRequest
		expected  *vtctldatapb.GetSrvVSchemasResponse
		topoErr   error
		shouldErr bool
	}{
		{
			name: "success",
			req:  &vtctldatapb.GetSrvVSchemasRequest{},
			expected: &vtctldatapb.GetSrvVSchemasResponse{
				SrvVSchemas: map[string]*vschemapb.SrvVSchema{
					"zone1": {
						Keyspaces: map[string]*vschemapb.Keyspace{
							"testkeyspace": {
								Sharded:                true,
								RequireExplicitRouting: false,
							},
						},
						RoutingRules: &vschemapb.RoutingRules{
							Rules: []*vschemapb.RoutingRule{},
						},
					},
					"zone2": {
						Keyspaces: map[string]*vschemapb.Keyspace{
							"testkeyspace": {
								Sharded:                true,
								RequireExplicitRouting: false,
							},
							"unsharded": {
								Sharded:                false,
								RequireExplicitRouting: false,
							},
						},
						RoutingRules: &vschemapb.RoutingRules{
							Rules: []*vschemapb.RoutingRule{},
						},
					},
					"zone3": {},
				},
			},
		},
		{
			name: "filtering by cell",
			req: &vtctldatapb.GetSrvVSchemasRequest{
				Cells: []string{"zone2"},
			},
			expected: &vtctldatapb.GetSrvVSchemasResponse{
				SrvVSchemas: map[string]*vschemapb.SrvVSchema{
					"zone2": {
						Keyspaces: map[string]*vschemapb.Keyspace{
							"testkeyspace": {
								Sharded:                true,
								RequireExplicitRouting: false,
							},
							"unsharded": {
								Sharded:                false,
								RequireExplicitRouting: false,
							},
						},
						RoutingRules: &vschemapb.RoutingRules{
							Rules: []*vschemapb.RoutingRule{},
						},
					},
				},
			},
		},
		{
			name: "no SrvVSchema for single cell",
			req: &vtctldatapb.GetSrvVSchemasRequest{
				Cells: []string{"zone3"},
			},
			expected: &vtctldatapb.GetSrvVSchemasResponse{
				SrvVSchemas: map[string]*vschemapb.SrvVSchema{
					"zone3": {},
				},
			},
		},
		{
			name: "topology error",
			req: &vtctldatapb.GetSrvVSchemasRequest{
				Cells: []string{"zone2"},
			},
			topoErr:   assert.AnError,
			shouldErr: true,
		},
		{
			name: "cell doesn't exist",
			req: &vtctldatapb.GetSrvVSchemasRequest{
				Cells: []string{"doesnt-exist"},
			},
			expected: &vtctldatapb.GetSrvVSchemasResponse{
				SrvVSchemas: map[string]*vschemapb.SrvVSchema{},
			},
		},
		{
			name: "one of many cells doesn't exist",
			req: &vtctldatapb.GetSrvVSchemasRequest{
				Cells: []string{"zone1", "doesnt-exist"},
			},
			expected: &vtctldatapb.GetSrvVSchemasResponse{
				SrvVSchemas: map[string]*vschemapb.SrvVSchema{
					"zone1": {
						Keyspaces: map[string]*vschemapb.Keyspace{
							"testkeyspace": {
								Sharded:                true,
								RequireExplicitRouting: false,
							},
						},
						RoutingRules: &vschemapb.RoutingRules{
							Rules: []*vschemapb.RoutingRule{},
						},
					},
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			ts, topofactory := memorytopo.NewServerAndFactory(ctx, "zone1", "zone2", "zone3")
			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})

			zone1SrvVSchema := &vschemapb.SrvVSchema{
				Keyspaces: map[string]*vschemapb.Keyspace{
					"testkeyspace": {
						Sharded:                true,
						RequireExplicitRouting: false,
					},
				},
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{},
				},
			}

			zone2SrvVSchema := &vschemapb.SrvVSchema{
				Keyspaces: map[string]*vschemapb.Keyspace{
					"testkeyspace": {
						Sharded:                true,
						RequireExplicitRouting: false,
					},
					"unsharded": {
						Sharded:                false,
						RequireExplicitRouting: false,
					},
				},
				RoutingRules: &vschemapb.RoutingRules{
					Rules: []*vschemapb.RoutingRule{},
				},
			}

			err := ts.UpdateSrvVSchema(ctx, "zone1", zone1SrvVSchema)
			require.NoError(t, err, "cannot add zone1 srv vschema")
			err = ts.UpdateSrvVSchema(ctx, "zone2", zone2SrvVSchema)
			require.NoError(t, err, "cannot add zone2 srv vschema")

			if tt.topoErr != nil {
				topofactory.SetError(tt.topoErr)
			}

			resp, err := vtctld.GetSrvVSchemas(ctx, tt.req)

			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, tt.expected, resp)
		})
	}
}

// throttlerTypeTMClient records the throttler type of each throttler request it gets.
type throttlerTypeTMClient struct {
	tmclient.TabletManagerClient
	checkType  tabletmanagerdatapb.ThrottlerType
	statusType tabletmanagerdatapb.ThrottlerType
}

func (c *throttlerTypeTMClient) CheckThrottler(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.CheckThrottlerRequest) (*tabletmanagerdatapb.CheckThrottlerResponse, error) {
	c.checkType = req.ThrottlerType
	return &tabletmanagerdatapb.CheckThrottlerResponse{}, nil
}

func (c *throttlerTypeTMClient) GetThrottlerStatus(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.GetThrottlerStatusRequest) (*tabletmanagerdatapb.GetThrottlerStatusResponse, error) {
	c.statusType = req.ThrottlerType
	return &tabletmanagerdatapb.GetThrottlerStatusResponse{}, nil
}

// CheckThrottler and GetThrottlerStatus must pass the requested throttler type on to the
// tablet, so a request for the dedicated query throttler doesn't reach the lag one.
func TestThrottlerRPCsForwardThrottlerType(t *testing.T) {
	t.Parallel()

	for _, throttlerType := range []tabletmanagerdatapb.ThrottlerType{
		tabletmanagerdatapb.ThrottlerType_DEDICATED_QUERY_THROTTLER,
		tabletmanagerdatapb.ThrottlerType_DEFAULT_LAG_THROTTLER,
	} {
		t.Run(throttlerType.String(), func(t *testing.T) {
			ctx := t.Context()
			ts := memorytopo.NewServer(ctx, "cell1")
			// Start from the other value, so a forwarded zero value can't pass by accident.
			initial := tabletmanagerdatapb.ThrottlerType_DEDICATED_QUERY_THROTTLER
			if throttlerType == initial {
				initial = tabletmanagerdatapb.ThrottlerType_DEFAULT_LAG_THROTTLER
			}
			tmc := &throttlerTypeTMClient{checkType: initial, statusType: initial}
			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			alias := &topodatapb.TabletAlias{Cell: "cell1", Uid: 100}
			testutil.AddTablet(ctx, t, ts, &topodatapb.Tablet{
				Alias:    alias,
				Keyspace: "testkeyspace",
				Shard:    "-",
				Type:     topodatapb.TabletType_PRIMARY,
			}, nil)

			_, err := vtctld.CheckThrottler(ctx, &vtctldatapb.CheckThrottlerRequest{TabletAlias: alias, ThrottlerType: throttlerType})
			require.NoError(t, err)
			require.Equal(t, throttlerType, tmc.checkType)

			_, err = vtctld.GetThrottlerStatus(ctx, &vtctldatapb.GetThrottlerStatusRequest{TabletAlias: alias, ThrottlerType: throttlerType})
			require.NoError(t, err)
			require.Equal(t, throttlerType, tmc.statusType)
		})
	}
}

func TestGetTablet(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	ts := memorytopo.NewServer(ctx, "cell1")
	vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
		return NewVtctldServer(vtenv.NewTestEnv(), ts)
	})

	tablet := &topodatapb.Tablet{
		Alias: &topodatapb.TabletAlias{
			Cell: "cell1",
			Uid:  100,
		},
		Hostname: "localhost",
		Keyspace: "testkeyspace",
		Shard:    "-",
		Type:     topodatapb.TabletType_REPLICA,
	}

	testutil.AddTablet(ctx, t, ts, tablet, nil)

	resp, err := vtctld.GetTablet(ctx, &vtctldatapb.GetTabletRequest{
		TabletAlias: &topodatapb.TabletAlias{
			Cell: "cell1",
			Uid:  100,
		},
	})
	require.NoError(t, err)
	utils.MustMatch(t, resp.Tablet, tablet)

	// not found
	_, err = vtctld.GetTablet(ctx, &vtctldatapb.GetTabletRequest{
		TabletAlias: &topodatapb.TabletAlias{
			Cell: "cell1",
			Uid:  101,
		},
	})
	assert.Error(t, err)
}

func TestGetTablets(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name             string
		cells            []string
		unreachableCells []string // Cells that will return a ctx timeout error when trying to get tablets
		tablets          []*topodatapb.Tablet
		addTabletOptions *testutil.AddTabletOptions
		req              *vtctldatapb.GetTabletsRequest
		expected         []*topodatapb.Tablet
		shouldErr        bool
	}{
		{
			name:      "no tablets",
			cells:     []string{"cell1"},
			tablets:   []*topodatapb.Tablet{},
			req:       &vtctldatapb.GetTabletsRequest{},
			expected:  []*topodatapb.Tablet{},
			shouldErr: false,
		},
		{
			name:  "keyspace and shard filter",
			cells: []string{"cell1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  100,
					},
					Keyspace: "ks1",
					Shard:    "-80",
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  101,
					},
					Keyspace: "ks1",
					Shard:    "80-",
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  102,
					},
					Keyspace: "ks2",
					Shard:    "-",
				},
			},
			req: &vtctldatapb.GetTabletsRequest{
				Keyspace: "ks1",
				Shard:    "80-",
			},
			expected: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  101,
					},
					Keyspace: "ks1",
					Shard:    "80-",
				},
			},
			shouldErr: false,
		},
		{
			name:  "keyspace filter",
			cells: []string{"cell1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  100,
					},
					Keyspace: "ks1",
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  101,
					},
					Keyspace: "ks1",
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  102,
					},
					Keyspace: "otherkeyspace",
				},
			},
			req: &vtctldatapb.GetTabletsRequest{
				Keyspace: "ks1",
			},
			expected: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  100,
					},
					Keyspace: "ks1",
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  101,
					},
					Keyspace: "ks1",
				},
			},
			shouldErr: false,
		},
		{
			name:  "keyspace and shard filter - stale primary",
			cells: []string{"cell1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  100,
					},
					Keyspace: "ks1",
					Shard:    "-80",
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  101,
					},
					Keyspace: "ks1",
					Shard:    "80-",
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  102,
					},
					Keyspace:             "ks2",
					Shard:                "-",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 15, 4, 5, 0, time.UTC)),
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  103,
					},
					Keyspace:             "ks2",
					Shard:                "-",
					Hostname:             "stale.primary",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 14, 4, 5, 0, time.UTC)),
				},
			},
			req: &vtctldatapb.GetTabletsRequest{
				Keyspace: "ks2",
				Shard:    "-",
			},
			expected: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  102,
					},
					Keyspace:             "ks2",
					Shard:                "-",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 15, 4, 5, 0, time.UTC)),
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  103,
					},
					Keyspace:             "ks2",
					Shard:                "-",
					Hostname:             "stale.primary",
					Type:                 topodatapb.TabletType_UNKNOWN,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 14, 4, 5, 0, time.UTC)),
				},
			},
			shouldErr: false,
		},
		{
			name:  "stale primary",
			cells: []string{"cell1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  100,
					},
					Keyspace:             "ks1",
					Shard:                "-",
					Hostname:             "slightly less stale",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 15, 4, 5, 0, time.UTC)),
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  101,
					},
					Hostname:             "stale primary",
					Keyspace:             "ks1",
					Shard:                "-",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 14, 4, 5, 0, time.UTC)),
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  103,
					},
					Hostname:             "true primary",
					Keyspace:             "ks1",
					Shard:                "-",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 16, 4, 5, 0, time.UTC)),
				},
			},
			req: &vtctldatapb.GetTabletsRequest{},
			expected: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  100,
					},
					Keyspace:             "ks1",
					Shard:                "-",
					Hostname:             "slightly less stale",
					Type:                 topodatapb.TabletType_UNKNOWN,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 15, 4, 5, 0, time.UTC)),
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  101,
					},
					Hostname:             "stale primary",
					Keyspace:             "ks1",
					Shard:                "-",
					Type:                 topodatapb.TabletType_UNKNOWN,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 14, 4, 5, 0, time.UTC)),
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  103,
					},
					Hostname:             "true primary",
					Keyspace:             "ks1",
					Shard:                "-",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 16, 4, 5, 0, time.UTC)),
				},
			},
			shouldErr: false,
		},
		{
			name:    "keyspace and shard filter - error",
			cells:   []string{"cell1"},
			tablets: []*topodatapb.Tablet{},
			req: &vtctldatapb.GetTabletsRequest{
				Keyspace: "ks1",
				Shard:    "-",
			},
			expected:  []*topodatapb.Tablet{},
			shouldErr: true,
		},
		{
			name:  "cells filter",
			cells: []string{"cell1", "cell2", "cell3"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  100,
					},
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell2",
						Uid:  200,
					},
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell3",
						Uid:  300,
					},
				},
			},
			req: &vtctldatapb.GetTabletsRequest{
				Cells: []string{"cell1", "cell3"},
			},
			expected: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  100,
					},
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell3",
						Uid:  300,
					},
				},
			},
			shouldErr: false,
		},
		{
			name:  "cells filter with single error is nonfatal",
			cells: []string{"cell1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  100,
					},
					Keyspace: "ks1",
					Shard:    "-",
				},
			},
			req: &vtctldatapb.GetTabletsRequest{
				Cells: []string{"cell1", "doesnotexist"},
			},
			expected: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  100,
					},
					Keyspace: "ks1",
					Shard:    "-",
				},
			},
			shouldErr: false,
		},
		{
			name:  "cells filter with single error is fatal in strict mode",
			cells: []string{"cell1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  100,
					},
					Keyspace: "ks1",
					Shard:    "-",
				},
			},
			req: &vtctldatapb.GetTabletsRequest{
				Cells:  []string{"cell1", "doesnotexist"},
				Strict: true,
			},
			shouldErr: true,
		},
		{
			name:             "multiple cells with one timing out and strict false",
			cells:            []string{"cell1", "cell2"},
			unreachableCells: []string{"cell2"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  100,
					},
					Keyspace: "ks1",
					Shard:    "-",
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell2",
						Uid:  200,
					},
					Keyspace: "ks1",
					Shard:    "-",
				},
			},
			req: &vtctldatapb.GetTabletsRequest{
				Cells:  []string{"cell1", "cell2"},
				Strict: false,
			},
			shouldErr: false,
			expected: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  100,
					},
					Keyspace: "ks1",
					Shard:    "-",
				},
			},
		},
		{
			name:             "multiple cells with one timing out and strict true",
			cells:            []string{"cell1", "cell2"},
			unreachableCells: []string{"cell2"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  100,
					},
					Keyspace: "ks1",
					Shard:    "-",
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell2",
						Uid:  200,
					},
					Keyspace: "ks1",
					Shard:    "-",
				},
			},
			req: &vtctldatapb.GetTabletsRequest{
				Cells:  []string{"cell1", "cell2"},
				Strict: true,
			},
			shouldErr: true,
		},
		{
			name:  "in nonstrict mode if all cells fail the request fails",
			cells: []string{"cell1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  100,
					},
					Keyspace: "ks1",
					Shard:    "-",
				},
			},
			req: &vtctldatapb.GetTabletsRequest{
				Cells: []string{"doesnotexist", "alsodoesnotexist"},
			},
			shouldErr: true,
		},
		{
			name:  "tablet alias filtering",
			cells: []string{"zone1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
			},
			req: &vtctldatapb.GetTabletsRequest{
				TabletAliases: []*topodatapb.TabletAlias{
					{
						Cell: "zone1",
						Uid:  100,
					},
					{
						// This tablet doesn't exist, but doesn't cause a failure.
						Cell: "zone404",
						Uid:  404,
					},
				},
				// The below filters are ignored, because TabletAliases always
				// takes precedence.
				Keyspace: "another_keyspace",
				Shard:    "-80",
				Cells:    []string{"zone404"},
			},
			expected: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
			},
			shouldErr: false,
		},
		{
			name:  "tablet alias filtering single stale primary stays unknown",
			cells: []string{"zone1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Hostname:             "stale.primary",
					Keyspace:             "testkeyspace",
					Shard:                "-80",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 14, 4, 5, 0, time.UTC)),
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  101,
					},
					Hostname:             "true.primary",
					Keyspace:             "testkeyspace",
					Shard:                "-80",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 16, 4, 5, 0, time.UTC)),
				},
			},
			addTabletOptions: &testutil.AddTabletOptions{
				AlsoSetShardPrimary:  true,
				ForceSetShardPrimary: true,
			},
			req: &vtctldatapb.GetTabletsRequest{
				TabletAliases: []*topodatapb.TabletAlias{
					{
						Cell: "zone1",
						Uid:  100,
					},
				},
			},
			expected: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Hostname:             "stale.primary",
					Keyspace:             "testkeyspace",
					Shard:                "-80",
					Type:                 topodatapb.TabletType_UNKNOWN,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 14, 4, 5, 0, time.UTC)),
				},
			},
			shouldErr: false,
		},
		{
			name:  "tablet alias filtering stale primaries across shards stay unknown",
			cells: []string{"zone1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Hostname:             "stale.primary.a",
					Keyspace:             "testkeyspace",
					Shard:                "-80",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 14, 4, 5, 0, time.UTC)),
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  101,
					},
					Hostname:             "true.primary.a",
					Keyspace:             "testkeyspace",
					Shard:                "-80",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 16, 4, 5, 0, time.UTC)),
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  200,
					},
					Hostname:             "stale.primary.b",
					Keyspace:             "testkeyspace",
					Shard:                "80-",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 15, 4, 5, 0, time.UTC)),
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  201,
					},
					Hostname:             "true.primary.b",
					Keyspace:             "testkeyspace",
					Shard:                "80-",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 17, 4, 5, 0, time.UTC)),
				},
			},
			addTabletOptions: &testutil.AddTabletOptions{
				AlsoSetShardPrimary:  true,
				ForceSetShardPrimary: true,
			},
			req: &vtctldatapb.GetTabletsRequest{
				TabletAliases: []*topodatapb.TabletAlias{
					{
						Cell: "zone1",
						Uid:  100,
					},
					{
						Cell: "zone1",
						Uid:  200,
					},
				},
			},
			expected: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Hostname:             "stale.primary.a",
					Keyspace:             "testkeyspace",
					Shard:                "-80",
					Type:                 topodatapb.TabletType_UNKNOWN,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 14, 4, 5, 0, time.UTC)),
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  200,
					},
					Hostname:             "stale.primary.b",
					Keyspace:             "testkeyspace",
					Shard:                "80-",
					Type:                 topodatapb.TabletType_UNKNOWN,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 15, 4, 5, 0, time.UTC)),
				},
			},
			shouldErr: false,
		},
		{
			name:  "tablet alias filtering does not stale primaries across shards",
			cells: []string{"zone1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace:             "testkeyspace",
					Shard:                "-80",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 14, 4, 5, 0, time.UTC)),
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  200,
					},
					Keyspace:             "testkeyspace",
					Shard:                "80-",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 15, 4, 5, 0, time.UTC)),
				},
			},
			req: &vtctldatapb.GetTabletsRequest{
				TabletAliases: []*topodatapb.TabletAlias{
					{
						Cell: "zone1",
						Uid:  100,
					},
					{
						Cell: "zone1",
						Uid:  200,
					},
				},
			},
			expected: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace:             "testkeyspace",
					Shard:                "-80",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 14, 4, 5, 0, time.UTC)),
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  200,
					},
					Keyspace:             "testkeyspace",
					Shard:                "80-",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 15, 4, 5, 0, time.UTC)),
				},
			},
			shouldErr: false,
		},
		{
			// 100 is a stale primary of -80 whose term is newer than 201, the
			// current primary of 80-. Each must be judged against its own shard.
			name:  "tablet alias filtering judges each primary against its own shard",
			cells: []string{"zone1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias:                &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
					Keyspace:             "testkeyspace",
					Shard:                "-80",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 16, 4, 5, 0, time.UTC)),
				},
				{
					Alias:                &topodatapb.TabletAlias{Cell: "zone1", Uid: 101},
					Keyspace:             "testkeyspace",
					Shard:                "-80",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 17, 4, 5, 0, time.UTC)),
				},
				{
					Alias:                &topodatapb.TabletAlias{Cell: "zone1", Uid: 201},
					Keyspace:             "testkeyspace",
					Shard:                "80-",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 15, 4, 5, 0, time.UTC)),
				},
			},
			addTabletOptions: &testutil.AddTabletOptions{
				AlsoSetShardPrimary:  true,
				ForceSetShardPrimary: true,
			},
			req: &vtctldatapb.GetTabletsRequest{
				TabletAliases: []*topodatapb.TabletAlias{
					{Cell: "zone1", Uid: 100},
					{Cell: "zone1", Uid: 201},
				},
			},
			expected: []*topodatapb.Tablet{
				{
					Alias:                &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
					Keyspace:             "testkeyspace",
					Shard:                "-80",
					Type:                 topodatapb.TabletType_UNKNOWN,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 16, 4, 5, 0, time.UTC)),
				},
				{
					Alias:                &topodatapb.TabletAlias{Cell: "zone1", Uid: 201},
					Keyspace:             "testkeyspace",
					Shard:                "80-",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 15, 4, 5, 0, time.UTC)),
				},
			},
			shouldErr: false,
		},
		{
			// 101 was just promoted in -80, but the shard record still names the
			// former primary 100 with its older term. The newer tablet term must
			// win over the lagging shard record, and each shard is judged on its
			// own: 200, the primary of 80-, has the newest term of all.
			name:  "tablet alias filtering keeps newer tablet term when shard record lags",
			cells: []string{"zone1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias:                &topodatapb.TabletAlias{Cell: "zone1", Uid: 101},
					Keyspace:             "testkeyspace",
					Shard:                "-80",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 16, 4, 5, 0, time.UTC)),
				},
				{
					Alias:                &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
					Keyspace:             "testkeyspace",
					Shard:                "-80",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 14, 4, 5, 0, time.UTC)),
				},
				{
					Alias:                &topodatapb.TabletAlias{Cell: "zone1", Uid: 200},
					Keyspace:             "testkeyspace",
					Shard:                "80-",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 17, 4, 5, 0, time.UTC)),
				},
			},
			addTabletOptions: &testutil.AddTabletOptions{
				AlsoSetShardPrimary:  true,
				ForceSetShardPrimary: true,
			},
			req: &vtctldatapb.GetTabletsRequest{
				TabletAliases: []*topodatapb.TabletAlias{
					{Cell: "zone1", Uid: 100},
					{Cell: "zone1", Uid: 101},
					{Cell: "zone1", Uid: 200},
				},
			},
			expected: []*topodatapb.Tablet{
				{
					Alias:                &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
					Keyspace:             "testkeyspace",
					Shard:                "-80",
					Type:                 topodatapb.TabletType_UNKNOWN,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 14, 4, 5, 0, time.UTC)),
				},
				{
					Alias:                &topodatapb.TabletAlias{Cell: "zone1", Uid: 101},
					Keyspace:             "testkeyspace",
					Shard:                "-80",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 16, 4, 5, 0, time.UTC)),
				},
				{
					Alias:                &topodatapb.TabletAlias{Cell: "zone1", Uid: 200},
					Keyspace:             "testkeyspace",
					Shard:                "80-",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 17, 4, 5, 0, time.UTC)),
				},
			},
			shouldErr: false,
		},
		{
			// 100 is a stale primary of -80; 101 is its current primary. Asking
			// for 100 by alias with a primary tablet type must not return it.
			name:  "tablet alias filtering with primary tablet type excludes stale primary",
			cells: []string{"zone1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias:                &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
					Keyspace:             "testkeyspace",
					Shard:                "-80",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 14, 4, 5, 0, time.UTC)),
				},
				{
					Alias:                &topodatapb.TabletAlias{Cell: "zone1", Uid: 101},
					Keyspace:             "testkeyspace",
					Shard:                "-80",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 16, 4, 5, 0, time.UTC)),
				},
			},
			addTabletOptions: &testutil.AddTabletOptions{
				AlsoSetShardPrimary:  true,
				ForceSetShardPrimary: true,
			},
			req: &vtctldatapb.GetTabletsRequest{
				TabletAliases: []*topodatapb.TabletAlias{
					{Cell: "zone1", Uid: 100},
				},
				TabletType: topodatapb.TabletType_PRIMARY,
			},
			expected:  []*topodatapb.Tablet{},
			shouldErr: false,
		},
		{
			// 100 is a stale primary of -80; 101 is its current primary. A primary
			// tablet type filter must return only the current primary.
			name:  "keyspace and shard filter with primary tablet type excludes stale primary",
			cells: []string{"zone1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias:                &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
					Keyspace:             "testkeyspace",
					Shard:                "-80",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 14, 4, 5, 0, time.UTC)),
				},
				{
					Alias:                &topodatapb.TabletAlias{Cell: "zone1", Uid: 101},
					Keyspace:             "testkeyspace",
					Shard:                "-80",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 16, 4, 5, 0, time.UTC)),
				},
			},
			addTabletOptions: &testutil.AddTabletOptions{
				AlsoSetShardPrimary:  true,
				ForceSetShardPrimary: true,
			},
			req: &vtctldatapb.GetTabletsRequest{
				Keyspace:   "testkeyspace",
				Shard:      "-80",
				TabletType: topodatapb.TabletType_PRIMARY,
			},
			expected: []*topodatapb.Tablet{
				{
					Alias:                &topodatapb.TabletAlias{Cell: "zone1", Uid: 101},
					Keyspace:             "testkeyspace",
					Shard:                "-80",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 16, 4, 5, 0, time.UTC)),
				},
			},
			shouldErr: false,
		},
		{
			// 100 is a stale primary of -80; 101 is its current primary. A keyspace
			// filter with a primary tablet type, and no shard, goes through the
			// cells path. It must return only the current primary.
			name:  "keyspace filter with primary tablet type excludes stale primary",
			cells: []string{"zone1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias:                &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
					Keyspace:             "testkeyspace",
					Shard:                "-80",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 14, 4, 5, 0, time.UTC)),
				},
				{
					Alias:                &topodatapb.TabletAlias{Cell: "zone1", Uid: 101},
					Keyspace:             "testkeyspace",
					Shard:                "-80",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 16, 4, 5, 0, time.UTC)),
				},
			},
			addTabletOptions: &testutil.AddTabletOptions{
				AlsoSetShardPrimary:  true,
				ForceSetShardPrimary: true,
			},
			req: &vtctldatapb.GetTabletsRequest{
				Keyspace:   "testkeyspace",
				TabletType: topodatapb.TabletType_PRIMARY,
			},
			expected: []*topodatapb.Tablet{
				{
					Alias:                &topodatapb.TabletAlias{Cell: "zone1", Uid: 101},
					Keyspace:             "testkeyspace",
					Shard:                "-80",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 16, 4, 5, 0, time.UTC)),
				},
			},
			shouldErr: false,
		},
		{
			// 100 is a stale primary of -80 in zone1; 200, its current primary, is
			// in zone2. A zone1 cell filter leaves out 200, so only the shard
			// record shows that 100 is stale.
			name:  "cell filter excludes current primary in another cell",
			cells: []string{"zone1", "zone2"},
			tablets: []*topodatapb.Tablet{
				{
					Alias:                &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
					Keyspace:             "testkeyspace",
					Shard:                "-80",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 14, 4, 5, 0, time.UTC)),
				},
				{
					Alias:                &topodatapb.TabletAlias{Cell: "zone2", Uid: 200},
					Keyspace:             "testkeyspace",
					Shard:                "-80",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 16, 4, 5, 0, time.UTC)),
				},
			},
			addTabletOptions: &testutil.AddTabletOptions{
				AlsoSetShardPrimary:  true,
				ForceSetShardPrimary: true,
			},
			req: &vtctldatapb.GetTabletsRequest{
				Cells: []string{"zone1"},
			},
			expected: []*topodatapb.Tablet{
				{
					Alias:                &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
					Keyspace:             "testkeyspace",
					Shard:                "-80",
					Type:                 topodatapb.TabletType_UNKNOWN,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 14, 4, 5, 0, time.UTC)),
				},
			},
			shouldErr: false,
		},
		{
			name:    "tablet alias filter with none found",
			tablets: []*topodatapb.Tablet{},
			req: &vtctldatapb.GetTabletsRequest{
				TabletAliases: []*topodatapb.TabletAlias{
					{
						Cell: "zone1",
						Uid:  101,
					},
				},
			},
			expected:  []*topodatapb.Tablet{},
			shouldErr: false,
		},
		{
			name:  "tablet type filter",
			cells: []string{"cell1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  100,
					},
					Keyspace: "ks1",
					Shard:    "-80",
					Type:     topodatapb.TabletType_PRIMARY,
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  101,
					},
					Keyspace: "ks1",
					Shard:    "-80",
					Type:     topodatapb.TabletType_REPLICA,
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  200,
					},
					Keyspace: "ks1",
					Shard:    "80-",
					Type:     topodatapb.TabletType_PRIMARY,
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  201,
					},
					Keyspace: "ks1",
					Shard:    "80-",
					Type:     topodatapb.TabletType_REPLICA,
				},
			},
			req: &vtctldatapb.GetTabletsRequest{
				TabletType: topodatapb.TabletType_PRIMARY,
			},
			expected: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  100,
					},
					Keyspace: "ks1",
					Shard:    "-80",
					Type:     topodatapb.TabletType_PRIMARY,
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  200,
					},
					Keyspace: "ks1",
					Shard:    "80-",
					Type:     topodatapb.TabletType_PRIMARY,
				},
			},
			shouldErr: false,
		},
		{
			name:  "keyspace, shard, and tablet type filter",
			cells: []string{"cell1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  100,
					},
					Keyspace: "ks1",
					Shard:    "-80",
					Type:     topodatapb.TabletType_PRIMARY,
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  101,
					},
					Keyspace: "ks1",
					Shard:    "-80",
					Type:     topodatapb.TabletType_REPLICA,
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  200,
					},
					Keyspace: "ks1",
					Shard:    "80-",
					Type:     topodatapb.TabletType_PRIMARY,
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  201,
					},
					Keyspace: "ks1",
					Shard:    "80-",
					Type:     topodatapb.TabletType_REPLICA,
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  300,
					},
					Keyspace: "ks2",
					Shard:    "-",
					Type:     topodatapb.TabletType_PRIMARY,
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  301,
					},
					Keyspace: "ks2",
					Shard:    "-",
					Type:     topodatapb.TabletType_REPLICA,
				},
			},
			req: &vtctldatapb.GetTabletsRequest{
				Keyspace:   "ks1",
				Shard:      "-80",
				TabletType: topodatapb.TabletType_PRIMARY,
			},
			expected: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "cell1",
						Uid:  100,
					},
					Keyspace: "ks1",
					Shard:    "-80",
					Type:     topodatapb.TabletType_PRIMARY,
				},
			},
			shouldErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			ts := memorytopo.NewServer(ctx, tt.cells...)
			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})

			testutil.AddTablets(ctx, t, ts, tt.addTabletOptions, tt.tablets...)

			for _, cell := range tt.cells {
				if slices.Contains(tt.unreachableCells, cell) {
					err := ts.UpdateCellInfoFields(ctx, cell, func(ci *topodatapb.CellInfo) error {
						ci.ServerAddress = memorytopo.UnreachableServerAddr
						return nil
					})
					require.NoError(t, err, "failed to update %s cell to point at unreachable address", cell)
				}
			}

			var (
				resp *vtctldatapb.GetTabletsResponse
				err  error
			)
			if len(tt.unreachableCells) > 0 {
				gtCtx, gtCancel := context.WithTimeout(t.Context(), 2*time.Second)
				defer gtCancel()
				resp, err = vtctld.GetTablets(gtCtx, tt.req)
			} else {
				resp, err = vtctld.GetTablets(ctx, tt.req)
			}
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, tt.expected, resp.Tablets)
		})
	}
}

// TestGetTabletsStalePrimaryWithFailedCell covers GetTablets calls where the
// cell holding a shard's current primary can't be read. 100, in zone1, is a
// stale primary of -80; 200, its current primary, is in zone2. A non-strict
// request can only tell from the shard record that 100 is stale; a strict one
// fails.
func TestGetTabletsStalePrimaryWithFailedCell(t *testing.T) {
	t.Parallel()

	stalePrimary := &topodatapb.Tablet{
		Alias:                &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
		Keyspace:             "testkeyspace",
		Shard:                "-80",
		Type:                 topodatapb.TabletType_PRIMARY,
		PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 14, 4, 5, 0, time.UTC)),
	}
	currentPrimary := &topodatapb.Tablet{
		Alias:                &topodatapb.TabletAlias{Cell: "zone2", Uid: 200},
		Keyspace:             "testkeyspace",
		Shard:                "-80",
		Type:                 topodatapb.TabletType_PRIMARY,
		PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 16, 4, 5, 0, time.UTC)),
	}

	// zone2's topo server can't be reached: zone2 is registered in the global
	// topo but has no topo server, so connecting to it fails right away. The
	// shard record says the current primary is 200, in zone2.
	unreachableCell := func(ctx context.Context, t *testing.T) *topo.Server {
		ts := memorytopo.NewServer(ctx, "zone1")
		testutil.AddTablets(ctx, t, ts, nil, stalePrimary)
		require.NoError(t, ts.CreateCellInfo(ctx, "zone2", &topodatapb.CellInfo{ServerAddress: "zone2-topo", Root: "/vitess/zone2"}))
		_, err := ts.UpdateShardFields(ctx, "testkeyspace", "-80", func(si *topo.ShardInfo) error {
			si.PrimaryAlias = currentPrimary.Alias
			si.PrimaryTermStartTime = currentPrimary.PrimaryTermStartTime
			return nil
		})
		require.NoError(t, err)
		return ts
	}

	// zone2's topo server is up, but reading the tablet records in it fails,
	// so the shard's tablet list for zone2 can't be turned into tablets.
	unreadableTablets := func(ctx context.Context, t *testing.T) *topo.Server {
		ts, factory := memorytopo.NewServerAndFactory(ctx, "zone1", "zone2")
		testutil.AddTablets(ctx, t, ts, &testutil.AddTabletOptions{AlsoSetShardPrimary: true, ForceSetShardPrimary: true}, stalePrimary, currentPrimary)
		factory.AddOperationError(memorytopo.Get, "tablets/zone2-", errors.New("zone2 tablet records unavailable"))
		return ts
	}

	tests := []struct {
		name  string
		setup func(ctx context.Context, t *testing.T) *topo.Server
		req   *vtctldatapb.GetTabletsRequest
	}{
		{
			name:  "all cells",
			setup: unreachableCell,
			req:   &vtctldatapb.GetTabletsRequest{},
		},
		{
			name:  "keyspace and shard",
			setup: unreadableTablets,
			req:   &vtctldatapb.GetTabletsRequest{Keyspace: "testkeyspace", Shard: "-80"},
		},
	}

	for _, tt := range tests {
		for _, strict := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/strict=%t", tt.name, strict), func(t *testing.T) {
				t.Parallel()

				ctx := t.Context()
				ts := tt.setup(ctx, t)
				vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
					return NewVtctldServer(vtenv.NewTestEnv(), ts)
				})

				req := proto.Clone(tt.req).(*vtctldatapb.GetTabletsRequest)
				req.Strict = strict
				resp, err := vtctld.GetTablets(ctx, req)
				if strict {
					require.Error(t, err)
					return
				}

				require.NoError(t, err)
				require.Len(t, resp.Tablets, 1)
				assert.Equal(t, "zone1-0000000100", topoproto.TabletAliasString(resp.Tablets[0].Alias))
				assert.Equal(t, topodatapb.TabletType_UNKNOWN, resp.Tablets[0].Type)
			})
		}
	}
}

// TestGetTabletsStalePrimaryWithoutCurrentPrimaryRecord covers a stale primary
// whose shard's current primary was deleted with DeleteTablets --allow-primary,
// so no tablet record holds the newest term. A request for primaries only must
// still leave the stale primary out, since GetSchemaMigrations runs a query on
// every tablet it gets back.
func TestGetTabletsStalePrimaryWithoutCurrentPrimaryRecord(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	ts := memorytopo.NewServer(ctx, "zone1")
	vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
		return NewVtctldServer(vtenv.NewTestEnv(), ts)
	})

	// 100 is a stale primary of -80; 101 is its current primary.
	testutil.AddTablets(ctx, t, ts, &testutil.AddTabletOptions{AlsoSetShardPrimary: true, ForceSetShardPrimary: true},
		&topodatapb.Tablet{
			Alias:                &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
			Keyspace:             "testkeyspace",
			Shard:                "-80",
			Type:                 topodatapb.TabletType_PRIMARY,
			PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 14, 4, 5, 0, time.UTC)),
		},
		&topodatapb.Tablet{
			Alias:                &topodatapb.TabletAlias{Cell: "zone1", Uid: 101},
			Keyspace:             "testkeyspace",
			Shard:                "-80",
			Type:                 topodatapb.TabletType_PRIMARY,
			PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 16, 4, 5, 0, time.UTC)),
		},
	)
	// Deleting 101 clears the shard's primary alias and starts a new term in
	// the shard record.
	_, err := vtctld.DeleteTablets(ctx, &vtctldatapb.DeleteTabletsRequest{
		TabletAliases: []*topodatapb.TabletAlias{{Cell: "zone1", Uid: 101}},
		AllowPrimary:  true,
	})
	require.NoError(t, err)

	si, err := ts.GetShard(ctx, "testkeyspace", "-80")
	require.NoError(t, err)
	require.Nil(t, si.PrimaryAlias)

	resp, err := vtctld.GetTablets(ctx, &vtctldatapb.GetTabletsRequest{
		Keyspace:   "testkeyspace",
		TabletType: topodatapb.TabletType_PRIMARY,
	})
	require.NoError(t, err)
	assert.Empty(t, resp.Tablets)
}

// TestGetTabletsMissingShardRecord covers a PRIMARY tablet record left behind
// after its shard was deleted. A missing shard record isn't a partial read,
// so even a strict request succeeds and judges that shard by its fetched
// tablets alone.
func TestGetTabletsMissingShardRecord(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	ts := memorytopo.NewServer(ctx, "zone1")
	vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
		return NewVtctldServer(vtenv.NewTestEnv(), ts)
	})

	testutil.AddTablets(ctx, t, ts, &testutil.AddTabletOptions{AlsoSetShardPrimary: true},
		&topodatapb.Tablet{
			Alias:                &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
			Keyspace:             "testkeyspace",
			Shard:                "-80",
			Type:                 topodatapb.TabletType_PRIMARY,
			PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 16, 4, 5, 0, time.UTC)),
		},
		&topodatapb.Tablet{
			Alias:                &topodatapb.TabletAlias{Cell: "zone1", Uid: 200},
			Keyspace:             "testkeyspace",
			Shard:                "80-",
			Type:                 topodatapb.TabletType_PRIMARY,
			PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 17, 4, 5, 0, time.UTC)),
		},
	)
	// 80- is deleted, but 200's tablet record is left behind.
	require.NoError(t, ts.DeleteShard(ctx, "testkeyspace", "80-"))

	resp, err := vtctld.GetTablets(ctx, &vtctldatapb.GetTabletsRequest{
		TabletAliases: []*topodatapb.TabletAlias{{Cell: "zone1", Uid: 100}, {Cell: "zone1", Uid: 200}},
		Strict:        true,
	})
	require.NoError(t, err)

	types := make(map[uint32]topodatapb.TabletType, len(resp.Tablets))
	for _, tablet := range resp.Tablets {
		types[tablet.Alias.Uid] = tablet.Type
	}
	assert.Equal(t, map[uint32]topodatapb.TabletType{
		100: topodatapb.TabletType_PRIMARY,
		200: topodatapb.TabletType_PRIMARY,
	}, types)
}

// TestGetTabletsShardRecordReadError covers tablet alias and cell filter
// requests whose shard records can't be read: a strict request fails with a
// coded error, and a non-strict one judges each shard by the fetched tablets
// alone.
func TestGetTabletsShardRecordReadError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		strict     bool
		tabletType topodatapb.TabletType
		// byCell lists the tablets with a cell filter instead of by alias.
		byCell   bool
		wantCode vtrpc.Code
		// expected types by tablet uid, when no error is expected
		expected map[uint32]topodatapb.TabletType
	}{
		{
			name:     "strict",
			strict:   true,
			wantCode: vtrpc.Code_UNAVAILABLE,
		},
		{
			// A cell filter can leave out a shard's current primary too, so a
			// strict request with one fails when the shard records can't be read.
			name:     "strict with cell filter",
			strict:   true,
			byCell:   true,
			wantCode: vtrpc.Code_UNAVAILABLE,
		},
		{
			// Without the shard records, each shard falls back to the newest
			// term among its fetched tablets: 99 is still judged against 100.
			name:   "non-strict",
			strict: false,
			expected: map[uint32]topodatapb.TabletType{
				99:  topodatapb.TabletType_UNKNOWN,
				100: topodatapb.TabletType_PRIMARY,
				101: topodatapb.TabletType_REPLICA,
				200: topodatapb.TabletType_PRIMARY,
			},
		},
		{
			// A tablet type filter that can't return primaries needs no shard
			// records, so their read error doesn't fail a strict request.
			name:       "strict with replica tablet type",
			strict:     true,
			tabletType: topodatapb.TabletType_REPLICA,
			expected: map[uint32]topodatapb.TabletType{
				101: topodatapb.TabletType_REPLICA,
			},
		},
		{
			// The same holds with a cell filter.
			name:       "strict with replica tablet type and cell filter",
			strict:     true,
			tabletType: topodatapb.TabletType_REPLICA,
			byCell:     true,
			expected: map[uint32]topodatapb.TabletType{
				101: topodatapb.TabletType_REPLICA,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			ts, factory := memorytopo.NewServerAndFactory(ctx, "zone1")
			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})

			// 99 is a stale primary of -80 and 100 its current primary; 200 is
			// the current primary of 80-, with the newest term of all.
			testutil.AddTablets(ctx, t, ts, &testutil.AddTabletOptions{AlsoSetShardPrimary: true, ForceSetShardPrimary: true},
				&topodatapb.Tablet{
					Alias:                &topodatapb.TabletAlias{Cell: "zone1", Uid: 99},
					Keyspace:             "testkeyspace",
					Shard:                "-80",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 14, 4, 5, 0, time.UTC)),
				},
				&topodatapb.Tablet{
					Alias:                &topodatapb.TabletAlias{Cell: "zone1", Uid: 100},
					Keyspace:             "testkeyspace",
					Shard:                "-80",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 16, 4, 5, 0, time.UTC)),
				},
				&topodatapb.Tablet{
					Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 101},
					Keyspace: "testkeyspace",
					Shard:    "-80",
					Type:     topodatapb.TabletType_REPLICA,
				},
				&topodatapb.Tablet{
					Alias:                &topodatapb.TabletAlias{Cell: "zone1", Uid: 200},
					Keyspace:             "testkeyspace",
					Shard:                "80-",
					Type:                 topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: protoutil.TimeToProto(time.Date(2006, time.January, 2, 17, 4, 5, 0, time.UTC)),
				},
			)
			factory.AddOperationError(memorytopo.Get, "keyspaces/testkeyspace/shards/.*/Shard", errors.New("shard record unavailable"))

			req := &vtctldatapb.GetTabletsRequest{
				TabletAliases: []*topodatapb.TabletAlias{
					{Cell: "zone1", Uid: 99},
					{Cell: "zone1", Uid: 100},
					{Cell: "zone1", Uid: 101},
					{Cell: "zone1", Uid: 200},
				},
				TabletType: tt.tabletType,
				Strict:     tt.strict,
			}
			if tt.byCell {
				req.TabletAliases = nil
				req.Cells = []string{"zone1"}
			}
			resp, err := vtctld.GetTablets(ctx, req)
			if tt.wantCode != vtrpc.Code_OK {
				require.ErrorContains(t, err, "shard record unavailable")
				assert.Equal(t, tt.wantCode, vterrors.Code(err))
				return
			}

			require.NoError(t, err)
			got := make(map[uint32]topodatapb.TabletType, len(resp.Tablets))
			for _, tablet := range resp.Tablets {
				got[tablet.Alias.Uid] = tablet.Type
			}
			assert.Equal(t, tt.expected, got)
		})
	}
}

func TestGetTopologyPath(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	ts := memorytopo.NewServer(ctx, "cell1", "cell2", "cell3")
	vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
		return NewVtctldServer(vtenv.NewTestEnv(), ts)
	})

	err := ts.CreateKeyspace(ctx, "keyspace1", &topodatapb.Keyspace{})
	require.NoError(t, err)

	testutil.AddTablets(ctx, t, ts, nil, &topodatapb.Tablet{
		Alias:         &topodatapb.TabletAlias{Cell: "cell1", Uid: 100},
		Hostname:      "localhost",
		Keyspace:      "keyspace1",
		MysqlHostname: "localhost",
		MysqlPort:     17100,
	})
	require.NoError(t, err)

	tests := []struct {
		name      string
		req       *vtctldatapb.GetTopologyPathRequest
		shouldErr bool
		expected  *vtctldatapb.GetTopologyPathResponse
	}{
		{
			name: "root path",
			req: &vtctldatapb.GetTopologyPathRequest{
				Path: "/",
			},
			expected: &vtctldatapb.GetTopologyPathResponse{
				Cell: &vtctldatapb.TopologyCell{
					Path:     "/",
					Children: []string{"global", "cell1", "cell2", "cell3"},
				},
			},
		},
		{
			name: "invalid path",
			req: &vtctldatapb.GetTopologyPathRequest{
				Path: "",
			},
			shouldErr: true,
		},
		{
			name: "global path",
			req: &vtctldatapb.GetTopologyPathRequest{
				Path: "/global",
			},
			expected: &vtctldatapb.GetTopologyPathResponse{
				Cell: &vtctldatapb.TopologyCell{
					Name:     "global",
					Path:     "/global",
					Children: []string{"cells", "keyspaces"},
				},
			},
		},
		{
			name: "terminal data path",
			req: &vtctldatapb.GetTopologyPathRequest{
				Path: "/cell1/tablets/cell1-0000000100/Tablet",
			},
			expected: &vtctldatapb.GetTopologyPathResponse{
				Cell: &vtctldatapb.TopologyCell{
					Name: "Tablet",
					Path: "/cell1/tablets/cell1-0000000100/Tablet",
					Data: func() string {
						tablet := &topodatapb.Tablet{
							Alias: &topodatapb.TabletAlias{
								Cell: "cell1",
								Uid:  100,
							},
							Hostname:      "localhost",
							Keyspace:      "keyspace1",
							MysqlHostname: "localhost",
							MysqlPort:     17100,
						}
						data, _ := topo.DecodeContent("/cell1/tablets/cell1-0000000100/Tablet", []byte(tablet.String()), false)
						return data
					}(),
				},
			},
		},
		{
			name: "terminal data path with data as json",
			req: &vtctldatapb.GetTopologyPathRequest{
				Path:   "/cell1/tablets/cell1-0000000100/Tablet",
				AsJson: true,
			},
			expected: &vtctldatapb.GetTopologyPathResponse{
				Cell: &vtctldatapb.TopologyCell{
					Name: "Tablet",
					Path: "/cell1/tablets/cell1-0000000100/Tablet",
					Data: func() string {
						tablet := &topodatapb.Tablet{
							Alias: &topodatapb.TabletAlias{
								Cell: "cell1",
								Uid:  100,
							},
							Hostname:      "localhost",
							Keyspace:      "keyspace1",
							MysqlHostname: "localhost",
							MysqlPort:     17100,
						}
						dataBytes, _ := protojson.MarshalOptions{Multiline: true, UseProtoNames: true}.Marshal(tablet)
						data, _ := topo.DecodeContent("/cell1/tablets/cell1-0000000100/Tablet", dataBytes, true)
						return data
					}(),
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			resp, err := vtctld.GetTopologyPath(ctx, tt.req)

			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			if resp.GetCell() != nil {
				// We cannot compare versions as the value is non-deterministic.
				resp.Cell.Version = 0
			}

			require.NoError(t, err)
			utils.MustMatch(t, tt.expected, resp)
		})
	}
}

func TestGetVSchema(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	ts := memorytopo.NewServer(ctx, "zone1")
	vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
		return NewVtctldServer(vtenv.NewTestEnv(), ts)
	})

	t.Run("found", func(t *testing.T) {
		err := ts.SaveVSchema(ctx, &topo.KeyspaceVSchemaInfo{
			Name: "testkeyspace",
			Keyspace: &vschemapb.Keyspace{
				Sharded: true,
				Vindexes: map[string]*vschemapb.Vindex{
					"v1": {
						Type: "hash",
					},
				},
			},
		})
		require.NoError(t, err)

		expected := &vtctldatapb.GetVSchemaResponse{
			VSchema: &vschemapb.Keyspace{
				Sharded: true,
				Vindexes: map[string]*vschemapb.Vindex{
					"v1": {
						Type: "hash",
					},
				},
			},
		}

		resp, err := vtctld.GetVSchema(ctx, &vtctldatapb.GetVSchemaRequest{
			Keyspace: "testkeyspace",
		})
		require.NoError(t, err)
		utils.MustMatch(t, expected, resp)
	})

	t.Run("not found", func(t *testing.T) {
		t.Parallel()

		_, err := vtctld.GetVSchema(ctx, &vtctldatapb.GetVSchemaRequest{
			Keyspace: "doesnotexist",
		})
		assert.Error(t, err)
	})
}

func TestLaunchSchemaMigration(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		tablets   []*topodatapb.Tablet
		tmc       *testutil.TabletManagerClient
		req       *vtctldatapb.LaunchSchemaMigrationRequest
		expected  *vtctldatapb.LaunchSchemaMigrationResponse
		shouldErr bool
	}{
		{
			tablets: []*topodatapb.Tablet{
				{
					Keyspace: "ks",
					Shard:    "-80",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type: topodatapb.TabletType_PRIMARY,
				},
				{
					Keyspace: "ks",
					Shard:    "80-",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  200,
					},
					Type: topodatapb.TabletType_PRIMARY,
				},
			},
			tmc: &testutil.TabletManagerClient{
				ExecuteQueryResults: map[string]struct {
					Response *querypb.QueryResult
					Error    error
				}{
					"zone1-0000000100": {
						Response: &querypb.QueryResult{
							RowsAffected: 1,
						},
					},
					"zone1-0000000200": {
						Response: &querypb.QueryResult{},
					},
				},
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000100": {},
					"zone1-0000000200": {},
				},
				ReloadSchemaResults: map[string]error{
					"zone1-0000000100": nil,
					"zone1-0000000200": nil,
				},
			},
			req: &vtctldatapb.LaunchSchemaMigrationRequest{
				Keyspace: "ks",
				Uuid:     "abc",
			},
			expected: &vtctldatapb.LaunchSchemaMigrationResponse{
				RowsAffectedByShard: map[string]uint64{
					"-80": 1,
					"80-": 0,
				},
			},
		},
		{
			name: "no shard primary",
			tablets: []*topodatapb.Tablet{
				{
					Keyspace: "ks",
					Shard:    "-80",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type: topodatapb.TabletType_PRIMARY,
				},
				{
					Keyspace: "ks",
					Shard:    "80-",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  200,
					},
					Type: topodatapb.TabletType_REPLICA,
				},
			},
			tmc: &testutil.TabletManagerClient{
				ExecuteQueryResults: map[string]struct {
					Response *querypb.QueryResult
					Error    error
				}{
					"zone1-0000000100": {
						Response: &querypb.QueryResult{},
					},
					"zone1-0000000200": {
						Response: &querypb.QueryResult{},
					},
				},
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000100": {},
					"zone1-0000000200": {},
				},
				ReloadSchemaResults: map[string]error{
					"zone1-0000000100": nil,
					"zone1-0000000200": nil,
				},
			},
			req: &vtctldatapb.LaunchSchemaMigrationRequest{
				Keyspace: "ks",
				Uuid:     "abc",
			},
			shouldErr: true,
		},
		{
			name: "executeQuery failure",
			tablets: []*topodatapb.Tablet{
				{
					Keyspace: "ks",
					Shard:    "-80",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type: topodatapb.TabletType_PRIMARY,
				},
				{
					Keyspace: "ks",
					Shard:    "80-",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  200,
					},
					Type: topodatapb.TabletType_PRIMARY,
				},
			},
			tmc: &testutil.TabletManagerClient{
				ExecuteQueryResults: map[string]struct {
					Response *querypb.QueryResult
					Error    error
				}{
					"zone1-0000000100": {
						Error: assert.AnError,
					},
					"zone1-0000000200": {
						Response: &querypb.QueryResult{},
					},
				},
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000100": {},
					"zone1-0000000200": {},
				},
				ReloadSchemaResults: map[string]error{
					"zone1-0000000100": nil,
					"zone1-0000000200": nil,
				},
			},
			req: &vtctldatapb.LaunchSchemaMigrationRequest{
				Keyspace: "ks",
				Uuid:     "abc",
			},
			shouldErr: true,
		},
		// execute query failure
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			ts := memorytopo.NewServer(ctx, "zone1")

			testutil.AddTablets(ctx, t, ts, &testutil.AddTabletOptions{
				AlsoSetShardPrimary: true,
			}, test.tablets...)

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, test.tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})

			resp, err := vtctld.LaunchSchemaMigration(ctx, test.req)
			if test.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, test.expected, resp)
		})
	}
}

func TestPingTablet(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	ts := memorytopo.NewServer(ctx, "zone1")
	testutil.AddTablet(ctx, t, ts, &topodatapb.Tablet{
		Alias: &topodatapb.TabletAlias{
			Cell: "zone1",
			Uid:  100,
		},
		Keyspace: "testkeyspace",
		Shard:    "-",
	}, nil)

	tests := []struct {
		name      string
		tmc       testutil.TabletManagerClient
		req       *vtctldatapb.PingTabletRequest
		expected  *vtctldatapb.PingTabletResponse
		shouldErr bool
	}{
		{
			name: "ok",
			tmc: testutil.TabletManagerClient{
				PingResults: map[string]error{
					"zone1-0000000100": nil,
				},
			},
			req: &vtctldatapb.PingTabletRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			expected: &vtctldatapb.PingTabletResponse{},
		},
		{
			name: "tablet not found",
			tmc: testutil.TabletManagerClient{
				PingResults: map[string]error{
					"zone1-0000000100": nil,
				},
			},
			req: &vtctldatapb.PingTabletRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone2",
					Uid:  404,
				},
			},
			shouldErr: true,
		},
		{
			name: "ping rpc error",
			tmc: testutil.TabletManagerClient{
				PingResults: map[string]error{
					"zone1-0000000100": assert.AnError,
				},
			},
			req: &vtctldatapb.PingTabletRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, &tt.tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})

			resp, err := vtctld.PingTablet(ctx, tt.req)
			if tt.shouldErr {
				require.Error(t, err)
				assert.Nil(t, resp)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.expected, resp)
		})
	}
}

func TestPlannedReparentShard(t *testing.T) {
	t.Parallel()

	ctx := t.Context()

	tests := []struct {
		name    string
		ts      *topo.Server
		tmc     tmclient.TabletManagerClient
		tablets []*topodatapb.Tablet

		req                 *vtctldatapb.PlannedReparentShardRequest
		expected            *vtctldatapb.PlannedReparentShardResponse
		expectEventsToOccur bool
		expectedErr         string
	}{
		{
			name: "successful reparent",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type: topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: &vttime.Time{
						Seconds: 100,
					},
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  200,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  101,
					},
					Type:     topodatapb.TabletType_RDONLY,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
			},
			tmc: &testutil.TabletManagerClient{
				DemotePrimaryResults: map[string]struct {
					Status *replicationdatapb.PrimaryStatus
					Error  error
				}{
					"zone1-0000000100": {
						Status: &replicationdatapb.PrimaryStatus{
							Position: "primary-demotion position",
						},
						Error: nil,
					},
				},
				GetGlobalStatusVarsResults: map[string]struct {
					Statuses map[string]string
					Error    error
				}{
					"zone1-0000000200": {
						Statuses: map[string]string{
							reparentutil.InnodbBufferPoolsDataVar: "123",
						},
					},
					"zone1-0000000101": {
						Statuses: map[string]string{
							reparentutil.InnodbBufferPoolsDataVar: "123",
						},
					},
					"zone1-0000000100": {
						Statuses: map[string]string{
							reparentutil.InnodbBufferPoolsDataVar: "123",
						},
					},
				},
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000100": {
						Position: "doesn't matter",
						Error:    nil,
					},
				},
				PopulateReparentJournalResults: map[string]error{
					"zone1-0000000200": nil,
				},
				PromoteReplicaResults: map[string]struct {
					Result string
					Error  error
				}{
					"zone1-0000000200": {
						Result: "promotion position",
						Error:  nil,
					},
				},
				SetReplicationSourceResults: map[string]error{
					"zone1-0000000200": nil, // waiting for primary-position during promotion
					// reparent SetReplicationSource calls
					"zone1-0000000100": nil,
					"zone1-0000000101": nil,
				},
				WaitForPositionResults: map[string]map[string]error{
					"zone1-0000000200": {
						"primary-demotion position": nil,
					},
				},
			},
			req: &vtctldatapb.PlannedReparentShardRequest{
				Keyspace: "testkeyspace",
				Shard:    "-",
				NewPrimary: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  200,
				},
				WaitReplicasTimeout: protoutil.DurationToProto(time.Millisecond * 10),
			},
			expected: &vtctldatapb.PlannedReparentShardResponse{
				Keyspace: "testkeyspace",
				Shard:    "-",
				PromotedPrimary: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  200,
				},
			},
			expectEventsToOccur: true,
		},
		{
			// Note: this is testing the error-handling done in
			// (*VtctldServer).PlannedReparentShard, not the logic of an PRS.
			// That logic is tested in reparentutil, and not here. Therefore,
			// the simplest way to trigger a failure is to attempt an PRS on a
			// shard that does not exist.
			name:    "failed reparent",
			ts:      memorytopo.NewServer(ctx, "zone1"),
			tablets: nil,
			req: &vtctldatapb.PlannedReparentShardRequest{
				Keyspace: "testkeyspace",
				Shard:    "-",
			},
			expectEventsToOccur: false,
			expectedErr:         "node doesn't exist: keyspaces/testkeyspace/shards/-",
		},
		{
			name: "invalid WaitReplicasTimeout",
			req: &vtctldatapb.PlannedReparentShardRequest{
				WaitReplicasTimeout: &vttime.Duration{
					Seconds: -1,
					Nanos:   1,
				},
			},
			expectedErr: func() string {
				duration := &vttime.Duration{
					Seconds: -1,
					Nanos:   1,
				}
				return fmt.Sprintf("duration: %v is out of range for time.Duration", duration)
			}(),
		},
		{
			name: "tablet unreachable",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type: topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: &vttime.Time{
						Seconds: 100,
					},
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  200,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  101,
					},
					Type:     topodatapb.TabletType_RDONLY,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
			},
			tmc: &testutil.TabletManagerClient{
				GetGlobalStatusVarsResults: map[string]struct {
					Statuses map[string]string
					Error    error
				}{
					"zone1-0000000200": {
						Error: errors.New("global status vars failed"),
					},
					"zone1-0000000101": {
						Statuses: map[string]string{
							reparentutil.InnodbBufferPoolsDataVar: "123",
						},
					},
					"zone1-0000000100": {
						Statuses: map[string]string{
							reparentutil.InnodbBufferPoolsDataVar: "123",
						},
					},
				},
			},
			req: &vtctldatapb.PlannedReparentShardRequest{
				Keyspace: "testkeyspace",
				Shard:    "-",
				NewPrimary: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  200,
				},
				WaitReplicasTimeout: protoutil.DurationToProto(time.Millisecond * 10),
			},
			expectEventsToOccur: true,
			expectedErr:         "global status vars failed",
		},
		{
			// Regression test: when reparentShardLocked returns an error before populating
			// ev.ShardInfo (e.g. the ExpectedPrimary check fires before ev.ShardInfo is
			// assigned), the response must still carry the keyspace/shard from the request
			// rather than empty strings.
			name: "response preserves keyspace/shard when reparent fails before ShardInfo is populated",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type: topodatapb.TabletType_PRIMARY,
					PrimaryTermStartTime: &vttime.Time{
						Seconds: 100,
					},
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
			},
			tmc: &testutil.TabletManagerClient{},
			req: &vtctldatapb.PlannedReparentShardRequest{
				Keyspace: "testkeyspace",
				Shard:    "-",
				// ExpectedPrimary deliberately points to a non-existent tablet so that
				// reparentShardLocked fails the expected-primary check before assigning
				// ev.ShardInfo, leaving ev.ShardInfo zero-valued.
				ExpectedPrimary: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  999,
				},
			},
			expected: &vtctldatapb.PlannedReparentShardResponse{
				Keyspace: "testkeyspace",
				Shard:    "-",
			},
			expectEventsToOccur: false,
			expectedErr:         "primary zone1-0000000100 is not equal to expected alias zone1-0000000999",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			testutil.AddTablets(ctx, t, tt.ts, &testutil.AddTabletOptions{
				AlsoSetShardPrimary:  true,
				ForceSetShardPrimary: true,
				SkipShardCreation:    false,
			}, tt.tablets...)

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, tt.ts, tt.tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			resp, err := vtctld.PlannedReparentShard(ctx, tt.req)

			// We defer this because we want to check in both error and non-
			// error cases, but after the main set of assertions for those
			// cases.
			defer func() {
				if !tt.expectEventsToOccur {
					testutil.AssertNoLogutilEventsOccurred(t, resp, "expected no events to occur during ERS")

					return
				}

				testutil.AssertLogutilEventsOccurred(t, resp, "expected events to occur during ERS")
			}()

			if tt.expectedErr != "" {
				assert.EqualError(t, err, tt.expectedErr)
				if tt.expected != nil {
					require.NotNil(t, resp)
					testutil.AssertPlannedReparentShardResponsesEqual(t, tt.expected, resp)
				}

				return
			}

			require.NoError(t, err)
			testutil.AssertPlannedReparentShardResponsesEqual(t, tt.expected, resp)
		})
	}
}

func TestRebuildKeyspaceGraph(t *testing.T) {
	t.Parallel()

	t.Run("ok", func(t *testing.T) {
		t.Parallel()

		ctx := t.Context()

		ts := memorytopo.NewServer(ctx, "zone1")
		testutil.AddKeyspace(ctx, t, ts, &vtctldatapb.Keyspace{
			Name: "testkeyspace",
		})
		vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
			return NewVtctldServer(vtenv.NewTestEnv(), ts)
		})

		_, err := vtctld.RebuildKeyspaceGraph(ctx, &vtctldatapb.RebuildKeyspaceGraphRequest{
			Keyspace: "testkeyspace",
		})
		assert.NoError(t, err)
	})

	t.Run("no such keyspace", func(t *testing.T) {
		t.Parallel()

		ctx := t.Context()

		ts := memorytopo.NewServer(ctx, "zone1")
		vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
			return NewVtctldServer(vtenv.NewTestEnv(), ts)
		})

		_, err := vtctld.RebuildKeyspaceGraph(t.Context(), &vtctldatapb.RebuildKeyspaceGraphRequest{
			Keyspace: "testkeyspace",
		})
		assert.Error(t, err)
	})

	t.Run("topo unavailable", func(t *testing.T) {
		t.Parallel()

		ctx := t.Context()

		ts, factory := memorytopo.NewServerAndFactory(ctx, "zone1")
		testutil.AddKeyspace(ctx, t, ts, &vtctldatapb.Keyspace{
			Name: "testkeyspace",
		})
		vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
			return NewVtctldServer(vtenv.NewTestEnv(), ts)
		})
		factory.SetError(assert.AnError)

		_, err := vtctld.RebuildKeyspaceGraph(ctx, &vtctldatapb.RebuildKeyspaceGraphRequest{
			Keyspace: "testkeyspace",
		})
		assert.Error(t, err)
	})

	t.Run("lock error", func(t *testing.T) {
		t.Parallel()

		ctx := t.Context()

		ts := memorytopo.NewServer(ctx, "zone1")
		testutil.AddKeyspace(ctx, t, ts, &vtctldatapb.Keyspace{
			Name: "testkeyspace",
		})
		vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
			return NewVtctldServer(vtenv.NewTestEnv(), ts)
		})

		lctx, unlock, lerr := ts.LockKeyspace(t.Context(), "testkeyspace", "test lock")
		require.NoError(t, lerr, "could not lock keyspace for testing")

		defer unlock(&lerr)
		defer func() { require.NoError(t, lerr, "could not unlock testkeyspace after test") }()

		_, err := vtctld.RebuildKeyspaceGraph(lctx, &vtctldatapb.RebuildKeyspaceGraphRequest{
			Keyspace: "testkeyspace",
		})
		assert.Error(t, err)
	})
}

func TestRebuildVSchemaGraph(t *testing.T) {
	t.Parallel()

	req := &vtctldatapb.RebuildVSchemaGraphRequest{}
	tests := []struct {
		name      string
		topoDown  bool
		shouldErr bool
	}{
		{
			name: "success",
		},
		{
			name:      "topo down",
			topoDown:  true,
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()

			ts, factory := memorytopo.NewServerAndFactory(ctx, "zone1")
			if tt.topoDown {
				factory.SetError(errors.New("topo down for testing"))
			}

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			_, err := vtctld.RebuildVSchemaGraph(ctx, req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			assert.NoError(t, err)
		})
	}
}

func TestRefreshState(t *testing.T) {
	t.Parallel()

	ctx := t.Context()

	tests := []struct {
		name              string
		ts                *topo.Server
		tablet            *topodatapb.Tablet
		refreshStateError error
		req               *vtctldatapb.RefreshStateRequest
		shouldErr         bool
	}{
		{
			name: "success",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			refreshStateError: nil,
			req: &vtctldatapb.RefreshStateRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
		},
		{
			name:      "tablet alias nil",
			ts:        memorytopo.NewServer(ctx),
			req:       &vtctldatapb.RefreshStateRequest{},
			shouldErr: true,
		},
		{
			name: "tablet not found",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			refreshStateError: nil,
			req: &vtctldatapb.RefreshStateRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  400,
				},
			},
			shouldErr: true,
		},
		{
			name: "RefreshState failed",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tablet: &topodatapb.Tablet{
				Alias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			refreshStateError: fmt.Errorf("%w: RefreshState failed", assert.AnError),
			req: &vtctldatapb.RefreshStateRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var tmc testutil.TabletManagerClient
			if tt.tablet != nil {
				testutil.AddTablet(ctx, t, tt.ts, tt.tablet, nil)
				tmc.RefreshStateResults = map[string]error{
					topoproto.TabletAliasString(tt.tablet.Alias): tt.refreshStateError,
				}
			}

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, tt.ts, &tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			_, err := vtctld.RefreshState(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			assert.NoError(t, err)
		})
	}
}

func TestRefreshStateByShard(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	tests := []struct {
		name               string
		ts                 *topo.Server
		tablets            []*topodatapb.Tablet
		refreshStateErrors []error // must have len(tablets)
		req                *vtctldatapb.RefreshStateByShardRequest
		expected           *vtctldatapb.RefreshStateByShardResponse
		shouldErr          bool
	}{
		{
			name: "success",
			ts:   memorytopo.NewServer(ctx, "zone1", "zone2"),
			tablets: []*topodatapb.Tablet{
				{
					Hostname: "zone1-100",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "ks",
					Shard:    "-",
				},
				{
					Hostname: "zone2-100",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone2",
						Uid:  100,
					},
					Keyspace: "ks",
					Shard:    "-",
				},
			},
			refreshStateErrors: []error{
				nil, // zone1-100
				nil, // zone2-100
			},
			req: &vtctldatapb.RefreshStateByShardRequest{
				Keyspace: "ks",
				Shard:    "-",
			},
			expected: &vtctldatapb.RefreshStateByShardResponse{},
		},
		{
			name: "cell filtering",
			ts:   memorytopo.NewServer(ctx, "zone1", "zone2"),
			tablets: []*topodatapb.Tablet{
				{
					Hostname: "zone1-100",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "ks",
					Shard:    "-",
				},
				{
					Hostname: "zone2-100",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone2",
						Uid:  100,
					},
					Keyspace: "ks",
					Shard:    "-",
				},
			},
			refreshStateErrors: []error{
				nil,
				fmt.Errorf("%w: RefreshState failed on zone2-100", assert.AnError),
			},
			req: &vtctldatapb.RefreshStateByShardRequest{
				Keyspace: "ks",
				Shard:    "-",
				Cells:    []string{"zone1"}, // If we didn't filter, we would get IsPartialRefresh=true because of the failure in zone2.
			},
			expected: &vtctldatapb.RefreshStateByShardResponse{
				IsPartialRefresh:      false,
				PartialRefreshDetails: "",
			},
			shouldErr: false,
		},
		{
			name: "partial result",
			ts:   memorytopo.NewServer(ctx, "zone1", "zone2"),
			tablets: []*topodatapb.Tablet{
				{
					Hostname: "zone1-100",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "ks",
					Shard:    "-",
				},
				{
					Hostname: "zone2-100",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone2",
						Uid:  100,
					},
					Keyspace: "ks",
					Shard:    "-",
				},
			},
			refreshStateErrors: []error{
				nil,
				fmt.Errorf("%w: RefreshState failed on zone2-100", assert.AnError),
			},
			req: &vtctldatapb.RefreshStateByShardRequest{
				Keyspace: "ks",
				Shard:    "-",
			},
			expected: &vtctldatapb.RefreshStateByShardResponse{
				IsPartialRefresh:      true,
				PartialRefreshDetails: "failed to refresh tablet zone2-0000000100: assert.AnError general error for testing: RefreshState failed on zone2-100",
			},
			shouldErr: false,
		},
		{
			name:      "missing keyspace argument",
			ts:        memorytopo.NewServer(ctx),
			req:       &vtctldatapb.RefreshStateByShardRequest{},
			shouldErr: true,
		},
		{
			name: "missing shard argument",
			ts:   memorytopo.NewServer(ctx),
			req: &vtctldatapb.RefreshStateByShardRequest{
				Keyspace: "ks",
			},
			shouldErr: true,
		},
		{
			name: "shard not found",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "ks",
					Shard:    "-80",
				},
			},
			refreshStateErrors: []error{nil},
			req: &vtctldatapb.RefreshStateByShardRequest{
				Keyspace: "ks2",
				Shard:    "-",
			},
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Len(t, tt.refreshStateErrors, len(tt.tablets), "Invalid test case: must have one refreshStateError for each tablet")

			tmc := &testutil.TabletManagerClient{
				RefreshStateResults: make(map[string]error, len(tt.tablets)),
			}
			testutil.AddTablets(ctx, t, tt.ts, nil, tt.tablets...)
			for i, tablet := range tt.tablets {
				key := topoproto.TabletAliasString(tablet.Alias)
				tmc.RefreshStateResults[key] = tt.refreshStateErrors[i]
			}

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, tt.ts, tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			resp, err := vtctld.RefreshStateByShard(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, tt.expected, resp)
		})
	}
}

func TestReloadSchema(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		tablets   []*topodatapb.Tablet
		tmc       testutil.TabletManagerClient
		req       *vtctldatapb.ReloadSchemaRequest
		shouldErr bool
	}{
		{
			name: "ok",
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
				},
			},
			tmc: testutil.TabletManagerClient{
				ReloadSchemaResults: map[string]error{
					"zone1-0000000100": nil,
				},
			},
			req: &vtctldatapb.ReloadSchemaRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
		},
		{
			name: "tablet not found",
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
				},
			},
			tmc: testutil.TabletManagerClient{
				ReloadSchemaResults: map[string]error{
					"zone1-0000000100": nil,
				},
			},
			req: &vtctldatapb.ReloadSchemaRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  404,
				},
			},
			shouldErr: true,
		},
		{
			name: "tmc failure",
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
				},
			},
			tmc: testutil.TabletManagerClient{
				ReloadSchemaResults: map[string]error{
					"zone1-0000000100": assert.AnError,
				},
			},
			req: &vtctldatapb.ReloadSchemaRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()

			ts := memorytopo.NewServer(ctx, "zone1")
			testutil.AddTablets(ctx, t, ts, nil, tt.tablets...)

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, &tt.tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			_, err := vtctld.ReloadSchema(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
		})
	}
}

func TestReloadSchemaKeyspace(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		tablets   []*topodatapb.Tablet
		tmc       testutil.TabletManagerClient
		req       *vtctldatapb.ReloadSchemaKeyspaceRequest
		expected  *vtctldatapb.ReloadSchemaKeyspaceResponse
		shouldErr bool
	}{
		{
			name: "ok",
			tablets: []*topodatapb.Tablet{
				{
					Keyspace: "ks1",
					Shard:    "-80",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type: topodatapb.TabletType_PRIMARY,
				},
				{
					Keyspace: "ks1",
					Shard:    "-80",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone2",
						Uid:  200,
					},
					Type: topodatapb.TabletType_REPLICA,
				},
				{
					Keyspace: "ks1",
					Shard:    "80-",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  101,
					},
					Type: topodatapb.TabletType_PRIMARY,
				},
				{
					Keyspace: "ks1",
					Shard:    "80-",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone2",
						Uid:  201,
					},
					Type: topodatapb.TabletType_REPLICA,
				},
			},
			tmc: testutil.TabletManagerClient{
				ReloadSchemaResults: map[string]error{
					"zone2-0000000200": nil,
					"zone2-0000000201": nil,
				},
			},
			req: &vtctldatapb.ReloadSchemaKeyspaceRequest{
				Keyspace: "ks1",
			},
			expected: &vtctldatapb.ReloadSchemaKeyspaceResponse{},
		},
		{
			name: "keyspace not found",
			req: &vtctldatapb.ReloadSchemaKeyspaceRequest{
				Keyspace: "ks1",
			},
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()

			ts := memorytopo.NewServer(ctx, "zone1", "zone2", "zone3")
			testutil.AddTablets(ctx, t, ts, &testutil.AddTabletOptions{
				AlsoSetShardPrimary: true,
			}, tt.tablets...)

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, &tt.tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			resp, err := vtctld.ReloadSchemaKeyspace(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)

			// ReloadSchemaKeyspace does each shard concurrently, so we sort
			// here to reduce flakes.
			sort.Sort(testutil.EventValueSorter(resp.Events))
			sort.Sort(testutil.EventValueSorter(tt.expected.Events))

			testutil.AssertLogutilEventsMatch(t, tt.expected.Events, resp.Events)
		})
	}
}

func TestReloadSchemaShard(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		tablets   []*topodatapb.Tablet
		tmc       testutil.TabletManagerClient
		req       *vtctldatapb.ReloadSchemaShardRequest
		expected  *vtctldatapb.ReloadSchemaShardResponse
		shouldErr bool
	}{
		{
			name: "ok",
			tablets: []*topodatapb.Tablet{
				{
					Keyspace: "ks1",
					Shard:    "-",
					Type:     topodatapb.TabletType_PRIMARY,
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
				},
				{
					Keyspace: "ks1",
					Shard:    "-",
					Type:     topodatapb.TabletType_REPLICA,
					Alias: &topodatapb.TabletAlias{
						Cell: "zone2",
						Uid:  200,
					},
				},
				{
					Keyspace: "ks1",
					Shard:    "-",
					Type:     topodatapb.TabletType_REPLICA,
					Alias: &topodatapb.TabletAlias{
						Cell: "zone3",
						Uid:  300,
					},
				},
			},
			tmc: testutil.TabletManagerClient{
				ReloadSchemaResults: map[string]error{
					"zone1-0000000100": assert.AnError, // without IncludePrimary this is fine.
					"zone2-0000000200": nil,
					"zone3-0000000300": nil,
				},
			},
			req: &vtctldatapb.ReloadSchemaShardRequest{
				Keyspace: "ks1",
				Shard:    "-",
			},
			expected:  &vtctldatapb.ReloadSchemaShardResponse{},
			shouldErr: false,
		},
		{
			name: "shard not found",
			req: &vtctldatapb.ReloadSchemaShardRequest{
				Keyspace: "ks1",
				Shard:    "-",
			},
			expected: &vtctldatapb.ReloadSchemaShardResponse{
				Events: []*logutilpb.Event{
					{
						Value: `ReloadSchemaShard\(ks1/-\) failed to load tablet list, will not reload schema \(use vtctl ReloadSchemaShard to try again\):.*$`,
					},
				},
			},
		},
		{
			name: "include primary, with failure",
			tablets: []*topodatapb.Tablet{
				{
					Keyspace: "ks1",
					Shard:    "-",
					Type:     topodatapb.TabletType_PRIMARY,
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
				},
				{
					Keyspace: "ks1",
					Shard:    "-",
					Type:     topodatapb.TabletType_REPLICA,
					Alias: &topodatapb.TabletAlias{
						Cell: "zone2",
						Uid:  200,
					},
				},
				{
					Keyspace: "ks1",
					Shard:    "-",
					Type:     topodatapb.TabletType_REPLICA,
					Alias: &topodatapb.TabletAlias{
						Cell: "zone3",
						Uid:  300,
					},
				},
			},
			tmc: testutil.TabletManagerClient{
				ReloadSchemaResults: map[string]error{
					"zone1-0000000100": assert.AnError, // with IncludePrimary this triggers an event
					"zone2-0000000200": nil,
					"zone3-0000000300": nil,
				},
			},
			req: &vtctldatapb.ReloadSchemaShardRequest{
				Keyspace:       "ks1",
				Shard:          "-",
				IncludePrimary: true,
			},
			expected: &vtctldatapb.ReloadSchemaShardResponse{
				Events: []*logutilpb.Event{
					{
						Value: "Failed to reload schema on replica tablet zone1-0000000100 in ks1/-.*$",
					},
				},
			},
			shouldErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()

			ts := memorytopo.NewServer(ctx, "zone1", "zone2", "zone3")
			testutil.AddTablets(ctx, t, ts, &testutil.AddTabletOptions{
				AlsoSetShardPrimary: true,
			}, tt.tablets...)

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, &tt.tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			resp, err := vtctld.ReloadSchemaShard(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			testutil.AssertLogutilEventsMatch(t, tt.expected.Events, resp.Events)
		})
	}
}

func TestRemoveBackup(t *testing.T) {
	ctx := t.Context()
	ts := memorytopo.NewServer(ctx)
	vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
		return NewVtctldServer(vtenv.NewTestEnv(), ts)
	})

	setup := func() {
		testutil.BackupStorage.Backups = map[string][]string{
			"testkeyspace/-": {"backup1", "backup2", "backup3"},
		}
	}

	t.Run("ok", func(t *testing.T) {
		setup()
		_, err := vtctld.RemoveBackup(ctx, &vtctldatapb.RemoveBackupRequest{
			Keyspace: "testkeyspace",
			Shard:    "-",
			Name:     "backup2",
		})

		require.NoError(t, err)

		resp, err := vtctld.GetBackups(ctx, &vtctldatapb.GetBackupsRequest{
			Keyspace: "testkeyspace",
			Shard:    "-",
		})
		require.NoError(t, err)

		var backupNames []string
		for _, bi := range resp.Backups {
			backupNames = append(backupNames, bi.Name)
		}
		utils.MustMatch(t, []string{"backup1", "backup3"}, backupNames, "expected \"backup2\" to be removed")
	})

	t.Run("no bucket found", func(t *testing.T) {
		setup()
		_, err := vtctld.RemoveBackup(ctx, &vtctldatapb.RemoveBackupRequest{
			Keyspace: "notfound",
			Shard:    "-",
			Name:     "somebackup",
		})
		assert.Error(t, err)
	})

	t.Run("no backup found in bucket", func(t *testing.T) {
		setup()
		_, err := vtctld.RemoveBackup(ctx, &vtctldatapb.RemoveBackupRequest{
			Keyspace: "testkeyspace",
			Shard:    "-",
			Name:     "notfound",
		})
		assert.Error(t, err)
	})
}

func TestRemoveKeyspaceCell(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name                    string
		keyspace                *vtctldatapb.Keyspace
		shards                  []*vtctldatapb.Shard
		topoError               error
		topoIsLocked            bool
		srvKeyspaceDoesNotExist bool
		req                     *vtctldatapb.RemoveKeyspaceCellRequest
		expected                *vtctldatapb.RemoveKeyspaceCellResponse
		shouldErr               bool
	}{
		{
			name:     "success",
			keyspace: nil,
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
				},
			},
			topoError:               nil,
			topoIsLocked:            false,
			srvKeyspaceDoesNotExist: false,
			req: &vtctldatapb.RemoveKeyspaceCellRequest{
				Keyspace: "testkeyspace",
				Cell:     "zone1",
			},
			expected:  &vtctldatapb.RemoveKeyspaceCellResponse{},
			shouldErr: false,
		},
		{
			name: "success/empty keyspace",
			keyspace: &vtctldatapb.Keyspace{
				Name:     "testkeyspace",
				Keyspace: &topodatapb.Keyspace{},
			},
			shards:                  nil,
			topoError:               nil,
			topoIsLocked:            false,
			srvKeyspaceDoesNotExist: false,
			req: &vtctldatapb.RemoveKeyspaceCellRequest{
				Keyspace: "testkeyspace",
				Cell:     "zone1",
			},
			expected:  &vtctldatapb.RemoveKeyspaceCellResponse{},
			shouldErr: false,
		},
		{
			name: "keyspace not found",
			keyspace: &vtctldatapb.Keyspace{
				Name:     "otherkeyspace",
				Keyspace: &topodatapb.Keyspace{},
			},
			shards:                  nil,
			topoError:               nil,
			topoIsLocked:            false,
			srvKeyspaceDoesNotExist: false,
			req: &vtctldatapb.RemoveKeyspaceCellRequest{
				Keyspace: "testkeyspace",
				Cell:     "zone1",
			},
			expected:  nil,
			shouldErr: true,
		},
		{
			name:     "topo is down",
			keyspace: nil,
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
				},
			},
			topoError:               assert.AnError,
			topoIsLocked:            false,
			srvKeyspaceDoesNotExist: false,
			req: &vtctldatapb.RemoveKeyspaceCellRequest{
				Keyspace: "testkeyspace",
				Cell:     "zone1",
			},
			expected:  nil,
			shouldErr: true,
		},
		{
			name:     "topo is locked",
			keyspace: nil,
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
				},
			},
			topoError:               nil,
			topoIsLocked:            true,
			srvKeyspaceDoesNotExist: false,
			req: &vtctldatapb.RemoveKeyspaceCellRequest{
				Keyspace: "testkeyspace",
				Cell:     "zone1",
			},
			expected:  nil,
			shouldErr: true,
		},
		{
			name:     "srvkeyspace already deleted",
			keyspace: nil,
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
				},
			},
			topoError:               nil,
			topoIsLocked:            false,
			srvKeyspaceDoesNotExist: true,
			req: &vtctldatapb.RemoveKeyspaceCellRequest{
				Keyspace: "testkeyspace",
				Cell:     "zone1",
			},
			expected:  nil,
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cells := []string{"zone1", "zone2", "zone3"}

			ctx := t.Context()
			ts, topofactory := memorytopo.NewServerAndFactory(ctx, cells...)
			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})

			// Setup topo
			if tt.keyspace != nil {
				testutil.AddKeyspace(ctx, t, ts, tt.keyspace)
			}

			testutil.AddShards(ctx, t, ts, tt.shards...)

			// For certain tests, we don't actually create the SrvKeyspace
			// object.
			if !tt.srvKeyspaceDoesNotExist {
				updateSrvKeyspace := func(keyspace string) {
					for _, cell := range cells {
						err := ts.UpdateSrvKeyspace(ctx, cell, keyspace, &topodatapb.SrvKeyspace{})
						require.NoError(t, err, "could not create empty SrvKeyspace for keyspace %s in cell %s", tt.req.Keyspace, cell)
					}
				}

				updateSrvKeyspace(tt.req.Keyspace)
				if tt.keyspace != nil {
					updateSrvKeyspace(tt.keyspace.Name)
				}
			}

			// Set errors and locks
			if tt.topoError != nil {
				topofactory.SetError(tt.topoError)
			}

			if tt.topoIsLocked {
				lctx, unlock, err := ts.LockKeyspace(ctx, tt.req.Keyspace, "testing locked keyspace")
				require.NoError(t, err, "cannot lock keyspace %s", tt.req.Keyspace)
				defer unlock(&err)

				ctx = lctx
			}

			resp, err := vtctld.RemoveKeyspaceCell(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, tt.expected, resp)
		})
	}
}

func TestRemoveShardCell(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name              string
		servingCells      []string
		shards            []*vtctldatapb.Shard
		replicationGraphs []*topo.ShardReplicationInfo
		topoError         error
		topoIsLocked      bool
		req               *vtctldatapb.RemoveShardCellRequest
		expected          *vtctldatapb.RemoveShardCellResponse
		shouldErr         bool
	}{
		{
			name: "success",
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
				},
			},
			replicationGraphs: []*topo.ShardReplicationInfo{
				topo.NewShardReplicationInfo(&topodatapb.ShardReplication{
					Nodes: []*topodatapb.ShardReplication_Node{
						{
							TabletAlias: &topodatapb.TabletAlias{
								Cell: "zone1",
								Uid:  100,
							},
						},
					},
				}, "zone1", "testkeyspace", "-"),
				topo.NewShardReplicationInfo(&topodatapb.ShardReplication{
					Nodes: []*topodatapb.ShardReplication_Node{
						{
							TabletAlias: &topodatapb.TabletAlias{
								Cell: "zone2",
								Uid:  200,
							},
						},
					},
				}, "zone2", "testkeyspace", "-"),
				topo.NewShardReplicationInfo(&topodatapb.ShardReplication{
					Nodes: []*topodatapb.ShardReplication_Node{
						{
							TabletAlias: &topodatapb.TabletAlias{
								Cell: "zone3",
								Uid:  300,
							},
						},
					},
				}, "zone3", "testkeyspace", "-"),
			},
			req: &vtctldatapb.RemoveShardCellRequest{
				Keyspace:  "testkeyspace",
				ShardName: "-",
				Cell:      "zone2",
				Recursive: true,
			},
			expected:  &vtctldatapb.RemoveShardCellResponse{},
			shouldErr: false,
		},
		{
			name: "success/no tablets",
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
				},
			},
			req: &vtctldatapb.RemoveShardCellRequest{
				Keyspace:  "testkeyspace",
				ShardName: "-",
				Cell:      "zone2",
			},
			expected:  &vtctldatapb.RemoveShardCellResponse{},
			shouldErr: false,
		},
		{
			name:              "nonexistent shard",
			shards:            nil,
			replicationGraphs: nil,
			req: &vtctldatapb.RemoveShardCellRequest{
				Keyspace:  "testkeyspace",
				ShardName: "-",
				Cell:      "zone2",
			},
			expected:  nil,
			shouldErr: true,
		},
		{
			name: "cell does not exist",
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
				},
			},
			req: &vtctldatapb.RemoveShardCellRequest{
				Keyspace:  "testkeyspace",
				ShardName: "-",
				Cell:      "fourthzone",
			},
			expected:  nil,
			shouldErr: true,
		},
		{
			name: "cell not in serving list",
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
				},
			},
			servingCells:      []string{"zone1"},
			replicationGraphs: nil,
			req: &vtctldatapb.RemoveShardCellRequest{
				Keyspace:  "testkeyspace",
				ShardName: "-",
				Cell:      "zone2",
			},
			expected:  nil,
			shouldErr: true,
		},
		{
			name: "tablets/non-recursive",
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
				},
			},
			replicationGraphs: []*topo.ShardReplicationInfo{
				topo.NewShardReplicationInfo(&topodatapb.ShardReplication{
					Nodes: []*topodatapb.ShardReplication_Node{
						{
							TabletAlias: &topodatapb.TabletAlias{
								Cell: "zone1",
								Uid:  100,
							},
						},
					},
				}, "zone1", "testkeyspace", "-"),
				topo.NewShardReplicationInfo(&topodatapb.ShardReplication{
					Nodes: []*topodatapb.ShardReplication_Node{
						{
							TabletAlias: &topodatapb.TabletAlias{
								Cell: "zone2",
								Uid:  200,
							},
						},
					},
				}, "zone2", "testkeyspace", "-"),
				topo.NewShardReplicationInfo(&topodatapb.ShardReplication{
					Nodes: []*topodatapb.ShardReplication_Node{
						{
							TabletAlias: &topodatapb.TabletAlias{
								Cell: "zone3",
								Uid:  300,
							},
						},
					},
				}, "zone3", "testkeyspace", "-"),
			},
			req: &vtctldatapb.RemoveShardCellRequest{
				Keyspace:  "testkeyspace",
				ShardName: "-",
				Cell:      "zone2",
				Recursive: false, // non-recursive + replication graph = failure
			},
			expected:  nil,
			shouldErr: true,
		},
		{
			name: "topo server down",
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
				},
			},
			replicationGraphs: nil,
			req: &vtctldatapb.RemoveShardCellRequest{
				Keyspace:  "testkeyspace",
				ShardName: "-",
				Cell:      "zone2",
			},
			topoError:    assert.AnError,
			topoIsLocked: false,
			expected:     nil,
			shouldErr:    true,
		},
		// Not sure how to set up this test case.
		// {
		// 	name: "topo server down for replication check/no force",
		// },
		// Not sure how to set up this test case.
		// {
		// 	name: "topo server down for replication check/force",
		// },
		{
			name: "cannot lock keyspace",
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
				},
			},
			replicationGraphs: nil,
			req: &vtctldatapb.RemoveShardCellRequest{
				Keyspace:  "testkeyspace",
				ShardName: "-",
				Cell:      "zone2",
			},
			topoError:    nil,
			topoIsLocked: true,
			expected:     nil,
			shouldErr:    true,
		},
		// Not sure how to set up this test case.
		// {
		// 	name: "cannot delete srvkeyspace partition",
		// },
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cells := []string{"zone1", "zone2", "zone3"}

			ctx := t.Context()
			ts, topofactory := memorytopo.NewServerAndFactory(ctx, cells...)
			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})

			// Setup shard topos and replication graphs.
			testutil.AddShards(ctx, t, ts, tt.shards...)
			testutil.SetupReplicationGraphs(ctx, t, ts, tt.replicationGraphs...)

			// Set up srvkeyspace partitions; a little gross.
			servingCells := tt.servingCells
			if servingCells == nil { // we expect an explicit empty list to have a shard with no serving cells
				servingCells = cells
			}

			for _, shard := range tt.shards {
				lctx, unlock, lerr := ts.LockKeyspace(ctx, shard.Keyspace, "initializing serving graph for test")
				require.NoError(t, lerr, "cannot lock keyspace %s to initialize serving graph", shard.Keyspace)

				for _, cell := range servingCells {
					err := ts.UpdateSrvKeyspace(lctx, cell, shard.Keyspace, &topodatapb.SrvKeyspace{
						Partitions: []*topodatapb.SrvKeyspace_KeyspacePartition{
							{
								ServedType: topodatapb.TabletType_REPLICA,
								ShardReferences: []*topodatapb.ShardReference{
									{
										Name: shard.Name,
									},
								},
							},
						},
					})
					require.NoError(t, err, "cannot update srvkeyspace for %s/%s in cell %v", shard.Keyspace, shard.Name, cell)
				}

				unlock(&lerr)
			}

			// Set errors and locks.
			if tt.topoError != nil {
				topofactory.SetError(tt.topoError)
			}

			if tt.topoIsLocked {
				lctx, unlock, err := ts.LockKeyspace(ctx, tt.req.Keyspace, "testing locked keyspace")
				require.NoError(t, err, "cannot lock keyspace %s", tt.req.Keyspace)
				defer unlock(&err)

				// Need to use the lock ctx in the RPC call so we fail when
				// attempting to lock the keyspace rather than waiting forever
				// for the lock. Explicitly setting a deadline would be another
				// way to achieve this.
				ctx = lctx
			}

			// Make the RPC and assert things about it.
			resp, err := vtctld.RemoveShardCell(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, tt.expected, resp)
		})
	}
}

func TestReparentTablet(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		tmc       tmclient.TabletManagerClient
		tablets   []*topodatapb.Tablet
		shards    []*vtctldatapb.Shard
		topoErr   error
		req       *vtctldatapb.ReparentTabletRequest
		expected  *vtctldatapb.ReparentTabletResponse
		shouldErr bool
	}{
		{
			name: "success",
			tmc: &testutil.TabletManagerClient{
				SetReplicationSourceResults: map[string]error{
					"zone1-0000000100": nil,
				},
			},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone2",
						Uid:  200,
					},
					Type:     topodatapb.TabletType_PRIMARY,
					Keyspace: "testkeyspace",
					Shard:    "-",
					PrimaryTermStartTime: &vttime.Time{
						Seconds: 1000,
					},
				},
			},
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
					Shard: &topodatapb.Shard{
						PrimaryAlias: &topodatapb.TabletAlias{
							Cell: "zone2",
							Uid:  200,
						},
						PrimaryTermStartTime: &vttime.Time{
							Seconds: 1000,
						},
						IsPrimaryServing: true,
					},
				},
			},
			req: &vtctldatapb.ReparentTabletRequest{
				Tablet: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			expected: &vtctldatapb.ReparentTabletResponse{
				Keyspace: "testkeyspace",
				Shard:    "-",
				Primary: &topodatapb.TabletAlias{
					Cell: "zone2",
					Uid:  200,
				},
			},
			shouldErr: false,
		},
		{
			name: "tablet is nil",
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone2",
						Uid:  200,
					},
					Type:     topodatapb.TabletType_PRIMARY,
					Keyspace: "testkeyspace",
					Shard:    "-",
					PrimaryTermStartTime: &vttime.Time{
						Seconds: 1000,
					},
				},
			},
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
					Shard: &topodatapb.Shard{
						PrimaryAlias: &topodatapb.TabletAlias{
							Cell: "zone2",
							Uid:  200,
						},
						PrimaryTermStartTime: &vttime.Time{
							Seconds: 1000,
						},
						IsPrimaryServing: true,
					},
				},
			},
			req: &vtctldatapb.ReparentTabletRequest{
				Tablet: nil,
			},
			expected:  nil,
			shouldErr: true,
		},
		{
			name: "tablet not in topo",
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone2",
						Uid:  200,
					},
					Type:     topodatapb.TabletType_PRIMARY,
					Keyspace: "testkeyspace",
					Shard:    "-",
					PrimaryTermStartTime: &vttime.Time{
						Seconds: 1000,
					},
				},
			},
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
					Shard: &topodatapb.Shard{
						PrimaryAlias: &topodatapb.TabletAlias{
							Cell: "zone2",
							Uid:  200,
						},
						PrimaryTermStartTime: &vttime.Time{
							Seconds: 1000,
						},
						IsPrimaryServing: true,
					},
				},
			},
			req: &vtctldatapb.ReparentTabletRequest{
				Tablet: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			expected:  nil,
			shouldErr: true,
		},
		{
			name: "shard not in topo",
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone2",
						Uid:  200,
					},
					Type:     topodatapb.TabletType_PRIMARY,
					Keyspace: "testkeyspace",
					Shard:    "-",
					PrimaryTermStartTime: &vttime.Time{
						Seconds: 1000,
					},
				},
			},
			shards: nil,
			req: &vtctldatapb.ReparentTabletRequest{
				Tablet: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			expected:  nil,
			shouldErr: true,
		},
		{
			name: "shard has no primary",
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
			},
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
					Shard: &topodatapb.Shard{
						IsPrimaryServing: false,
					},
				},
			},
			req: &vtctldatapb.ReparentTabletRequest{
				Tablet: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			expected:  nil,
			shouldErr: true,
		},
		{
			name: "shard primary not in topo",
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone2",
						Uid:  200,
					},
					Type:     topodatapb.TabletType_PRIMARY,
					Keyspace: "testkeyspace",
					Shard:    "-",
					PrimaryTermStartTime: &vttime.Time{
						Seconds: 1000,
					},
				},
			},
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
					Shard: &topodatapb.Shard{
						PrimaryAlias: &topodatapb.TabletAlias{
							Cell: "zone3",
							Uid:  300,
						},
						PrimaryTermStartTime: &vttime.Time{
							Seconds: 1010,
						},
						IsPrimaryServing: true,
					},
				},
			},
			req: &vtctldatapb.ReparentTabletRequest{
				Tablet: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			expected:  nil,
			shouldErr: true,
		},
		{
			name: "shard primary is not type PRIMARY",
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone2",
						Uid:  200,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
			},
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
					Shard: &topodatapb.Shard{
						PrimaryAlias: &topodatapb.TabletAlias{
							Cell: "zone2",
							Uid:  200,
						},
						PrimaryTermStartTime: &vttime.Time{
							Seconds: 1010,
						},
						IsPrimaryServing: true,
					},
				},
			},
			req: &vtctldatapb.ReparentTabletRequest{
				Tablet: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			expected:  nil,
			shouldErr: true,
		},
		{
			name: "shard primary is not actually in shard",
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone2",
						Uid:  200,
					},
					Type:     topodatapb.TabletType_PRIMARY,
					Keyspace: "otherkeyspace",
					Shard:    "-",
					PrimaryTermStartTime: &vttime.Time{
						Seconds: 1000,
					},
				},
			},
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
					Shard: &topodatapb.Shard{
						PrimaryAlias: &topodatapb.TabletAlias{
							Cell: "zone2",
							Uid:  200,
						},
						PrimaryTermStartTime: &vttime.Time{
							Seconds: 1010,
						},
						IsPrimaryServing: true,
					},
				},
			},
			req: &vtctldatapb.ReparentTabletRequest{
				Tablet: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			expected:  nil,
			shouldErr: true,
		},
		{
			name: "requested tablet is shard primary",
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type:     topodatapb.TabletType_PRIMARY,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
			},
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
					Shard: &topodatapb.Shard{
						PrimaryAlias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						PrimaryTermStartTime: &vttime.Time{
							Seconds: 1010,
						},
						IsPrimaryServing: true,
					},
				},
			},
			req: &vtctldatapb.ReparentTabletRequest{
				Tablet: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			expected:  nil,
			shouldErr: true,
		},
		{
			name: "tmc.SetReplicationSource failure",
			tmc: &testutil.TabletManagerClient{
				SetReplicationSourceResults: map[string]error{
					"zone1-0000000100": assert.AnError,
				},
			},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone2",
						Uid:  200,
					},
					Type:     topodatapb.TabletType_PRIMARY,
					Keyspace: "testkeyspace",
					Shard:    "-",
					PrimaryTermStartTime: &vttime.Time{
						Seconds: 1000,
					},
				},
			},
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
					Shard: &topodatapb.Shard{
						PrimaryAlias: &topodatapb.TabletAlias{
							Cell: "zone2",
							Uid:  200,
						},
						PrimaryTermStartTime: &vttime.Time{
							Seconds: 1000,
						},
						IsPrimaryServing: true,
					},
				},
			},
			req: &vtctldatapb.ReparentTabletRequest{
				Tablet: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			expected:  nil,
			shouldErr: true,
		},
		{
			name: "topo is down",
			tmc: &testutil.TabletManagerClient{
				SetReplicationSourceResults: map[string]error{
					"zone1-0000000100": nil,
				},
			},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone2",
						Uid:  200,
					},
					Type:     topodatapb.TabletType_PRIMARY,
					Keyspace: "testkeyspace",
					Shard:    "-",
					PrimaryTermStartTime: &vttime.Time{
						Seconds: 1000,
					},
				},
			},
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "testkeyspace",
					Name:     "-",
					Shard: &topodatapb.Shard{
						PrimaryAlias: &topodatapb.TabletAlias{
							Cell: "zone2",
							Uid:  200,
						},
						PrimaryTermStartTime: &vttime.Time{
							Seconds: 1000,
						},
						IsPrimaryServing: true,
					},
				},
			},
			topoErr: assert.AnError,
			req: &vtctldatapb.ReparentTabletRequest{
				Tablet: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			expected:  nil,
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			if tt.req == nil {
				t.Skip("focused on other test cases right now")
			}

			cells := []string{"zone1", "zone2", "zone3"}

			ctx := t.Context()
			ts, topofactory := memorytopo.NewServerAndFactory(ctx, cells...)
			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, tt.tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})

			testutil.AddTablets(ctx, t, ts, &testutil.AddTabletOptions{
				SkipShardCreation: true,
			}, tt.tablets...)
			testutil.AddShards(ctx, t, ts, tt.shards...)

			if tt.topoErr != nil {
				topofactory.SetError(tt.topoErr)
			}

			resp, err := vtctld.ReparentTablet(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, tt.expected, resp)
		})
	}
}

// TestRestoreFromBackup verifies restore progress forwarding and error handling
// for tablet-manager restore streams.
func TestRestoreFromBackup(t *testing.T) {
	ctx := t.Context()

	tests := []struct {
		name      string
		ts        *topo.Server
		tmc       tmclient.TabletManagerClient
		tablets   []*topodatapb.Tablet
		req       *vtctldatapb.RestoreFromBackupRequest
		shouldErr bool
		assertion func(t *testing.T, responses []*vtctldatapb.RestoreFromBackupResponse, err error)
	}{
		{
			name: "ok",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc: &testutil.TabletManagerClient{
				RestoreFromBackupResults: map[string]struct {
					Events        []*logutilpb.Event
					EventInterval time.Duration
					EventJitter   time.Duration
					ErrorAfter    time.Duration
				}{
					"zone1-0000000100": {
						Events: []*logutilpb.Event{{}, {}, {}},
					},
				},
				SetReplicationSourceResults: map[string]error{
					"zone1-0000000100": nil,
				},
			},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "ks",
					Shard:    "-",
					Type:     topodatapb.TabletType_REPLICA,
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  200,
					},
					Keyspace: "ks",
					Shard:    "-",
					Type:     topodatapb.TabletType_PRIMARY,
				},
			},
			req: &vtctldatapb.RestoreFromBackupRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			assertion: func(t *testing.T, responses []*vtctldatapb.RestoreFromBackupResponse, err error) {
				require.ErrorIs(t, err, io.EOF, "expected Recv loop to end with io.EOF")
				assert.Len(t, responses, 3, "expected 3 messages from restorefrombackupclient stream")
			},
		},
		{
			name: "no such tablet",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc: &testutil.TabletManagerClient{
				Backups: map[string]struct {
					Events        []*logutilpb.Event
					EventInterval time.Duration
					EventJitter   time.Duration
					ErrorAfter    time.Duration
					Manifest      string
					Status        tabletmanagerdatapb.BackupResponse_Status
				}{
					"zone1-0000000100": {
						Events: []*logutilpb.Event{{}, {}, {}},
					},
				},
			},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "ks",
					Shard:    "-",
				},
			},
			req: &vtctldatapb.RestoreFromBackupRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone404",
					Uid:  404,
				},
			},
			assertion: func(t *testing.T, responses []*vtctldatapb.RestoreFromBackupResponse, err error) {
				require.NotErrorIs(t, err, io.EOF, "expected restorefrombackupclient stream to close with non-EOF")
				assert.Empty(t, responses, "expected no restorefrombackupclient messages")
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			testutil.AddTablets(ctx, t, tt.ts,
				&testutil.AddTabletOptions{
					AlsoSetShardPrimary: true,
				}, tt.tablets...,
			)
			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, tt.ts, tt.tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			client := localvtctldclient.New(vtctld)
			stream, err := client.RestoreFromBackup(ctx, tt.req)
			if tt.shouldErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			responses, err := func() (responses []*vtctldatapb.RestoreFromBackupResponse, err error) {
				for {
					resp, err := stream.Recv()
					if err != nil {
						return responses, err
					}

					responses = append(responses, resp)
				}
			}()

			if tt.assertion != nil {
				func() {
					t.Helper()
					tt.assertion(t, responses, err)
				}()
			}
		})
	}
}

func TestRetrySchemaMigration(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		tablets   []*topodatapb.Tablet
		tmc       *testutil.TabletManagerClient
		req       *vtctldatapb.RetrySchemaMigrationRequest
		expected  *vtctldatapb.RetrySchemaMigrationResponse
		shouldErr bool
	}{
		{
			tablets: []*topodatapb.Tablet{
				{
					Keyspace: "ks",
					Shard:    "-80",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type: topodatapb.TabletType_PRIMARY,
				},
				{
					Keyspace: "ks",
					Shard:    "80-",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  200,
					},
					Type: topodatapb.TabletType_PRIMARY,
				},
			},
			tmc: &testutil.TabletManagerClient{
				ExecuteQueryResults: map[string]struct {
					Response *querypb.QueryResult
					Error    error
				}{
					"zone1-0000000100": {
						Response: &querypb.QueryResult{
							RowsAffected: 1,
						},
					},
					"zone1-0000000200": {
						Response: &querypb.QueryResult{},
					},
				},
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000100": {},
					"zone1-0000000200": {},
				},
				ReloadSchemaResults: map[string]error{
					"zone1-0000000100": nil,
					"zone1-0000000200": nil,
				},
			},
			req: &vtctldatapb.RetrySchemaMigrationRequest{
				Keyspace: "ks",
				Uuid:     "abc",
			},
			expected: &vtctldatapb.RetrySchemaMigrationResponse{
				RowsAffectedByShard: map[string]uint64{
					"-80": 1,
					"80-": 0,
				},
			},
		},
		{
			name: "no shard primary",
			tablets: []*topodatapb.Tablet{
				{
					Keyspace: "ks",
					Shard:    "-80",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type: topodatapb.TabletType_PRIMARY,
				},
				{
					Keyspace: "ks",
					Shard:    "80-",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  200,
					},
					Type: topodatapb.TabletType_REPLICA,
				},
			},
			tmc: &testutil.TabletManagerClient{
				ExecuteQueryResults: map[string]struct {
					Response *querypb.QueryResult
					Error    error
				}{
					"zone1-0000000100": {
						Response: &querypb.QueryResult{},
					},
					"zone1-0000000200": {
						Response: &querypb.QueryResult{},
					},
				},
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000100": {},
					"zone1-0000000200": {},
				},
				ReloadSchemaResults: map[string]error{
					"zone1-0000000100": nil,
					"zone1-0000000200": nil,
				},
			},
			req: &vtctldatapb.RetrySchemaMigrationRequest{
				Keyspace: "ks",
				Uuid:     "abc",
			},
			shouldErr: true,
		},
		{
			name: "executeQuery failure",
			tablets: []*topodatapb.Tablet{
				{
					Keyspace: "ks",
					Shard:    "-80",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type: topodatapb.TabletType_PRIMARY,
				},
				{
					Keyspace: "ks",
					Shard:    "80-",
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  200,
					},
					Type: topodatapb.TabletType_PRIMARY,
				},
			},
			tmc: &testutil.TabletManagerClient{
				ExecuteQueryResults: map[string]struct {
					Response *querypb.QueryResult
					Error    error
				}{
					"zone1-0000000100": {
						Error: assert.AnError,
					},
					"zone1-0000000200": {
						Response: &querypb.QueryResult{},
					},
				},
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000100": {},
					"zone1-0000000200": {},
				},
				ReloadSchemaResults: map[string]error{
					"zone1-0000000100": nil,
					"zone1-0000000200": nil,
				},
			},
			req: &vtctldatapb.RetrySchemaMigrationRequest{
				Keyspace: "ks",
				Uuid:     "abc",
			},
			shouldErr: true,
		},
		// execute query failure
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := t.Context()
			ts := memorytopo.NewServer(ctx, "zone1")

			testutil.AddTablets(ctx, t, ts, &testutil.AddTabletOptions{
				AlsoSetShardPrimary: true,
			}, test.tablets...)

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, test.tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})

			resp, err := vtctld.RetrySchemaMigration(ctx, test.req)
			if test.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, test.expected, resp)
		})
	}
}

func TestRunHealthCheck(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		tablets   []*topodatapb.Tablet
		tmc       testutil.TabletManagerClient
		req       *vtctldatapb.RunHealthCheckRequest
		shouldErr bool
	}{
		{
			name: "ok",
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
				},
			},
			tmc: testutil.TabletManagerClient{
				RunHealthCheckResults: map[string]error{
					"zone1-0000000100": nil,
				},
			},
			req: &vtctldatapb.RunHealthCheckRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
		},
		{
			name: "no tablet",
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  404,
					},
				},
			},
			tmc: testutil.TabletManagerClient{
				RunHealthCheckResults: map[string]error{
					"zone1-0000000100": nil,
				},
			},
			req: &vtctldatapb.RunHealthCheckRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			shouldErr: true,
		},
		{
			name: "tmc call failed",
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
				},
			},
			tmc: testutil.TabletManagerClient{
				RunHealthCheckResults: map[string]error{
					"zone1-0000000100": assert.AnError,
				},
			},
			req: &vtctldatapb.RunHealthCheckRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()

			ts := memorytopo.NewServer(ctx, "zone1")
			testutil.AddTablets(ctx, t, ts, nil, tt.tablets...)

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, &tt.tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			_, err := vtctld.RunHealthCheck(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
		})
	}
}

func TestSetKeyspaceDurabilityPolicy(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		keyspaces   []*vtctldatapb.Keyspace
		req         *vtctldatapb.SetKeyspaceDurabilityPolicyRequest
		expected    *vtctldatapb.SetKeyspaceDurabilityPolicyResponse
		expectedErr string
	}{
		{
			name: "ok",
			keyspaces: []*vtctldatapb.Keyspace{
				{
					Name:     "ks1",
					Keyspace: &topodatapb.Keyspace{},
				},
				{
					Name:     "ks2",
					Keyspace: &topodatapb.Keyspace{},
				},
			},
			req: &vtctldatapb.SetKeyspaceDurabilityPolicyRequest{
				Keyspace:         "ks1",
				DurabilityPolicy: policy.DurabilityNone,
			},
			expected: &vtctldatapb.SetKeyspaceDurabilityPolicyResponse{
				Keyspace: &topodatapb.Keyspace{
					DurabilityPolicy: policy.DurabilityNone,
				},
			},
		},
		{
			name: "keyspace not found",
			req: &vtctldatapb.SetKeyspaceDurabilityPolicyRequest{
				Keyspace: "ks1",
			},
			expectedErr: "node doesn't exist: keyspaces/ks1",
		},
		{
			name: "fail to update durability policy",
			keyspaces: []*vtctldatapb.Keyspace{
				{
					Name:     "ks1",
					Keyspace: &topodatapb.Keyspace{},
				},
			},
			req: &vtctldatapb.SetKeyspaceDurabilityPolicyRequest{
				Keyspace:         "ks1",
				DurabilityPolicy: "non-existent",
			},
			expectedErr: "durability policy <non-existent> is not a valid policy. Please register it as a policy first",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()

			ts := memorytopo.NewServer(ctx, "zone1")
			testutil.AddKeyspaces(ctx, t, ts, tt.keyspaces...)

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			resp, err := vtctld.SetKeyspaceDurabilityPolicy(ctx, tt.req)
			if tt.expectedErr != "" {
				assert.EqualError(t, err, tt.expectedErr)
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, tt.expected, resp)
		})
	}
}

func TestSetShardIsPrimaryServing(t *testing.T) {
	t.Parallel()

	ctx := t.Context()

	type testcase struct {
		name      string
		ctx       context.Context
		ts        *topo.Server
		setup     func(*testing.T, *testcase) context.Context
		teardown  func(*testing.T, *testcase)
		req       *vtctldatapb.SetShardIsPrimaryServingRequest
		expected  *vtctldatapb.SetShardIsPrimaryServingResponse
		shouldErr bool
	}

	tests := []*testcase{
		{
			name: "ok",
			setup: func(t *testing.T, tt *testcase) context.Context {
				tt.ctx = ctx
				tt.ts = memorytopo.NewServer(ctx, "zone1")
				testutil.AddShards(tt.ctx, t, tt.ts, &vtctldatapb.Shard{
					Keyspace: "testkeyspace",
					Name:     "-",
					Shard:    &topodatapb.Shard{},
				})
				return tt.ctx
			},
			req: &vtctldatapb.SetShardIsPrimaryServingRequest{
				Keyspace:  "testkeyspace",
				Shard:     "-",
				IsServing: true,
			},
			expected: &vtctldatapb.SetShardIsPrimaryServingResponse{
				Shard: &topodatapb.Shard{
					IsPrimaryServing: true,
				},
			},
		},
		{
			name: "lock error",
			setup: func(t *testing.T, tt *testcase) context.Context {
				var cancel func()
				tt.ctx, cancel = context.WithCancel(ctx)
				tt.ts = memorytopo.NewServer(ctx, "zone1")
				testutil.AddShards(tt.ctx, t, tt.ts, &vtctldatapb.Shard{
					Keyspace: "testkeyspace",
					Name:     "-",
					Shard:    &topodatapb.Shard{},
				})

				lctx, unlock, err := tt.ts.LockKeyspace(tt.ctx, "testkeyspace", "test lock")
				require.NoError(t, err)
				tt.teardown = func(t *testing.T, tt *testcase) {
					var err error
					unlock(&err)
					require.NoError(t, err)
					cancel()
				}
				return lctx
			},
			req: &vtctldatapb.SetShardIsPrimaryServingRequest{
				Keyspace:  "testkeyspace",
				Shard:     "-",
				IsServing: true,
			},
			expected:  nil,
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.setup != nil {
				tt.ctx = tt.setup(t, tt)
			}
			if tt.teardown != nil {
				defer tt.teardown(t, tt)
			}

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, tt.ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			resp, err := vtctld.SetShardIsPrimaryServing(tt.ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, tt.expected, resp)
		})
	}
}

func TestSetShardTabletControl(t *testing.T) {
	t.Parallel()

	ctx := t.Context()

	type testcase struct {
		name       string
		ctx        context.Context
		ts         *topo.Server
		setup      func(*testing.T, *testcase)
		teardown   func(*testing.T, *testcase)
		req        *vtctldatapb.SetShardTabletControlRequest
		expected   *vtctldatapb.SetShardTabletControlResponse
		rpcTimeout time.Duration
		shouldErr  bool
	}

	tests := []*testcase{
		{
			name: "ok",
			setup: func(t *testing.T, tt *testcase) {
				tt.ctx = ctx
				tt.ts = memorytopo.NewServer(ctx, "zone1", "zone2", "zone3")

				testutil.AddShards(tt.ctx, t, tt.ts, &vtctldatapb.Shard{
					Keyspace: "testkeyspace",
					Name:     "-",
					Shard: &topodatapb.Shard{
						TabletControls: []*topodatapb.Shard_TabletControl{
							{
								TabletType:   topodatapb.TabletType_REPLICA,
								Cells:        []string{"zone1"},
								DeniedTables: []string{"t1"},
							},
							{
								TabletType:   topodatapb.TabletType_REPLICA,
								Cells:        []string{"zone2", "zone3"},
								DeniedTables: []string{"t2"},
							},
						},
					},
				})
			},
			req: &vtctldatapb.SetShardTabletControlRequest{
				Keyspace:     "testkeyspace",
				Shard:        "-",
				DeniedTables: []string{"t1"},
				Cells:        []string{"zone2", "zone3"},
				TabletType:   topodatapb.TabletType_REPLICA,
			},
			expected: &vtctldatapb.SetShardTabletControlResponse{
				Shard: &topodatapb.Shard{
					TabletControls: []*topodatapb.Shard_TabletControl{
						{
							TabletType:   topodatapb.TabletType_REPLICA,
							Cells:        []string{"zone1", "zone2", "zone3"},
							DeniedTables: []string{"t1"},
						},
						{
							TabletType:   topodatapb.TabletType_REPLICA,
							Cells:        []string{"zone2", "zone3"},
							DeniedTables: []string{"t2"},
						},
					},
				},
			},
		},
		{
			name: "remove tabletcontrols",
			setup: func(t *testing.T, tt *testcase) {
				tt.ctx = ctx
				tt.ts = memorytopo.NewServer(ctx, "zone1", "zone2", "zone3")

				testutil.AddShards(tt.ctx, t, tt.ts, &vtctldatapb.Shard{
					Keyspace: "testkeyspace",
					Name:     "-",
					Shard: &topodatapb.Shard{
						TabletControls: []*topodatapb.Shard_TabletControl{
							{
								TabletType:   topodatapb.TabletType_REPLICA,
								Cells:        []string{"zone1"},
								DeniedTables: []string{"t1"},
							},
							{
								TabletType:   topodatapb.TabletType_REPLICA,
								Cells:        []string{"zone2", "zone3"},
								DeniedTables: []string{"t2"},
							},
						},
					},
				})
			},
			req: &vtctldatapb.SetShardTabletControlRequest{
				Keyspace:   "testkeyspace",
				Shard:      "-",
				TabletType: topodatapb.TabletType_REPLICA,
				Remove:     true,
			},
			expected: &vtctldatapb.SetShardTabletControlResponse{
				Shard: &topodatapb.Shard{},
			},
		},
		{
			name: "disable queryservice",
			setup: func(t *testing.T, tt *testcase) {
				tt.ctx = ctx
				tt.ts = memorytopo.NewServer(ctx, "zone1", "zone2", "zone3")

				testutil.AddShards(tt.ctx, t, tt.ts, &vtctldatapb.Shard{
					Keyspace: "testkeyspace",
					Name:     "-",
				})

				lctx, unlock, lerr := tt.ts.LockKeyspace(tt.ctx, "testkeyspace", "locking to create partitions for test")
				require.NoError(t, lerr, "could not lock keyspace to setup test partitions")
				var err error
				defer unlock(&err)
				defer func() { require.NoError(t, err) }()

				err = tt.ts.UpdateSrvKeyspace(lctx, "zone1", "testkeyspace", &topodatapb.SrvKeyspace{
					Partitions: []*topodatapb.SrvKeyspace_KeyspacePartition{
						{
							ServedType: topodatapb.TabletType_REPLICA,
							ShardTabletControls: []*topodatapb.ShardTabletControl{
								{
									Name:                 "-",
									QueryServiceDisabled: false,
								},
							},
						},
					},
				})
				require.NoError(t, err)
				err = tt.ts.UpdateSrvKeyspace(lctx, "zone2", "testkeyspace", &topodatapb.SrvKeyspace{
					Partitions: []*topodatapb.SrvKeyspace_KeyspacePartition{
						{
							ServedType: topodatapb.TabletType_REPLICA,
							ShardTabletControls: []*topodatapb.ShardTabletControl{
								{
									Name:                 "-",
									QueryServiceDisabled: true,
								},
							},
						},
					},
				})
				require.NoError(t, err)
			},
			teardown: func(t *testing.T, tt *testcase) {
				expected := map[string][]*topodatapb.ShardTabletControl{
					"zone1": {
						{
							Name:                 "-",
							QueryServiceDisabled: true,
						},
					},
					"zone2": {
						{
							Name:                 "-",
							QueryServiceDisabled: true,
						},
					},
				}
				for cell, expectedControls := range expected {
					partitions, err := tt.ts.GetSrvKeyspace(tt.ctx, cell, "testkeyspace")
					require.NoError(t, err, "could not get srvkeyspace for testkeyspace/%s", cell)

					for _, partition := range partitions.Partitions {
						if partition.ServedType != topodatapb.TabletType_REPLICA {
							continue
						}

						utils.MustMatch(t, expectedControls, partition.ShardTabletControls)
					}
				}
			},
			req: &vtctldatapb.SetShardTabletControlRequest{
				Keyspace:            "testkeyspace",
				Shard:               "-",
				Cells:               []string{"zone1", "zone2"},
				TabletType:          topodatapb.TabletType_REPLICA,
				DisableQueryService: true,
			},
			expected: &vtctldatapb.SetShardTabletControlResponse{
				Shard: &topodatapb.Shard{
					TabletControls: []*topodatapb.Shard_TabletControl{
						{
							TabletType: topodatapb.TabletType_REPLICA,
							Cells:      []string{"zone1", "zone2"},
						},
					},
					IsPrimaryServing: true,
					KeyRange:         &topodatapb.KeyRange{},
				},
			},
		},
		{
			name: "keyspace lock error",
			setup: func(t *testing.T, tt *testcase) {
				tt.ctx = ctx
				tt.ts = memorytopo.NewServer(ctx, "zone1")
				testutil.AddShards(ctx, t, tt.ts, &vtctldatapb.Shard{
					Keyspace: "testkeyspace",
					Name:     "-",
					Shard:    &topodatapb.Shard{},
				})

				_, unlock, err := tt.ts.LockKeyspace(ctx, "testkeyspace", "test lock")
				require.NoError(t, err)

				tt.teardown = func(t *testing.T, tt *testcase) {
					var err error
					unlock(&err)
					require.NoError(t, err)
				}
			},
			req: &vtctldatapb.SetShardTabletControlRequest{
				Keyspace:     "testkeyspace",
				Shard:        "-",
				DeniedTables: []string{"t1"},
				TabletType:   topodatapb.TabletType_REPLICA,
			},
			// The RPC blocks trying to acquire the keyspace lock the setup
			// already holds, so give it a short deadline instead of waiting
			// out the default 45s topo.LockTimeout. The deadline is applied
			// immediately around the RPC call, so it cannot expire during
			// setup or server construction on a slow runner.
			rpcTimeout: time.Second,
			shouldErr:  true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.setup != nil {
				tt.setup(t, tt)
			}
			if tt.teardown != nil {
				defer tt.teardown(t, tt)
			}

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, tt.ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			rpcCtx := tt.ctx
			if tt.rpcTimeout > 0 {
				var cancel context.CancelFunc
				rpcCtx, cancel = context.WithTimeout(rpcCtx, tt.rpcTimeout)
				defer cancel()
			}
			resp, err := vtctld.SetShardTabletControl(rpcCtx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, tt.expected, resp)
		})
	}
}

func TestSetWritable(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		cells     []string
		tablets   []*topodatapb.Tablet
		tmc       testutil.TabletManagerClient
		req       *vtctldatapb.SetWritableRequest
		shouldErr bool
	}{
		{
			name:  "writable ok",
			cells: []string{"zone1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "testkeyspace",
					Shard:    "-",
					Type:     topodatapb.TabletType_REPLICA,
				},
			},
			tmc: testutil.TabletManagerClient{
				SetReadOnlyResults: map[string]error{
					"zone1-0000000100": assert.AnError,
				},
				SetReadWriteResults: map[string]error{
					"zone1-0000000100": nil,
				},
			},
			req: &vtctldatapb.SetWritableRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				Writable: true,
			},
			shouldErr: false,
		},
		{
			name:  "writable fail",
			cells: []string{"zone1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "testkeyspace",
					Shard:    "-",
					Type:     topodatapb.TabletType_RDONLY,
				},
			},
			tmc: testutil.TabletManagerClient{
				SetReadOnlyResults: map[string]error{
					"zone1-0000000100": nil,
				},
				SetReadWriteResults: map[string]error{
					"zone1-0000000100": assert.AnError,
				},
			},
			req: &vtctldatapb.SetWritableRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				Writable: true,
			},
			shouldErr: true,
		},
		{
			name:  "read only ok",
			cells: []string{"zone1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "testkeyspace",
					Shard:    "-",
					Type:     topodatapb.TabletType_REPLICA,
				},
			},
			tmc: testutil.TabletManagerClient{
				SetReadOnlyResults: map[string]error{
					"zone1-0000000100": nil,
				},
				SetReadWriteResults: map[string]error{
					"zone1-0000000100": assert.AnError,
				},
			},
			req: &vtctldatapb.SetWritableRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				Writable: false,
			},
			shouldErr: false,
		},
		{
			name:  "read only fail",
			cells: []string{"zone1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "testkeyspace",
					Shard:    "-",
					Type:     topodatapb.TabletType_PRIMARY,
				},
			},
			tmc: testutil.TabletManagerClient{
				SetReadOnlyResults: map[string]error{
					"zone1-0000000100": assert.AnError,
				},
				SetReadWriteResults: map[string]error{
					"zone1-0000000100": nil,
				},
			},
			req: &vtctldatapb.SetWritableRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				Writable: false,
			},
			shouldErr: true,
		},
		{
			name:  "no such tablet",
			cells: []string{"zone1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "testkeyspace",
					Shard:    "-",
					Type:     topodatapb.TabletType_PRIMARY,
				},
			},
			req: &vtctldatapb.SetWritableRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone2",
					Uid:  200,
				},
				Writable: false,
			},
			shouldErr: true,
		},
		{
			name:  "bad request",
			cells: []string{"zone1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "testkeyspace",
					Shard:    "-",
					Type:     topodatapb.TabletType_PRIMARY,
				},
			},
			req:       &vtctldatapb.SetWritableRequest{},
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()

			ts := memorytopo.NewServer(ctx, tt.cells...)
			defer ts.Close()

			testutil.AddTablets(ctx, t, ts, nil, tt.tablets...)
			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, &tt.tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})

			_, err := vtctld.SetWritable(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			assert.NoError(t, err)
		})
	}
}

func TestShardReplicationAdd(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	ts := memorytopo.NewServer(ctx, "zone1")
	vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
		return NewVtctldServer(vtenv.NewTestEnv(), ts)
	})

	tablets := []*topodatapb.Tablet{
		{
			Alias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  100,
			},
			Keyspace: "ks",
			Shard:    "-",
		},
		{
			Alias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  101,
			},
			Keyspace: "ks",
			Shard:    "-",
		},
	}
	testutil.AddTablets(ctx, t, ts, nil, tablets...)

	_, err := vtctld.ShardReplicationAdd(ctx, &vtctldatapb.ShardReplicationAddRequest{
		Keyspace: "ks",
		Shard:    "-",
		TabletAlias: &topodatapb.TabletAlias{
			Cell: "zone1",
			Uid:  404,
		},
	})
	require.NoError(t, err)

	resp, err := vtctld.ShardReplicationFix(ctx, &vtctldatapb.ShardReplicationFixRequest{
		Keyspace: "ks",
		Shard:    "-",
		Cell:     "zone1",
	})
	require.NoError(t, err, "ShardReplicationFix failed")
	utils.MustMatch(t, &topodatapb.ShardReplicationError{
		TabletAlias: &topodatapb.TabletAlias{
			Cell: "zone1",
			Uid:  404,
		},
		Type: topodatapb.ShardReplicationError_NOT_FOUND,
	}, resp.Error)
}

func TestShardReplicationPositions(t *testing.T) {
	t.Parallel()

	ctx := t.Context()

	tests := []struct {
		name       string
		ts         *topo.Server
		tablets    []*topodatapb.Tablet
		tmc        tmclient.TabletManagerClient
		ctxTimeout time.Duration
		req        *vtctldatapb.ShardReplicationPositionsRequest
		expected   *vtctldatapb.ShardReplicationPositionsResponse
		shouldErr  bool
	}{
		{
			name: "success",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "testkeyspace",
					Shard:    "-",
					Type:     topodatapb.TabletType_PRIMARY,
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  101,
					},
					Keyspace: "testkeyspace",
					Shard:    "-",
					Type:     topodatapb.TabletType_REPLICA,
				},
			},
			tmc: &testutil.TabletManagerClient{
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000100": {
						Position: "primary_tablet_position",
					},
				},
				ReplicationStatusResults: map[string]struct {
					Position *replicationdatapb.Status
					Error    error
				}{
					"zone1-0000000101": {
						Position: &replicationdatapb.Status{
							Position: "replica_tablet_position",
						},
					},
				},
			},
			req: &vtctldatapb.ShardReplicationPositionsRequest{
				Keyspace: "testkeyspace",
				Shard:    "-",
			},
			expected: &vtctldatapb.ShardReplicationPositionsResponse{
				ReplicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000100": {
						Position: "primary_tablet_position",
					},
					"zone1-0000000101": {
						Position: "replica_tablet_position",
					},
				},
				TabletMap: map[string]*topodatapb.Tablet{
					"zone1-0000000100": {
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Keyspace: "testkeyspace",
						Shard:    "-",
						Type:     topodatapb.TabletType_PRIMARY,
					},
					"zone1-0000000101": {
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Keyspace: "testkeyspace",
						Shard:    "-",
						Type:     topodatapb.TabletType_REPLICA,
					},
				},
			},
			shouldErr: false,
		},
		{
			name: "timeouts are nonfatal",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "testkeyspace",
					Shard:    "-",
					Type:     topodatapb.TabletType_PRIMARY,
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  101,
					},
					Keyspace: "testkeyspace",
					Shard:    "-",
					Type:     topodatapb.TabletType_REPLICA,
				},
			},
			tmc: &testutil.TabletManagerClient{
				PrimaryPositionDelays: map[string]time.Duration{
					"zone1-0000000100": time.Second * 2,
				},
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000100": {
						Position: "primary_tablet_position",
					},
				},
				ReplicationStatusDelays: map[string]time.Duration{
					"zone1-0000000101": time.Second * 2,
				},
				ReplicationStatusResults: map[string]struct {
					Position *replicationdatapb.Status
					Error    error
				}{
					"zone1-0000000101": {
						Position: &replicationdatapb.Status{
							Position: "replica_tablet_position",
						},
					},
				},
			},
			ctxTimeout: time.Second,
			req: &vtctldatapb.ShardReplicationPositionsRequest{
				Keyspace: "testkeyspace",
				Shard:    "-",
			},
			expected: &vtctldatapb.ShardReplicationPositionsResponse{
				ReplicationStatuses: map[string]*replicationdatapb.Status{
					"zone1-0000000100": nil,
					"zone1-0000000101": nil,
				},
				TabletMap: map[string]*topodatapb.Tablet{
					"zone1-0000000100": {
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Keyspace: "testkeyspace",
						Shard:    "-",
						Type:     topodatapb.TabletType_PRIMARY,
					},
					"zone1-0000000101": {
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Keyspace: "testkeyspace",
						Shard:    "-",
						Type:     topodatapb.TabletType_REPLICA,
					},
				},
			},
			shouldErr: false,
		},
		{
			name: "other rpc errors are fatal",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "testkeyspace",
					Shard:    "-",
					Type:     topodatapb.TabletType_PRIMARY,
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  101,
					},
					Keyspace: "testkeyspace",
					Shard:    "-",
					Type:     topodatapb.TabletType_REPLICA,
				},
			},
			tmc: &testutil.TabletManagerClient{
				PrimaryPositionResults: map[string]struct {
					Position string
					Error    error
				}{
					"zone1-0000000100": {
						Error: assert.AnError,
					},
				},
				ReplicationStatusResults: map[string]struct {
					Position *replicationdatapb.Status
					Error    error
				}{
					"zone1-0000000101": {
						Position: &replicationdatapb.Status{
							Position: "replica_tablet_position",
						},
					},
				},
			},
			req: &vtctldatapb.ShardReplicationPositionsRequest{
				Keyspace: "testkeyspace",
				Shard:    "-",
			},
			expected:  nil,
			shouldErr: true,
		},
		{
			name: "nonexistent shard",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			req: &vtctldatapb.ShardReplicationPositionsRequest{
				Keyspace: "testkeyspace",
				Shard:    "-",
			},
			expected:  nil,
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			testutil.AddTablets(ctx, t, tt.ts, &testutil.AddTabletOptions{
				AlsoSetShardPrimary: true,
				SkipShardCreation:   false,
			}, tt.tablets...)

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, tt.ts, tt.tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})

			requestCtx := ctx
			if tt.ctxTimeout > 0 {
				var requestCancel func()
				requestCtx, requestCancel = context.WithTimeout(ctx, tt.ctxTimeout)
				defer requestCancel()
			}

			resp, err := vtctld.ShardReplicationPositions(requestCtx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)

				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, tt.expected, resp)
		})
	}
}

func TestShardReplicationRemove(t *testing.T) {
	t.Parallel()

	ctx := t.Context()

	ts := memorytopo.NewServer(ctx, "zone1")
	vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
		return NewVtctldServer(vtenv.NewTestEnv(), ts)
	})

	tablets := []*topodatapb.Tablet{
		{
			Alias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  100,
			},
			Keyspace: "ks",
			Shard:    "-",
		},
		{
			Alias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  101,
			},
			Keyspace: "ks",
			Shard:    "-",
		},
	}
	testutil.AddTablets(ctx, t, ts, nil, tablets...)

	_, err := vtctld.ShardReplicationRemove(ctx, &vtctldatapb.ShardReplicationRemoveRequest{
		Keyspace: "ks",
		Shard:    "-",
		TabletAlias: &topodatapb.TabletAlias{
			Cell: "zone1",
			Uid:  101,
		},
	})
	require.NoError(t, err)

	sri, err := ts.GetShardReplication(ctx, "zone1", "ks", "-")
	require.NoError(t, err, "GetShardReplication failed")

	utils.MustMatch(t, sri.Nodes, []*topodatapb.ShardReplication_Node{{
		TabletAlias: &topodatapb.TabletAlias{
			Cell: "zone1",
			Uid:  100,
		},
	}})
}

func TestSourceShardAdd(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		shards       []*vtctldatapb.Shard
		topoIsLocked bool
		req          *vtctldatapb.SourceShardAddRequest
		expected     *vtctldatapb.SourceShardAddResponse
		shouldErr    bool
		assertion    func(ctx context.Context, t *testing.T, ts *topo.Server)
	}{
		{
			name: "ok",
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "ks",
					Name:     "-",
				},
			},
			req: &vtctldatapb.SourceShardAddRequest{
				Keyspace:       "ks",
				Shard:          "-",
				Uid:            1,
				SourceKeyspace: "otherks",
				SourceShard:    "-80",
			},
			expected: &vtctldatapb.SourceShardAddResponse{
				Shard: &topodatapb.Shard{
					IsPrimaryServing: true,
					KeyRange:         &topodatapb.KeyRange{},
					SourceShards: []*topodatapb.Shard_SourceShard{
						{
							Uid:      1,
							Keyspace: "otherks",
							Shard:    "-80",
						},
					},
				},
			},
		},
		{
			name: "uid already used",
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "ks",
					Name:     "-",
					Shard: &topodatapb.Shard{
						SourceShards: []*topodatapb.Shard_SourceShard{
							{
								Uid:      1,
								Keyspace: "otherks",
								Shard:    "-80",
							},
						},
					},
				},
			},
			req: &vtctldatapb.SourceShardAddRequest{
				Keyspace:       "ks",
				Shard:          "-",
				Uid:            1,
				SourceKeyspace: "otherks",
				SourceShard:    "80-",
			},
			expected: &vtctldatapb.SourceShardAddResponse{},
			assertion: func(ctx context.Context, t *testing.T, ts *topo.Server) {
				si, err := ts.GetShard(ctx, "ks", "-")
				require.NoError(t, err, "failed to get shard ks/-")
				utils.MustMatch(t, []*topodatapb.Shard_SourceShard{
					{
						Uid:      1,
						Keyspace: "otherks",
						Shard:    "-80",
					},
				}, si.SourceShards, "SourceShards should not have changed")
			},
		},
		{
			name: "cannot lock keyspace",
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "ks",
					Name:     "-",
					Shard: &topodatapb.Shard{
						SourceShards: []*topodatapb.Shard_SourceShard{
							{
								Uid:      1,
								Keyspace: "otherks",
								Shard:    "-80",
							},
						},
					},
				},
			},
			topoIsLocked: true,
			req: &vtctldatapb.SourceShardAddRequest{
				Keyspace:       "ks",
				Shard:          "-",
				Uid:            1,
				SourceKeyspace: "otherks",
				SourceShard:    "80-",
			},
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			ts := memorytopo.NewServer(ctx, "zone1")
			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})

			testutil.AddShards(ctx, t, ts, tt.shards...)
			if tt.topoIsLocked {
				lctx, unlock, lerr := ts.LockKeyspace(ctx, tt.req.Keyspace, "test lock")
				require.NoError(t, lerr, "failed to lock %s for test setup", tt.req.Keyspace)

				defer func() {
					var err error
					unlock(&err)
					assert.NoError(t, err, "failed to unlock %s after test", tt.req.Keyspace)
				}()

				ctx = lctx
			}

			resp, err := vtctld.SourceShardAdd(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, tt.expected, resp)
			if tt.assertion != nil {
				func() {
					t.Helper()
					tt.assertion(ctx, t, ts)
				}()
			}
		})
	}
}

func TestSourceShardDelete(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		shards       []*vtctldatapb.Shard
		topoIsLocked bool
		req          *vtctldatapb.SourceShardDeleteRequest
		expected     *vtctldatapb.SourceShardDeleteResponse
		shouldErr    bool
		assertion    func(ctx context.Context, t *testing.T, ts *topo.Server)
	}{
		{
			name: "ok",
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "ks",
					Name:     "-",
					Shard: &topodatapb.Shard{
						SourceShards: []*topodatapb.Shard_SourceShard{
							{
								Uid:      1,
								Keyspace: "otherks",
								Shard:    "-80",
							},
						},
					},
				},
			},
			req: &vtctldatapb.SourceShardDeleteRequest{
				Keyspace: "ks",
				Shard:    "-",
				Uid:      1,
			},
			expected: &vtctldatapb.SourceShardDeleteResponse{
				Shard: &topodatapb.Shard{},
			},
		},
		{
			name: "no SourceShard with uid",
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "ks",
					Name:     "-",
					Shard: &topodatapb.Shard{
						SourceShards: []*topodatapb.Shard_SourceShard{
							{
								Uid:      1,
								Keyspace: "otherks",
								Shard:    "-80",
							},
						},
					},
				},
			},
			req: &vtctldatapb.SourceShardDeleteRequest{
				Keyspace: "ks",
				Shard:    "-",
				Uid:      2,
			},
			expected: &vtctldatapb.SourceShardDeleteResponse{},
			assertion: func(ctx context.Context, t *testing.T, ts *topo.Server) {
				si, err := ts.GetShard(ctx, "ks", "-")
				require.NoError(t, err, "failed to get shard ks/-")
				utils.MustMatch(t, []*topodatapb.Shard_SourceShard{
					{
						Uid:      1,
						Keyspace: "otherks",
						Shard:    "-80",
					},
				}, si.SourceShards, "SourceShards should not have changed")
			},
		},
		{
			name: "cannot lock keyspace",
			shards: []*vtctldatapb.Shard{
				{
					Keyspace: "ks",
					Name:     "-",
				},
			},
			topoIsLocked: true,
			req: &vtctldatapb.SourceShardDeleteRequest{
				Keyspace: "ks",
				Shard:    "-",
				Uid:      1,
			},
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			ts := memorytopo.NewServer(ctx, "zone1")
			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})

			testutil.AddShards(ctx, t, ts, tt.shards...)
			if tt.topoIsLocked {
				lctx, unlock, lerr := ts.LockKeyspace(ctx, tt.req.Keyspace, "test lock")
				require.NoError(t, lerr, "failed to lock %s for test setup", tt.req.Keyspace)

				defer func() {
					var err error
					unlock(&err)
					assert.NoError(t, err, "failed to unlock %s after test", tt.req.Keyspace)
				}()

				ctx = lctx
			}

			resp, err := vtctld.SourceShardDelete(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, tt.expected, resp)
			if tt.assertion != nil {
				func() {
					t.Helper()
					tt.assertion(ctx, t, ts)
				}()
			}
		})
	}
}

func TestStartReplication(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		cells     []string
		tablets   []*topodatapb.Tablet
		tmc       testutil.TabletManagerClient
		req       *vtctldatapb.StartReplicationRequest
		shouldErr bool
	}{
		{
			name:  "ok",
			cells: []string{"zone1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "testkeyspace",
					Shard:    "-",
					Type:     topodatapb.TabletType_REPLICA,
				}, {
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  101,
					},
					Keyspace: "testkeyspace",
					Shard:    "-",
					Type:     topodatapb.TabletType_PRIMARY,
				},
			},
			tmc: testutil.TabletManagerClient{
				StartReplicationResults: map[string]error{
					"zone1-0000000100": nil,
				},
			},
			req: &vtctldatapb.StartReplicationRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
		},
		{
			name:  "fail",
			cells: []string{"zone1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "testkeyspace",
					Shard:    "-",
					Type:     topodatapb.TabletType_REPLICA,
				}, {
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  101,
					},
					Keyspace: "testkeyspace",
					Shard:    "-",
					Type:     topodatapb.TabletType_PRIMARY,
				},
			},
			tmc: testutil.TabletManagerClient{
				StartReplicationResults: map[string]error{
					"zone1-0000000100": assert.AnError,
				},
			},
			req: &vtctldatapb.StartReplicationRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			shouldErr: true,
		},
		{
			name:  "no such tablet",
			cells: []string{"zone1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "testkeyspace",
					Shard:    "-",
					Type:     topodatapb.TabletType_REPLICA,
				}, {
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  101,
					},
					Keyspace: "testkeyspace",
					Shard:    "-",
					Type:     topodatapb.TabletType_PRIMARY,
				},
			},
			tmc: testutil.TabletManagerClient{
				StartReplicationResults: map[string]error{
					"zone1-0000000100": nil,
				},
			},
			req: &vtctldatapb.StartReplicationRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone2",
					Uid:  200,
				},
			},
			shouldErr: true,
		},
		{
			name:  "bad request",
			cells: []string{"zone1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "testkeyspace",
					Shard:    "-",
					Type:     topodatapb.TabletType_REPLICA,
				}, {
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  101,
					},
					Keyspace: "testkeyspace",
					Shard:    "-",
					Type:     topodatapb.TabletType_PRIMARY,
				},
			},
			req:       &vtctldatapb.StartReplicationRequest{},
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()

			ts := memorytopo.NewServer(ctx, tt.cells...)
			defer ts.Close()

			testutil.AddTablets(ctx, t, ts, &testutil.AddTabletOptions{
				AlsoSetShardPrimary: true,
			}, tt.tablets...)
			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, &tt.tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})

			_, err := vtctld.StartReplication(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			assert.NoError(t, err)
		})
	}
}

func TestStopReplication(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		cells     []string
		tablets   []*topodatapb.Tablet
		tmc       testutil.TabletManagerClient
		req       *vtctldatapb.StopReplicationRequest
		shouldErr bool
	}{
		{
			name:  "ok",
			cells: []string{"zone1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "testkeyspace",
					Shard:    "-",
					Type:     topodatapb.TabletType_REPLICA,
				},
			},
			tmc: testutil.TabletManagerClient{
				StopReplicationResults: map[string]error{
					"zone1-0000000100": nil,
				},
			},
			req: &vtctldatapb.StopReplicationRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
		},
		{
			name:  "fail",
			cells: []string{"zone1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "testkeyspace",
					Shard:    "-",
					Type:     topodatapb.TabletType_REPLICA,
				},
			},
			tmc: testutil.TabletManagerClient{
				StopReplicationResults: map[string]error{
					"zone1-0000000100": assert.AnError,
				},
			},
			req: &vtctldatapb.StopReplicationRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			shouldErr: true,
		},
		{
			name:  "no such tablet",
			cells: []string{"zone1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "testkeyspace",
					Shard:    "-",
					Type:     topodatapb.TabletType_REPLICA,
				},
			},
			tmc: testutil.TabletManagerClient{
				StopReplicationResults: map[string]error{
					"zone1-0000000100": nil,
				},
			},
			req: &vtctldatapb.StopReplicationRequest{
				TabletAlias: &topodatapb.TabletAlias{
					Cell: "zone2",
					Uid:  200,
				},
			},
			shouldErr: true,
		},
		{
			name:  "bad request",
			cells: []string{"zone1"},
			tablets: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Keyspace: "testkeyspace",
					Shard:    "-",
					Type:     topodatapb.TabletType_REPLICA,
				},
			},
			req:       &vtctldatapb.StopReplicationRequest{},
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()

			ts := memorytopo.NewServer(ctx, tt.cells...)
			defer ts.Close()

			testutil.AddTablets(ctx, t, ts, nil, tt.tablets...)
			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, &tt.tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})

			_, err := vtctld.StopReplication(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			assert.NoError(t, err)
		})
	}
}

func TestTabletExternallyReparented(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		topo         []*topodatapb.Tablet
		topoErr      error
		tmcHasNoTopo bool
		req          *vtctldatapb.TabletExternallyReparentedRequest
		expected     *vtctldatapb.TabletExternallyReparentedResponse
		shouldErr    bool
		expectedTopo []*topodatapb.Tablet
	}{
		{
			name: "success",
			topo: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type:     topodatapb.TabletType_PRIMARY,
					Keyspace: "testkeyspace",
					Shard:    "-",
					PrimaryTermStartTime: &vttime.Time{
						Seconds: 1000,
					},
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone2",
						Uid:  200,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone3",
						Uid:  300,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
			},
			topoErr: nil,
			req: &vtctldatapb.TabletExternallyReparentedRequest{
				Tablet: &topodatapb.TabletAlias{
					Cell: "zone2",
					Uid:  200,
				},
			},
			expected: &vtctldatapb.TabletExternallyReparentedResponse{
				Keyspace: "testkeyspace",
				Shard:    "-",
				NewPrimary: &topodatapb.TabletAlias{
					Cell: "zone2",
					Uid:  200,
				},
				OldPrimary: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			shouldErr: false,
			// NOTE: this seems weird, right? Why is the old primary still a
			// PRIMARY, and why is the new primary's term start 0,0? Well, our
			// test client implementation is a little incomplete. See
			// ./testutil/test_tmclient.go for reference.
			expectedTopo: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type:     topodatapb.TabletType_PRIMARY,
					Keyspace: "testkeyspace",
					Shard:    "-",
					PrimaryTermStartTime: &vttime.Time{
						Seconds: 1000,
					},
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone2",
						Uid:  200,
					},
					Type:                 topodatapb.TabletType_UNKNOWN,
					Keyspace:             "testkeyspace",
					Shard:                "-",
					PrimaryTermStartTime: &vttime.Time{},
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone3",
						Uid:  300,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
			},
		},
		{
			name:    "tablet is nil",
			topo:    nil,
			topoErr: nil,
			req: &vtctldatapb.TabletExternallyReparentedRequest{
				Tablet: nil,
			},
			expected:     nil,
			shouldErr:    true,
			expectedTopo: nil,
		},
		{
			name: "topo is down",
			topo: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type:     topodatapb.TabletType_PRIMARY,
					Keyspace: "testkeyspace",
					Shard:    "-",
					PrimaryTermStartTime: &vttime.Time{
						Seconds: 1000,
					},
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone2",
						Uid:  200,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone3",
						Uid:  300,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
			},
			topoErr: assert.AnError,
			req: &vtctldatapb.TabletExternallyReparentedRequest{
				Tablet: &topodatapb.TabletAlias{
					Cell: "zone2",
					Uid:  200,
				},
			},
			expected:  nil,
			shouldErr: true,
			expectedTopo: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type:     topodatapb.TabletType_PRIMARY,
					Keyspace: "testkeyspace",
					Shard:    "-",
					PrimaryTermStartTime: &vttime.Time{
						Seconds: 1000,
					},
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone2",
						Uid:  200,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone3",
						Uid:  300,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
			},
		},
		{
			name: "tablet is already primary",
			topo: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type:     topodatapb.TabletType_PRIMARY,
					Keyspace: "testkeyspace",
					Shard:    "-",
					PrimaryTermStartTime: &vttime.Time{
						Seconds: 1000,
					},
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone2",
						Uid:  200,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone3",
						Uid:  300,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
			},
			topoErr: nil,
			req: &vtctldatapb.TabletExternallyReparentedRequest{
				Tablet: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			expected: &vtctldatapb.TabletExternallyReparentedResponse{
				Keyspace: "testkeyspace",
				Shard:    "-",
				NewPrimary: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
				OldPrimary: &topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				},
			},
			shouldErr: false,
			expectedTopo: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type:     topodatapb.TabletType_PRIMARY,
					Keyspace: "testkeyspace",
					Shard:    "-",
					PrimaryTermStartTime: &vttime.Time{
						Seconds: 1000,
					},
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone2",
						Uid:  200,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone3",
						Uid:  300,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
			},
		},
		{
			name: "cannot change tablet type",
			topo: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type:     topodatapb.TabletType_PRIMARY,
					Keyspace: "testkeyspace",
					Shard:    "-",
					PrimaryTermStartTime: &vttime.Time{
						Seconds: 1000,
					},
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone2",
						Uid:  200,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone3",
						Uid:  300,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
			},
			topoErr:      nil,
			tmcHasNoTopo: true,
			req: &vtctldatapb.TabletExternallyReparentedRequest{
				Tablet: &topodatapb.TabletAlias{
					Cell: "zone2",
					Uid:  200,
				},
			},
			expected:  nil,
			shouldErr: true,
			expectedTopo: []*topodatapb.Tablet{
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone1",
						Uid:  100,
					},
					Type:     topodatapb.TabletType_PRIMARY,
					Keyspace: "testkeyspace",
					Shard:    "-",
					PrimaryTermStartTime: &vttime.Time{
						Seconds: 1000,
					},
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone2",
						Uid:  200,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
				{
					Alias: &topodatapb.TabletAlias{
						Cell: "zone3",
						Uid:  300,
					},
					Type:     topodatapb.TabletType_REPLICA,
					Keyspace: "testkeyspace",
					Shard:    "-",
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cells := []string{"zone1", "zone2", "zone3"}

			ctx := t.Context()
			ts, topofactory := memorytopo.NewServerAndFactory(ctx, cells...)
			tmc := testutil.TabletManagerClient{
				TopoServer: ts,
			}
			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, &tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})

			if tt.tmcHasNoTopo {
				// For certain test cases, we want specifically just the
				// ChangeType call to fail, which is why we rely on a separate
				// bool rather than using tt.topoErr.
				tmc.TopoServer = nil
			}

			testutil.AddTablets(ctx, t, ts, &testutil.AddTabletOptions{
				AlsoSetShardPrimary: true,
			}, tt.topo...)

			if tt.topoErr != nil {
				topofactory.SetError(tt.topoErr)
			}

			if tt.expectedTopo != nil {
				// assert on expectedTopo state when we've fininished the rest
				// of the test.
				defer func() {
					topofactory.SetError(nil)

					ctx, cancel := context.WithTimeout(ctx, time.Second*10)
					defer cancel()

					resp, err := vtctld.GetTablets(ctx, &vtctldatapb.GetTabletsRequest{})
					require.NoError(t, err, "cannot get all tablets in the topo")
					utils.MustMatch(t, tt.expectedTopo, resp.Tablets)
				}()
			}

			resp, err := vtctld.TabletExternallyReparented(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, tt.expected, resp)
		})
	}
}

func TestUpdateCellInfo(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		cells          map[string]*topodatapb.CellInfo
		forceTopoError bool
		req            *vtctldatapb.UpdateCellInfoRequest
		expected       *vtctldatapb.UpdateCellInfoResponse
		shouldErr      bool
	}{
		{
			name: "update",
			cells: map[string]*topodatapb.CellInfo{
				"zone1": {
					ServerAddress: ":1111",
					Root:          "/zone1",
				},
			},
			req: &vtctldatapb.UpdateCellInfoRequest{
				Name: "zone1",
				CellInfo: &topodatapb.CellInfo{
					ServerAddress: ":0101",
					Root:          "/zones/zone1",
				},
			},
			expected: &vtctldatapb.UpdateCellInfoResponse{
				Name: "zone1",
				CellInfo: &topodatapb.CellInfo{
					ServerAddress: ":0101",
					Root:          "/zones/zone1",
				},
			},
		},
		{
			name: "partial update",
			cells: map[string]*topodatapb.CellInfo{
				"zone1": {
					ServerAddress: ":1111",
					Root:          "/zone1",
				},
			},
			req: &vtctldatapb.UpdateCellInfoRequest{
				Name: "zone1",
				CellInfo: &topodatapb.CellInfo{
					Root: "/zones/zone1",
				},
			},
			expected: &vtctldatapb.UpdateCellInfoResponse{
				Name: "zone1",
				CellInfo: &topodatapb.CellInfo{
					ServerAddress: ":1111",
					Root:          "/zones/zone1",
				},
			},
		},
		{
			name: "no update",
			cells: map[string]*topodatapb.CellInfo{
				"zone1": {
					ServerAddress: ":1111",
					Root:          "/zone1",
				},
			},
			req: &vtctldatapb.UpdateCellInfoRequest{
				Name: "zone1",
				CellInfo: &topodatapb.CellInfo{
					Root: "/zone1",
				},
			},
			expected: &vtctldatapb.UpdateCellInfoResponse{
				Name: "zone1",
				CellInfo: &topodatapb.CellInfo{
					ServerAddress: ":1111",
					Root:          "/zone1",
				},
			},
		},
		{
			name: "cell not found",
			cells: map[string]*topodatapb.CellInfo{
				"zone1": {
					ServerAddress: ":1111",
					Root:          "/zone1",
				},
			},
			req: &vtctldatapb.UpdateCellInfoRequest{
				Name: "zone404",
				CellInfo: &topodatapb.CellInfo{
					ServerAddress: ":4040",
					Root:          "/zone404",
				},
			},
			expected: &vtctldatapb.UpdateCellInfoResponse{
				Name: "zone404",
				CellInfo: &topodatapb.CellInfo{
					ServerAddress: ":4040",
					Root:          "/zone404",
				},
			},
		},
		{
			name: "cannot update",
			cells: map[string]*topodatapb.CellInfo{
				"zone1": {
					ServerAddress: ":1111",
					Root:          "/zone1",
				},
			},
			forceTopoError: true,
			req: &vtctldatapb.UpdateCellInfoRequest{
				Name: "zone1",
				CellInfo: &topodatapb.CellInfo{
					Root: "/zone1",
				},
			},
			expected:  nil,
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()

			ts, factory := memorytopo.NewServerAndFactory(ctx)
			for name, cell := range tt.cells {
				err := ts.CreateCellInfo(ctx, name, cell)
				require.NoError(t, err, "failed to create cell %s: %+v for test", name, cell)
			}

			if tt.forceTopoError {
				factory.SetError(fmt.Errorf("%w: topo down for testing", assert.AnError))
			}

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			resp, err := vtctld.UpdateCellInfo(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, tt.expected, resp)
		})
	}
}

func TestUpdateCellsAlias(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		cells     []string
		aliases   map[string][]string
		req       *vtctldatapb.UpdateCellsAliasRequest
		expected  *vtctldatapb.UpdateCellsAliasResponse
		shouldErr bool
	}{
		{
			name: "remove one cell",
			aliases: map[string][]string{
				"zone": {
					"zone1",
					"zone2",
					"zone3",
				},
			},
			req: &vtctldatapb.UpdateCellsAliasRequest{
				Name: "zone",
				CellsAlias: &topodatapb.CellsAlias{
					Cells: []string{"zone1", "zone2"},
				},
			},
			expected: &vtctldatapb.UpdateCellsAliasResponse{
				Name: "zone",
				CellsAlias: &topodatapb.CellsAlias{
					Cells: []string{"zone1", "zone2"},
				},
			},
		},
		{
			name:  "add one cell",
			cells: []string{"zone4"}, // all other cells get created via the aliases map
			aliases: map[string][]string{
				"zone": {
					"zone1",
					"zone2",
					"zone3",
				},
			},
			req: &vtctldatapb.UpdateCellsAliasRequest{
				Name: "zone",
				CellsAlias: &topodatapb.CellsAlias{
					Cells: []string{
						"zone1",
						"zone2",
						"zone3",
						"zone4",
					},
				},
			},
			expected: &vtctldatapb.UpdateCellsAliasResponse{
				Name: "zone",
				CellsAlias: &topodatapb.CellsAlias{
					Cells: []string{
						"zone1",
						"zone2",
						"zone3",
						"zone4",
					},
				},
			},
		},
		{
			name:  "alias does not exist",
			cells: []string{"zone1", "zone2"},
			req: &vtctldatapb.UpdateCellsAliasRequest{
				Name: "zone",
				CellsAlias: &topodatapb.CellsAlias{
					Cells: []string{"zone1", "zone2"},
				},
			},
			expected: &vtctldatapb.UpdateCellsAliasResponse{
				Name: "zone",
				CellsAlias: &topodatapb.CellsAlias{
					Cells: []string{"zone1", "zone2"},
				},
			},
		},
		{
			name: "invalid alias list",
			aliases: map[string][]string{
				"zone_a": {
					"zone1",
					"zone2",
				},
				"zone_b": {
					"zone3",
					"zone4",
				},
			},
			req: &vtctldatapb.UpdateCellsAliasRequest{
				Name: "zone_a",
				CellsAlias: &topodatapb.CellsAlias{
					Cells: []string{
						"zone1",
						"zone2",
						"zone3", // this is invalid because it belongs to alias zone_b
					},
				},
			},
			shouldErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()

			ts := memorytopo.NewServer(ctx, tt.cells...)
			for name, cells := range tt.aliases {
				for _, cell := range cells {
					// We use UpdateCellInfoFields rather than CreateCellInfo
					// for the update-or-create behavior.
					err := ts.UpdateCellInfoFields(ctx, cell, func(ci *topodatapb.CellInfo) error {
						ci.Root = "/" + cell
						ci.ServerAddress = cell + ":8080"
						return nil
					})
					require.NoError(t, err, "failed to create cell %v", cell)
				}

				err := ts.CreateCellsAlias(ctx, name, &topodatapb.CellsAlias{
					Cells: cells,
				})
				require.NoError(t, err, "failed to create cell alias %v (cells = %v)", name, cells)
			}

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			resp, err := vtctld.UpdateCellsAlias(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, tt.expected, resp)
		})
	}
}

func TestValidate(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	ts := memorytopo.NewServer(ctx, "zone1", "zone2", "zone3")
	tablets := []*topodatapb.Tablet{
		{
			Keyspace: "ks1",
			Shard:    "-",
			Type:     topodatapb.TabletType_PRIMARY,
			Alias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  100,
			},
			Hostname: "ks1-00-00-primary",
		},
		{
			Keyspace: "ks1",
			Shard:    "-",
			Type:     topodatapb.TabletType_REPLICA,
			Alias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  101,
			},
			Hostname: "ks1-00-00-replica",
		},
		{
			Keyspace: "ks2",
			Shard:    "-80",
			Type:     topodatapb.TabletType_PRIMARY,
			Alias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  102,
			},
			Hostname: "ks2-00-80-primary",
		},
		{
			Keyspace: "ks2",
			Shard:    "-80",
			Type:     topodatapb.TabletType_REPLICA,
			Alias: &topodatapb.TabletAlias{
				Cell: "zone2",
				Uid:  200,
			},
			Hostname: "ks2-00-80-replica1",
		},
		{
			Keyspace: "ks2",
			Shard:    "-80",
			Type:     topodatapb.TabletType_REPLICA,
			Alias: &topodatapb.TabletAlias{
				Cell: "zone3",
				Uid:  300,
			},
			Hostname: "ks2-00-80-replica2",
		},
		{
			Keyspace: "ks2",
			Shard:    "80-",
			Type:     topodatapb.TabletType_PRIMARY,
			Alias: &topodatapb.TabletAlias{
				Cell: "zone3",
				Uid:  301,
			},
			Hostname: "ks2-80-00-primary",
		},
		{
			Keyspace: "ks2",
			Shard:    "80-",
			Type:     topodatapb.TabletType_REPLICA,
			Alias: &topodatapb.TabletAlias{
				Cell: "zone2",
				Uid:  201,
			},
			Hostname: "ks2-80-00-replica1",
		},
		{
			Keyspace: "ks2",
			Shard:    "80-",
			Type:     topodatapb.TabletType_RDONLY,
			Alias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  103,
			},
			Hostname: "ks2-80-00-rdonly1",
		},
	}
	testutil.AddTablets(ctx, t, ts, &testutil.AddTabletOptions{
		AlsoSetShardPrimary:  true,
		ForceSetShardPrimary: true,
		SkipShardCreation:    false,
	}, tablets...)
	vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
		return NewVtctldServer(vtenv.NewTestEnv(), ts)
	})

	resp, err := vtctld.Validate(ctx, &vtctldatapb.ValidateRequest{
		PingTablets: false,
	})
	require.NoError(t, err)
	assert.Equal(t, &vtctldatapb.ValidateResponse{
		ResultsByKeyspace: map[string]*vtctldatapb.ValidateKeyspaceResponse{
			"ks1": {
				ResultsByShard: map[string]*vtctldatapb.ValidateShardResponse{
					"-": {},
				},
			},
			"ks2": {
				ResultsByShard: map[string]*vtctldatapb.ValidateShardResponse{
					"-80": {},
					"80-": {},
				},
			},
		},
	}, resp)
}

// permissionsCountingTMC counts a fake tablet manager client's GetPermissions
// calls by tablet alias.
type permissionsCountingTMC struct {
	*testutil.TabletManagerClient

	mu    sync.Mutex
	calls map[string]int
}

func (tmc *permissionsCountingTMC) GetPermissions(ctx context.Context, tablet *topodatapb.Tablet) (*tabletmanagerdatapb.Permissions, error) {
	tmc.mu.Lock()
	tmc.calls[topoproto.TabletAliasString(tablet.Alias)]++
	tmc.mu.Unlock()
	return tmc.TabletManagerClient.GetPermissions(ctx, tablet)
}

func TestValidatePermissionsKeyspace(t *testing.T) {
	ctx := t.Context()
	ts := memorytopo.NewServer(ctx, "zone1")
	tmc := &permissionsCountingTMC{
		TabletManagerClient: &testutil.TabletManagerClient{
			GetPermissionsResults: map[string]struct {
				Permissions *tabletmanagerdatapb.Permissions
				Error       error
			}{
				"zone1-0000000100": {Permissions: &tabletmanagerdatapb.Permissions{}},
				"zone1-0000000101": {Permissions: &tabletmanagerdatapb.Permissions{}},
			},
		},
		calls: map[string]int{},
	}
	testutil.AddKeyspace(ctx, t, ts, &vtctldatapb.Keyspace{
		Name: "ks1",
		Keyspace: &topodatapb.Keyspace{
			KeyspaceType: topodatapb.KeyspaceType_NORMAL,
		},
	})
	testutil.AddTablets(ctx, t, ts, &testutil.AddTabletOptions{
		AlsoSetShardPrimary:  true,
		ForceSetShardPrimary: true,
	}, &topodatapb.Tablet{
		Keyspace: "ks1",
		Shard:    "-",
		Type:     topodatapb.TabletType_PRIMARY,
		Alias: &topodatapb.TabletAlias{
			Cell: "zone1",
			Uid:  100,
		},
	}, &topodatapb.Tablet{
		Keyspace: "ks1",
		Shard:    "-",
		Type:     topodatapb.TabletType_REPLICA,
		Alias: &topodatapb.TabletAlias{
			Cell: "zone1",
			Uid:  101,
		},
	})

	vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
		return NewVtctldServer(vtenv.NewTestEnv(), ts)
	})

	// A repeated shard is validated once: each tablet's permissions are read
	// once.
	_, err := vtctld.ValidatePermissionsKeyspace(ctx, &vtctldatapb.ValidatePermissionsKeyspaceRequest{
		Keyspace: "ks1",
		Shards:   []string{"-", "-"},
	})
	require.NoError(t, err)
	assert.Equal(t, map[string]int{
		"zone1-0000000100": 1,
		"zone1-0000000101": 1,
	}, tmc.calls)
}

func TestValidateSchemaKeyspace(t *testing.T) {
	ctx := t.Context()
	ts := memorytopo.NewServer(ctx, "zone1", "zone2", "zone3")
	tmc := testutil.TabletManagerClient{
		GetSchemaResults: map[string]struct {
			Schema *tabletmanagerdatapb.SchemaDefinition
			Error  error
		}{},
	}
	testutil.AddKeyspace(ctx, t, ts, &vtctldatapb.Keyspace{
		Name: "ks1",
		Keyspace: &topodatapb.Keyspace{
			KeyspaceType: topodatapb.KeyspaceType_NORMAL,
		},
	})
	testutil.AddKeyspace(ctx, t, ts, &vtctldatapb.Keyspace{
		Name: "ks2",
		Keyspace: &topodatapb.Keyspace{
			KeyspaceType: topodatapb.KeyspaceType_NORMAL,
		},
	})
	tablets := []*topodatapb.Tablet{
		{
			Keyspace: "ks1",
			Shard:    "-",
			Type:     topodatapb.TabletType_PRIMARY,
			Alias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  100,
			},
			Hostname: "ks1-00-00-primary",
		},
		{
			Keyspace: "ks1",
			Shard:    "-",
			Type:     topodatapb.TabletType_REPLICA,
			Alias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  101,
			},
			Hostname: "ks1-00-00-replica",
		},
		// ks2 shard -80 has no Primary intentionally for testing
		{
			Keyspace: "ks2",
			Shard:    "-80",
			Type:     topodatapb.TabletType_REPLICA,
			Alias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  102,
			},
			Hostname: "ks2-00-80-replica0",
		},
		{
			Keyspace: "ks2",
			Shard:    "-80",
			Type:     topodatapb.TabletType_REPLICA,
			Alias: &topodatapb.TabletAlias{
				Cell: "zone2",
				Uid:  200,
			},
			Hostname: "ks2-00-80-replica1",
		},
		//
		{
			Keyspace: "ks2",
			Shard:    "80-",
			Type:     topodatapb.TabletType_PRIMARY,
			Alias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  103,
			},
			Hostname: "ks2-80-00-primary1",
		},
		{
			Keyspace: "ks2",
			Shard:    "80-",
			Type:     topodatapb.TabletType_REPLICA,
			Alias: &topodatapb.TabletAlias{
				Cell: "zone2",
				Uid:  201,
			},
			Hostname: "ks2-80-00-replica1",
		},
	}
	testutil.AddTablets(ctx, t, ts, &testutil.AddTabletOptions{
		AlsoSetShardPrimary:  true,
		ForceSetShardPrimary: true,
		SkipShardCreation:    false,
	}, tablets...)

	vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, &tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
		return NewVtctldServer(vtenv.NewTestEnv(), ts)
	})

	schema1 := &tabletmanagerdatapb.SchemaDefinition{
		TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{
			Name:              "not_in_vschema",
			Columns:           []string{"c1", "c2"},
			PrimaryKeyColumns: []string{"c1"},
			Fields:            sqltypes.MakeTestFields("c1|c2", "int64|int64"),
		}},
	}

	schema2 := &tabletmanagerdatapb.SchemaDefinition{
		TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
			{
				Name:    "t1",
				Columns: []string{"c1"},
			},
			{
				Name:    "t2",
				Columns: []string{"c1"},
			},
			{
				Name:    "t3",
				Columns: []string{"c1"},
			},
		},
	}

	semanticSchemaLeft := &tabletmanagerdatapb.SchemaDefinition{
		TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{
			Name: "t",
			Schema: "CREATE TABLE `t` (\n" +
				"  `id` varchar(10) COLLATE utf8mb4_general_ci NOT NULL,\n" +
				"  `note` varchar(20) COLLATE utf8mb4_general_ci DEFAULT NULL\n" +
				") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci",
			Type: tmutils.TableBaseTable,
		}},
	}

	semanticSchemaRight := &tabletmanagerdatapb.SchemaDefinition{
		TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{
			Name: "t",
			Schema: "CREATE TABLE `t` (\n" +
				"  `id` varchar(10) COLLATE utf8mb4_general_ci NOT NULL,\n" +
				"  `note` varchar(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci DEFAULT NULL\n" +
				") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci",
			Type: tmutils.TableBaseTable,
		}},
	}

	// we need to run this on each test case or they will pollute each other
	setupSchema := func(tablet *topodatapb.TabletAlias, schema *tabletmanagerdatapb.SchemaDefinition) {
		tmc.GetSchemaResults[topoproto.TabletAliasString(tablet)] = struct {
			Schema *tabletmanagerdatapb.SchemaDefinition
			Error  error
		}{
			Schema: schema,
			Error:  nil,
		}
	}

	tests := []*struct {
		name     string
		req      *vtctldatapb.ValidateSchemaKeyspaceRequest
		expected *vtctldatapb.ValidateSchemaKeyspaceResponse
		setup    func()
		err      string
	}{
		{
			name: "valid schemas",
			req: &vtctldatapb.ValidateSchemaKeyspaceRequest{
				Keyspace: "ks1",
			},
			expected: &vtctldatapb.ValidateSchemaKeyspaceResponse{
				Results: []string{},
				ResultsByShard: map[string]*vtctldatapb.ValidateShardResponse{
					"-": {Results: []string{}},
				},
			},
			setup: func() {
				setupSchema(&topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				}, schema1)
				setupSchema(&topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  101,
				}, schema1)
			},
		},
		{
			name: "semantically equivalent schemas",
			req: &vtctldatapb.ValidateSchemaKeyspaceRequest{
				Keyspace: "ks1",
			},
			expected: &vtctldatapb.ValidateSchemaKeyspaceResponse{
				Results: []string{},
				ResultsByShard: map[string]*vtctldatapb.ValidateShardResponse{
					"-": {Results: []string{}},
				},
			},
			setup: func() {
				setupSchema(&topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				}, semanticSchemaLeft)
				setupSchema(&topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  101,
				}, semanticSchemaRight)
			},
		},
		{
			name: "different schemas",
			req: &vtctldatapb.ValidateSchemaKeyspaceRequest{
				Keyspace: "ks1",
			},
			expected: &vtctldatapb.ValidateSchemaKeyspaceResponse{
				Results: []string{"zone1-0000000100 has an extra table named not_in_vschema"},
				ResultsByShard: map[string]*vtctldatapb.ValidateShardResponse{
					"-": {Results: []string{"zone1-0000000100 has an extra table named not_in_vschema"}},
				},
			},
			setup: func() {
				setupSchema(&topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				}, schema1)
				setupSchema(&topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  101,
				}, schema2)
			},
		},
		{
			name: "repeated shard",
			req: &vtctldatapb.ValidateSchemaKeyspaceRequest{
				Keyspace: "ks1",
				Shards:   []string{"-", "-"},
			},
			expected: &vtctldatapb.ValidateSchemaKeyspaceResponse{
				Results: []string{"zone1-0000000100 has an extra table named not_in_vschema"},
				ResultsByShard: map[string]*vtctldatapb.ValidateShardResponse{
					"-": {Results: []string{"zone1-0000000100 has an extra table named not_in_vschema"}},
				},
			},
			setup: func() {
				setupSchema(&topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  100,
				}, schema1)
				setupSchema(&topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  101,
				}, schema2)
			},
		},
		{
			name: "skip-no-primary: no primary",
			req: &vtctldatapb.ValidateSchemaKeyspaceRequest{
				Keyspace:      "ks2",
				SkipNoPrimary: false,
			},
			expected: &vtctldatapb.ValidateSchemaKeyspaceResponse{
				Results: []string{"no primary in shard ks2/-80"},
				ResultsByShard: map[string]*vtctldatapb.ValidateShardResponse{
					"-80": {Results: []string{"no primary in shard ks2/-80"}},
					"80-": {Results: []string{}},
				},
			},
			setup: func() {
				setupSchema(&topodatapb.TabletAlias{
					Cell: "zone1",
					Uid:  103,
				}, schema1)
				setupSchema(&topodatapb.TabletAlias{
					Cell: "zone2",
					Uid:  201,
				}, schema1)
			},
		},
	}

	// With IncludeVschema, the tables that are missing from the vschema must be
	// reported for the shard they were found on as well as for the keyspace.
	// ks3 has a primary in each of its two shards; only -80 has a table that is
	// not in the vschema, so 80- must not get that finding.
	t.Run("include vschema: table not in vschema on one of two shards", func(t *testing.T) {
		testutil.AddKeyspace(ctx, t, ts, &vtctldatapb.Keyspace{
			Name: "ks3",
			Keyspace: &topodatapb.Keyspace{
				KeyspaceType: topodatapb.KeyspaceType_NORMAL,
			},
		})
		testutil.AddTablets(ctx, t, ts, &testutil.AddTabletOptions{
			AlsoSetShardPrimary:  true,
			ForceSetShardPrimary: true,
		}, &topodatapb.Tablet{
			Keyspace: "ks3",
			Shard:    "-80",
			Type:     topodatapb.TabletType_PRIMARY,
			Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 300},
			Hostname: "ks3-00-80-primary",
		}, &topodatapb.Tablet{
			Keyspace: "ks3",
			Shard:    "80-",
			Type:     topodatapb.TabletType_PRIMARY,
			Alias:    &topodatapb.TabletAlias{Cell: "zone1", Uid: 301},
			Hostname: "ks3-80-00-primary",
		})
		require.NoError(t, ts.SaveVSchema(ctx, &topo.KeyspaceVSchemaInfo{
			Name: "ks3",
			Keyspace: &vschemapb.Keyspace{
				Tables: map[string]*vschemapb.Table{"in_vschema": {}},
			},
		}))
		setupSchema(&topodatapb.TabletAlias{Cell: "zone1", Uid: 300}, schema1)
		setupSchema(&topodatapb.TabletAlias{Cell: "zone1", Uid: 301}, &tabletmanagerdatapb.SchemaDefinition{
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{
				Name:    "in_vschema",
				Columns: []string{"c1"},
			}},
		})

		resp, err := vtctld.ValidateSchemaKeyspace(ctx, &vtctldatapb.ValidateSchemaKeyspaceRequest{
			Keyspace:       "ks3",
			IncludeVschema: true,
		})
		require.NoError(t, err)

		expected := "ks3/-80 has tables that are not in the vschema: [not_in_vschema]"
		utils.MustMatch(t, &vtctldatapb.ValidateSchemaKeyspaceResponse{
			Results: []string{expected},
			ResultsByShard: map[string]*vtctldatapb.ValidateShardResponse{
				"-80": {Results: []string{expected}},
				"80-": {},
			},
		}, resp)
	})

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.setup()
			resp, err := vtctld.ValidateSchemaKeyspace(ctx, tt.req)
			if tt.err != "" {
				assert.EqualError(t, err, tt.err)
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, tt.expected, resp)
		})
	}
}

func TestValidateVSchema(t *testing.T) {
	ctx := t.Context()
	ts := memorytopo.NewServer(ctx, "zone1")
	tmc := testutil.TabletManagerClient{
		GetSchemaResults: map[string]struct {
			Schema *tabletmanagerdatapb.SchemaDefinition
			Error  error
		}{
			"zone1-0000000100": {
				Schema: &tabletmanagerdatapb.SchemaDefinition{
					TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{
						Name:    "not_in_vschema",
						Columns: []string{"c1"},
					}},
				},
			},
		},
	}
	testutil.AddKeyspace(ctx, t, ts, &vtctldatapb.Keyspace{
		Name: "ks1",
		Keyspace: &topodatapb.Keyspace{
			KeyspaceType: topodatapb.KeyspaceType_NORMAL,
		},
	})
	testutil.AddTablets(ctx, t, ts, &testutil.AddTabletOptions{
		AlsoSetShardPrimary:  true,
		ForceSetShardPrimary: true,
	}, &topodatapb.Tablet{
		Keyspace: "ks1",
		Shard:    "-",
		Type:     topodatapb.TabletType_PRIMARY,
		Alias: &topodatapb.TabletAlias{
			Cell: "zone1",
			Uid:  100,
		},
	})
	require.NoError(t, ts.SaveVSchema(ctx, &topo.KeyspaceVSchemaInfo{
		Name:     "ks1",
		Keyspace: &vschemapb.Keyspace{},
	}))

	vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, &tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
		return NewVtctldServer(vtenv.NewTestEnv(), ts)
	})

	tests := []struct {
		name   string
		shards []string
	}{
		{
			name:   "one shard",
			shards: []string{"-"},
		},
		{
			name:   "repeated shard",
			shards: []string{"-", "-"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resp, err := vtctld.ValidateVSchema(ctx, &vtctldatapb.ValidateVSchemaRequest{
				Keyspace: "ks1",
				Shards:   tt.shards,
			})
			require.NoError(t, err)

			result := "ks1/- has tables that are not in the vschema: [not_in_vschema]"
			utils.MustMatch(t, &vtctldatapb.ValidateVSchemaResponse{
				Results: []string{result},
				ResultsByShard: map[string]*vtctldatapb.ValidateShardResponse{
					"-": {Results: []string{result}},
				},
			}, resp)
		})
	}
}

func TestValidateVersionKeyspace(t *testing.T) {
	ctx := t.Context()
	ts := memorytopo.NewServer(ctx, "zone1", "zone2")
	tmc := testutil.TabletManagerClient{
		GetSchemaResults: map[string]struct {
			Schema *tabletmanagerdatapb.SchemaDefinition
			Error  error
		}{},
	}
	testutil.AddKeyspace(ctx, t, ts, &vtctldatapb.Keyspace{
		Name: "ks1",
		Keyspace: &topodatapb.Keyspace{
			KeyspaceType: topodatapb.KeyspaceType_NORMAL,
		},
	})
	testutil.AddKeyspace(ctx, t, ts, &vtctldatapb.Keyspace{
		Name: "ks2",
		Keyspace: &topodatapb.Keyspace{
			KeyspaceType: topodatapb.KeyspaceType_NORMAL,
		},
	})
	tablets := []*topodatapb.Tablet{
		{
			Keyspace: "ks1",
			Shard:    "-",
			Type:     topodatapb.TabletType_PRIMARY,
			Alias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  100,
			},
			Hostname: "primary",
		},
		{
			Keyspace: "ks1",
			Shard:    "-",
			Type:     topodatapb.TabletType_REPLICA,
			Alias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  101,
			},
			Hostname: "replica",
		},
	}
	testutil.AddTablets(ctx, t, ts, &testutil.AddTabletOptions{
		AlsoSetShardPrimary:  true,
		ForceSetShardPrimary: true,
		SkipShardCreation:    false,
	}, tablets...)

	vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, &tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
		return NewVtctldServer(vtenv.NewTestEnv(), ts)
	})

	tests := []*struct {
		name      string
		req       *vtctldatapb.ValidateVersionKeyspaceRequest
		expected  *vtctldatapb.ValidateVersionKeyspaceResponse
		setup     func()
		shouldErr bool
	}{
		{
			name: "valid versions",
			req: &vtctldatapb.ValidateVersionKeyspaceRequest{
				Keyspace: "ks1",
			},
			expected: &vtctldatapb.ValidateVersionKeyspaceResponse{
				Results: []string{},
				ResultsByShard: map[string]*vtctldatapb.ValidateShardResponse{
					"-": {Results: []string{}},
				},
			},
			setup: func() {
				addrVersionMap := map[string]string{
					"primary:0": "version1",
					"replica:0": "version1",
				}
				SetVersionFunc(testutil.MockGetVersionFromTablet(addrVersionMap))
			},
			shouldErr: false,
		},
		{
			name: "different versions",
			req: &vtctldatapb.ValidateVersionKeyspaceRequest{
				Keyspace: "ks1",
			},
			expected: &vtctldatapb.ValidateVersionKeyspaceResponse{
				Results: []string{"primary zone1-0000000100 version version:\"version1\" is different than replica zone1-0000000101 version version:\"version2\""},
				ResultsByShard: map[string]*vtctldatapb.ValidateShardResponse{
					"-": {Results: []string{"primary zone1-0000000100 version version:\"version1\" is different than replica zone1-0000000101 version version:\"version2\""}},
				},
			},
			setup: func() {
				addrVersionMap := map[string]string{
					"primary:0": "version1",
					"replica:0": "version2",
				}
				SetVersionFunc(testutil.MockGetVersionFromTablet(addrVersionMap))
			},
			shouldErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.setup()
			resp, err := vtctld.ValidateVersionKeyspace(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, tt.expected, resp)
		})
	}
}

func TestValidateVersionShard(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	ts := memorytopo.NewServer(ctx, "zone1", "zone2")
	tmc := testutil.TabletManagerClient{
		GetSchemaResults: map[string]struct {
			Schema *tabletmanagerdatapb.SchemaDefinition
			Error  error
		}{},
	}
	testutil.AddKeyspace(ctx, t, ts, &vtctldatapb.Keyspace{
		Name: "ks",
		Keyspace: &topodatapb.Keyspace{
			KeyspaceType: topodatapb.KeyspaceType_NORMAL,
		},
	})

	tablets := []*topodatapb.Tablet{
		{
			Keyspace: "ks",
			Shard:    "-",
			Type:     topodatapb.TabletType_PRIMARY,
			Alias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  100,
			},
			Hostname: "primary",
		},
		{
			Keyspace: "ks",
			Shard:    "-",
			Type:     topodatapb.TabletType_REPLICA,
			Alias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  101,
			},
			Hostname: "replica",
		},
	}
	testutil.AddTablets(ctx, t, ts, &testutil.AddTabletOptions{
		AlsoSetShardPrimary:  true,
		ForceSetShardPrimary: true,
		SkipShardCreation:    false,
	}, tablets...)

	vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, &tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
		return NewVtctldServer(vtenv.NewTestEnv(), ts)
	})

	tests := []*struct {
		name      string
		req       *vtctldatapb.ValidateVersionShardRequest
		expected  *vtctldatapb.ValidateVersionShardResponse
		setup     func()
		shouldErr bool
	}{
		{
			name: "valid versions",
			req: &vtctldatapb.ValidateVersionShardRequest{
				Keyspace: "ks",
				Shard:    "-",
			},
			expected: &vtctldatapb.ValidateVersionShardResponse{
				Results: []string{},
			},
			setup: func() {
				addrVersionMap := map[string]string{
					"primary:0": "version1",
					"replica:0": "version1",
				}
				SetVersionFunc(testutil.MockGetVersionFromTablet(addrVersionMap))
			},
			shouldErr: false,
		},
		{
			name: "different versions",
			req: &vtctldatapb.ValidateVersionShardRequest{
				Keyspace: "ks",
				Shard:    "-",
			},
			expected: &vtctldatapb.ValidateVersionShardResponse{
				Results: []string{"primary zone1-0000000100 version version1 is different than replica zone1-0000000101 version version:\"version2\""},
			},
			setup: func() {
				addrVersionMap := map[string]string{
					"primary:0": "version1",
					"replica:0": "version2",
				}
				SetVersionFunc(testutil.MockGetVersionFromTablet(addrVersionMap))
			},
			shouldErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.setup()
			resp, err := vtctld.ValidateVersionShard(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, tt.expected, resp)
		})
	}
}

func TestValidateKeyspace(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	tmc := &testutil.TabletManagerClient{
		GetReplicasResults: map[string]struct {
			Replicas []string
			Error    error
		}{
			"zone1-0000000100": {
				Replicas: []string{"11.21.31.41", "12.22.32.42"},
			},
		},
		PingResults: map[string]error{
			"zone1-0000000100": nil,
			"zone1-0000000101": nil,
			"zone1-0000000102": nil,
		},
	}

	type testcase struct {
		keyspaceName string
		wantErr      string
		noKeyspace   bool
		noShard      bool
		noPrimary    bool
	}
	tests := []testcase{
		{
			keyspaceName: "consistent",
			wantErr:      "",
		},
		{
			keyspaceName: "no_keyspace",
			wantErr:      "TopologyServer.GetShardNames(no_keyspace) failed: node doesn't exist: keyspaces",
			noKeyspace:   true,
		},
		{
			keyspaceName: "no_shard",
			wantErr:      "no shards found in keyspace no_shard",
			noShard:      true,
		},
		{
			keyspaceName: "no_primary",
			wantErr:      "no primary for shard no_primary/0",
			noPrimary:    true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.keyspaceName, func(t *testing.T) {
			ts := memorytopo.NewServer(ctx, "zone1")
			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			if !tt.noKeyspace {
				_, err := vtctld.CreateKeyspace(ctx, &vtctldatapb.CreateKeyspaceRequest{
					Name:              tt.keyspaceName,
					AllowEmptyVSchema: true,
				})
				require.NoError(t, err)
				if !tt.noShard {
					err = ts.CreateShard(ctx, tt.keyspaceName, "0")
					require.NoError(t, err)
					if !tt.noPrimary {
						alias := &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						}
						err = ts.CreateTablet(ctx, &topodatapb.Tablet{
							Alias:    alias,
							Keyspace: tt.keyspaceName,
							Shard:    "0",
							Type:     topodatapb.TabletType_PRIMARY,
						})
						require.NoError(t, err)
						_, err = ts.UpdateShardFields(ctx, tt.keyspaceName, "0", func(si *topo.ShardInfo) error {
							si.PrimaryAlias = alias
							si.PrimaryTermStartTime = &vttime.Time{
								Seconds: 100,
							}
							return nil
						})
						require.NoError(t, err)
					}
				}
			}

			req := &vtctldatapb.ValidateKeyspaceRequest{
				Keyspace: tt.keyspaceName,
			}
			resp, err := vtctld.ValidateKeyspace(ctx, req)
			require.NoError(t, err)
			var gotErrors []string
			gotErrors = append(gotErrors, resp.Results...)
			for _, result := range resp.ResultsByShard {
				gotErrors = append(gotErrors, result.Results...)
			}
			if tt.wantErr != "" {
				assert.Contains(t, strings.Join(gotErrors, ", "), tt.wantErr)
			} else {
				require.Empty(t, gotErrors)
			}
		})
	}
}

// This test validates the bug described in https://github.com/vitessio/vitess/issues/18113.
func TestValidateKeyspaceErrors(t *testing.T) {
	ctx := t.Context()
	cell := "zone-1"
	ks := "ks"
	shard := "-"
	// Setup the topo server and the vtctld server.
	ts := memorytopo.NewServer(ctx, cell)
	tmc := &testutil.TabletManagerClient{}
	vtctldServer := NewTestVtctldServer(ts, tmc)
	conn, err := ts.ConnForCell(ctx, cell)
	require.NoError(t, err)

	// Create the keyspace and shard record
	_, err = ts.GetOrCreateShard(ctx, ks, shard)
	require.NoError(t, err)

	// verify ValidateKeyspace finds all the issues without hanging
	resp := validateKeyspace(t, vtctldServer, ctx, ks)
	// We expect two results -
	// 1. no primary for shard ks/-
	// 2. no primary in shard record ks/-
	require.Len(t, resp.GetResultsByShard()[shard].Results, 2)

	// Next we test the worst case for ValidateKeyspace wherein everything creates
	// issues to ensure we never block on writing to the results field.

	// We first create all tablets. We intentionally create a mismatch in the tablet alias
	// file name and the tablet alias actually stored so that we see the error in Validate.
	numTablets := 10
	tablets := make([]*topodatapb.Tablet, numTablets)
	for i := range numTablets {
		typ := topodatapb.TabletType_REPLICA
		if i == 0 {
			typ = topodatapb.TabletType_PRIMARY
		}
		tablets[i] = &topodatapb.Tablet{
			Keyspace: ks,
			Shard:    shard,
			Type:     typ,
			Alias: &topodatapb.TabletAlias{
				Cell: cell,
				Uid:  uint32(100 + i),
			},
		}
		err = ts.CreateTablet(ctx, tablets[i])
		require.NoError(t, err)

		// We're explicitly messing up the record, so we can't use
		// the UpdateTablet function as it doesn't not allow this.
		tabletPath := path.Join(topo.TabletsPath, topoproto.TabletAliasString(tablets[i].Alias), topo.TabletFile)
		tablets[i].Alias.Uid += 100
		data, err := tablets[i].MarshalVT()
		require.NoError(t, err)
		_, err = conn.Update(ctx, tabletPath, data, nil)
		require.NoError(t, err)
		// Reset the values for later use.
		tablets[i].Alias.Uid -= 100
	}

	// verify ValidateKeyspace finds all the issues without hanging
	resp = validateKeyspace(t, vtctldServer, ctx, ks)
	// This time we expect the following results -
	// 1. primary mismatch for shard ks/-: found zone-1-0000000100, expected <nil>
	// 2. no primary in shard record ks/-
	// 3. topo.Validate for all numTablets tablets.
	// 4. tabletmanager ping for all numTablets tablets with a general error.
	require.Len(t, resp.GetResultsByShard()[shard].Results, 2*numTablets+2, strings.Join(resp.GetResultsByShard()[shard].Results, ","))

	// We now fix the shard record so that we can get even more errors.
	_, err = ts.UpdateShardFields(ctx, ks, shard, func(info *topo.ShardInfo) error {
		info.PrimaryAlias = tablets[0].Alias
		return nil
	})
	require.NoError(t, err)

	tmc.GetReplicasResults = map[string]struct {
		Replicas []string
		Error    error
	}{
		"zone-1-0000000200": {
			// We return numTablets-1 values for the replica tablets.
			Replicas: make([]string, numTablets-1),
		},
	}

	// verify ValidateKeyspace finds all the issues without hanging
	resp = validateKeyspace(t, vtctldServer, ctx, ks)
	// This time we expect the following results results -
	// 1. topo.Validate for all numTablets tablets.
	// 2. Failure in resolving the hostname for all numTablets tablets.
	// 3. Replicas not being in the replication graph (since we couldn't get their hostnames). This is for all the replicas -> numTablets - 1
	// 4. Resolving hostname again for all the replicas -> numTablets - 1
	// 5. tabletmanager ping for all numTablets tablets with a general error.
	require.Len(t, resp.GetResultsByShard()[shard].Results, 5*numTablets-2, strings.Join(resp.GetResultsByShard()[shard].Results, ","))
}

// validateKeyspace is a helper function for testing.
func validateKeyspace(t *testing.T, vtctldServer *VtctldServer, ctx context.Context, ks string) *vtctldatapb.ValidateKeyspaceResponse {
	t.Helper()
	resp, err := vtctldServer.ValidateKeyspace(ctx, &vtctldatapb.ValidateKeyspaceRequest{
		Keyspace:    ks,
		PingTablets: true,
	})
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.NotNil(t, resp.GetResultsByShard())
	return resp
}

func TestValidateShard(t *testing.T) {
	t.Parallel()

	type testcase struct {
		name      string
		ts        *topo.Server
		tmc       *testutil.TabletManagerClient
		setup     func(t *testing.T, tt *testcase)
		req       *vtctldatapb.ValidateShardRequest
		expected  *vtctldatapb.ValidateShardResponse
		shouldErr bool
	}

	ctx := t.Context()
	tests := []*testcase{
		{
			name: "ok",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc:  nil,
			setup: func(t *testing.T, tt *testcase) {
				tablets := []*topodatapb.Tablet{
					{
						Keyspace: "ks1",
						Shard:    "-",
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type:     topodatapb.TabletType_PRIMARY,
						Hostname: "ks1-primary",
					},
					{
						Keyspace: "ks1",
						Shard:    "-",
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type:     topodatapb.TabletType_REPLICA,
						Hostname: "ks1-replica",
					},
				}
				testutil.AddTablets(ctx, t, tt.ts, &testutil.AddTabletOptions{
					AlsoSetShardPrimary: true,
				}, tablets...)
			},
			req: &vtctldatapb.ValidateShardRequest{
				Keyspace: "ks1",
				Shard:    "-",
			},
			expected: &vtctldatapb.ValidateShardResponse{},
		},
		{
			name: "no shard",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc:  nil,
			setup: func(t *testing.T, tt *testcase) {
				tablets := []*topodatapb.Tablet{
					{
						Keyspace: "ks1",
						Shard:    "-",
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type:     topodatapb.TabletType_PRIMARY,
						Hostname: "ks1-primary",
					},
					{
						Keyspace: "ks1",
						Shard:    "-",
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type:     topodatapb.TabletType_REPLICA,
						Hostname: "ks1-replica",
					},
				}
				testutil.AddTablets(ctx, t, tt.ts, &testutil.AddTabletOptions{
					SkipShardCreation: true,
				}, tablets...)
			},
			req: &vtctldatapb.ValidateShardRequest{
				Keyspace: "ks1",
				Shard:    "-",
			},
			expected: &vtctldatapb.ValidateShardResponse{
				Results: []string{
					"TopologyServer.GetShard(ks1, -) failed: node doesn't exist: keyspaces/ks1/shards/-/Shard",
				},
			},
		},
		{
			name: "no primary in shard",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc:  nil,
			setup: func(t *testing.T, tt *testcase) {
				tablets := []*topodatapb.Tablet{
					{
						Keyspace: "ks1",
						Shard:    "-",
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type:     topodatapb.TabletType_REPLICA,
						Hostname: "ks1-replica",
					},
				}
				testutil.AddTablets(ctx, t, tt.ts, nil, tablets...)
			},
			req: &vtctldatapb.ValidateShardRequest{
				Keyspace: "ks1",
				Shard:    "-",
			},
			expected: &vtctldatapb.ValidateShardResponse{
				Results: []string{"no primary for shard ks1/-"},
			},
		},
		{
			name: "two primaries in shard",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc:  nil,
			setup: func(t *testing.T, tt *testcase) {
				tablets := []*topodatapb.Tablet{
					{
						Keyspace: "ks1",
						Shard:    "-",
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type:     topodatapb.TabletType_PRIMARY,
						Hostname: "ks1-primary",
					},
					{
						Keyspace: "ks1",
						Shard:    "-",
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type:     topodatapb.TabletType_PRIMARY,
						Hostname: "ks1-primary2",
					},
				}
				testutil.AddTablets(ctx, t, tt.ts, &testutil.AddTabletOptions{
					AlsoSetShardPrimary:  true,
					ForceSetShardPrimary: true,
				}, tablets...)
			},
			req: &vtctldatapb.ValidateShardRequest{
				Keyspace: "ks1",
				Shard:    "-",
			},
			expected: &vtctldatapb.ValidateShardResponse{
				Results: []string{
					"shard ks1/- already has primary zone1-0000000100 but found other primary zone1-0000000101",
					"primary mismatch for shard ks1/-: found zone1-0000000100, expected zone1-0000000101",
				},
			},
		},
		{
			name: "ping_tablets/ok",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc: &testutil.TabletManagerClient{
				GetReplicasResults: map[string]struct {
					Replicas []string
					Error    error
				}{
					"zone1-0000000100": {
						Replicas: []string{"11.21.31.41", "12.22.32.42"},
					},
				},
				PingResults: map[string]error{
					"zone1-0000000100": nil,
					"zone1-0000000101": nil,
					"zone1-0000000102": nil,
				},
			},
			setup: func(t *testing.T, tt *testcase) {
				tablets := []*topodatapb.Tablet{
					{
						Keyspace: "ks1",
						Shard:    "-",
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type:     topodatapb.TabletType_PRIMARY,
						Hostname: "ks1-primary",
						// note: we don't actually use this IP, we just need to
						// resolve _something_ for the testcase. The IPs are
						// used by the validateReplication function to
						// disambiguate/deduplicate tablets.
						MysqlHostname: "10.20.30.40",
					},
					{
						Keyspace: "ks1",
						Shard:    "-",
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type:          topodatapb.TabletType_REPLICA,
						Hostname:      "ks1-replica",
						MysqlHostname: "11.21.31.41",
					},
					{
						Keyspace: "ks1",
						Shard:    "-",
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  102,
						},
						Type:          topodatapb.TabletType_RDONLY,
						Hostname:      "ks1-rdonly",
						MysqlHostname: "12.22.32.42",
					},
				}
				testutil.AddTablets(ctx, t, tt.ts, &testutil.AddTabletOptions{
					AlsoSetShardPrimary: true,
				}, tablets...)
			},
			req: &vtctldatapb.ValidateShardRequest{
				Keyspace:    "ks1",
				Shard:       "-",
				PingTablets: true,
			},
			expected: &vtctldatapb.ValidateShardResponse{},
		},
		{
			name: "ping_tablets/GetReplicas failed",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc: &testutil.TabletManagerClient{
				GetReplicasResults: map[string]struct {
					Replicas []string
					Error    error
				}{
					"zone1-0000000100": {
						Error: assert.AnError,
					},
				},
				PingResults: map[string]error{
					"zone1-0000000100": nil,
					"zone1-0000000101": nil,
					"zone1-0000000102": nil,
				},
			},
			setup: func(t *testing.T, tt *testcase) {
				tablets := []*topodatapb.Tablet{
					{
						Keyspace: "ks1",
						Shard:    "-",
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type:     topodatapb.TabletType_PRIMARY,
						Hostname: "ks1-primary",
						// note: we don't actually use this IP, we just need to
						// resolve _something_ for the testcase. The IPs are
						// used by the validateReplication function to
						// disambiguate/deduplicate tablets.
						MysqlHostname: "10.20.30.40",
					},
					{
						Keyspace: "ks1",
						Shard:    "-",
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type:          topodatapb.TabletType_REPLICA,
						Hostname:      "ks1-replica",
						MysqlHostname: "11.21.31.41",
					},
					{
						Keyspace: "ks1",
						Shard:    "-",
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  102,
						},
						Type:          topodatapb.TabletType_RDONLY,
						Hostname:      "ks1-rdonly",
						MysqlHostname: "12.22.32.42",
					},
				}
				testutil.AddTablets(ctx, t, tt.ts, &testutil.AddTabletOptions{
					AlsoSetShardPrimary: true,
				}, tablets...)
			},
			req: &vtctldatapb.ValidateShardRequest{
				Keyspace:    "ks1",
				Shard:       "-",
				PingTablets: true,
			},
			expected: &vtctldatapb.ValidateShardResponse{
				Results: []string{"GetReplicas(Tablet{zone1-0000000100}) failed: assert.AnError general error for testing"},
			},
		},
		{
			name: "ping_tablets/no replicas",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc: &testutil.TabletManagerClient{
				GetReplicasResults: map[string]struct {
					Replicas []string
					Error    error
				}{
					"zone1-0000000100": {
						Replicas: []string{},
					},
				},
				PingResults: map[string]error{
					"zone1-0000000100": nil,
					"zone1-0000000101": nil,
					"zone1-0000000102": nil,
				},
			},
			setup: func(t *testing.T, tt *testcase) {
				tablets := []*topodatapb.Tablet{
					{
						Keyspace: "ks1",
						Shard:    "-",
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type:     topodatapb.TabletType_PRIMARY,
						Hostname: "ks1-primary",
						// note: we don't actually use this IP, we just need to
						// resolve _something_ for the testcase. The IPs are
						// used by the validateReplication function to
						// disambiguate/deduplicate tablets.
						MysqlHostname: "10.20.30.40",
					},
					{
						Keyspace: "ks1",
						Shard:    "-",
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type:          topodatapb.TabletType_REPLICA,
						Hostname:      "ks1-replica",
						MysqlHostname: "11.21.31.41",
					},
					{
						Keyspace: "ks1",
						Shard:    "-",
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  102,
						},
						Type:          topodatapb.TabletType_RDONLY,
						Hostname:      "ks1-rdonly",
						MysqlHostname: "12.22.32.42",
					},
				}
				testutil.AddTablets(ctx, t, tt.ts, &testutil.AddTabletOptions{
					AlsoSetShardPrimary: true,
				}, tablets...)
			},
			req: &vtctldatapb.ValidateShardRequest{
				Keyspace:    "ks1",
				Shard:       "-",
				PingTablets: true,
			},
			expected: &vtctldatapb.ValidateShardResponse{
				Results: []string{"no replicas of tablet zone1-0000000100 found"},
			},
		},
		{
			name: "ping_tablets/orphaned replica",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc: &testutil.TabletManagerClient{
				GetReplicasResults: map[string]struct {
					Replicas []string
					Error    error
				}{
					"zone1-0000000100": {
						Replicas: []string{"11.21.31.41", "100.200.200.100" /* not in set of tablet addrs below */},
					},
				},
				PingResults: map[string]error{
					"zone1-0000000100": nil,
					"zone1-0000000101": nil,
					"zone1-0000000102": nil,
				},
			},
			setup: func(t *testing.T, tt *testcase) {
				tablets := []*topodatapb.Tablet{
					{
						Keyspace: "ks1",
						Shard:    "-",
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type:     topodatapb.TabletType_PRIMARY,
						Hostname: "ks1-primary",
						// note: we don't actually use this IP, we just need to
						// resolve _something_ for the testcase. The IPs are
						// used by the validateReplication function to
						// disambiguate/deduplicate tablets.
						MysqlHostname: "10.20.30.40",
					},
					{
						Keyspace: "ks1",
						Shard:    "-",
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type:          topodatapb.TabletType_REPLICA,
						Hostname:      "ks1-replica",
						MysqlHostname: "11.21.31.41",
					},
					{
						Keyspace: "ks1",
						Shard:    "-",
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  102,
						},
						Type:          topodatapb.TabletType_RDONLY,
						Hostname:      "ks1-rdonly",
						MysqlHostname: "12.22.32.42",
					},
				}
				testutil.AddTablets(ctx, t, tt.ts, &testutil.AddTabletOptions{
					AlsoSetShardPrimary: true,
				}, tablets...)
			},
			req: &vtctldatapb.ValidateShardRequest{
				Keyspace:    "ks1",
				Shard:       "-",
				PingTablets: true,
			},
			expected: &vtctldatapb.ValidateShardResponse{
				Results: []string{
					"replica 100.200.200.100 not in replication graph for shard ks1/- (mysql instance without vttablet?)",
					"replica zone1-0000000102 not replicating: 12.22.32.42 replica list: [\"11.21.31.41\" \"100.200.200.100\"]",
				},
			},
		},
		{
			name: "ping_tablets/Ping failed",
			ts:   memorytopo.NewServer(ctx, "zone1"),
			tmc: &testutil.TabletManagerClient{
				GetReplicasResults: map[string]struct {
					Replicas []string
					Error    error
				}{
					"zone1-0000000100": {
						Replicas: []string{"11.21.31.41", "12.22.32.42"},
					},
				},
				PingResults: map[string]error{
					"zone1-0000000100": nil,
					"zone1-0000000101": assert.AnError,
					"zone1-0000000102": nil,
				},
			},
			setup: func(t *testing.T, tt *testcase) {
				tablets := []*topodatapb.Tablet{
					{
						Keyspace: "ks1",
						Shard:    "-",
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  100,
						},
						Type:     topodatapb.TabletType_PRIMARY,
						Hostname: "ks1-primary",
						// note: we don't actually use this IP, we just need to
						// resolve _something_ for the testcase. The IPs are
						// used by the validateReplication function to
						// disambiguate/deduplicate tablets.
						MysqlHostname: "10.20.30.40",
					},
					{
						Keyspace: "ks1",
						Shard:    "-",
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  101,
						},
						Type:          topodatapb.TabletType_REPLICA,
						Hostname:      "ks1-replica",
						MysqlHostname: "11.21.31.41",
					},
					{
						Keyspace: "ks1",
						Shard:    "-",
						Alias: &topodatapb.TabletAlias{
							Cell: "zone1",
							Uid:  102,
						},
						Type:          topodatapb.TabletType_RDONLY,
						Hostname:      "ks1-rdonly",
						MysqlHostname: "12.22.32.42",
					},
				}
				testutil.AddTablets(ctx, t, tt.ts, &testutil.AddTabletOptions{
					AlsoSetShardPrimary: true,
				}, tablets...)
			},
			req: &vtctldatapb.ValidateShardRequest{
				Keyspace:    "ks1",
				Shard:       "-",
				PingTablets: true,
			},
			expected: &vtctldatapb.ValidateShardResponse{
				Results: []string{"Ping(zone1-0000000101) failed: assert.AnError general error for testing tablet hostname: ks1-replica"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.setup != nil {
				tt.setup(t, tt)
			}

			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, tt.ts, tt.tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})
			resp, err := vtctld.ValidateShard(ctx, tt.req)
			if tt.shouldErr {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.expected, resp)
		})
	}
}

func TestUpdateQueryThrottlerConfig(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		cells    []string
		keyspace *vtctldatapb.Keyspace
		req      *vtctldatapb.UpdateQueryThrottlerConfigRequest
		expected *vtctldatapb.UpdateQueryThrottlerConfigResponse
		// wantConfig is the config that the Keyspace and every SrvKeyspace must store, when it differs from
		// the request's. The server normalizes the request in place, so comparing with tt.req can't show
		// that it normalized anything.
		wantConfig *querythrottler.Config
		// failSrvKeyspaceUpdate makes every SrvKeyspace write fail after the Keyspace write.
		failSrvKeyspaceUpdate bool
		// failCellListRead makes reading the list of cells time out after the Keyspace write.
		failCellListRead bool
		wantCode         vtrpc.Code
		wantErrContains  string
	}{
		{
			name:  "successfully update query throttler config",
			cells: []string{"zone1"},
			keyspace: &vtctldatapb.Keyspace{
				Name:     "testkeyspace",
				Keyspace: &topodatapb.Keyspace{},
			},
			req: &vtctldatapb.UpdateQueryThrottlerConfigRequest{
				Keyspace: "testkeyspace",
				QueryThrottlerConfig: &querythrottler.Config{
					Enabled:  true,
					Strategy: querythrottler.ThrottlingStrategy_TABLET_THROTTLER,
					DryRun:   false,
					TabletStrategyConfig: &querythrottler.TabletStrategyConfig{
						TabletRules: map[string]*querythrottler.StatementRuleSet{
							"PRIMARY": {
								StatementRules: map[string]*querythrottler.MetricRuleSet{
									"SELECT": {
										MetricRules: map[string]*querythrottler.MetricRule{
											"lag": {
												Thresholds: []*querythrottler.ThrottleThreshold{
													{Above: 5.0, Throttle: 100},
												},
											},
										},
									},
								},
							},
						},
					},
				},
			},
			expected: &vtctldatapb.UpdateQueryThrottlerConfigResponse{},
		},
		{
			name:  "update with dry run enabled",
			cells: []string{"zone1"},
			keyspace: &vtctldatapb.Keyspace{
				Name:     "testkeyspace",
				Keyspace: &topodatapb.Keyspace{},
			},
			req: &vtctldatapb.UpdateQueryThrottlerConfigRequest{
				Keyspace: "testkeyspace",
				QueryThrottlerConfig: &querythrottler.Config{
					Enabled:  true,
					Strategy: querythrottler.ThrottlingStrategy_TABLET_THROTTLER,
					DryRun:   true,
					TabletStrategyConfig: &querythrottler.TabletStrategyConfig{
						TabletRules: map[string]*querythrottler.StatementRuleSet{
							"PRIMARY": {
								StatementRules: map[string]*querythrottler.MetricRuleSet{
									"SELECT": {
										MetricRules: map[string]*querythrottler.MetricRule{
											"lag": {
												Thresholds: []*querythrottler.ThrottleThreshold{
													{Above: 5.0, Throttle: 100},
												},
											},
										},
									},
								},
							},
						},
					},
				},
			},
			expected: &vtctldatapb.UpdateQueryThrottlerConfigResponse{},
		},
		{
			name:  "thresholds are stored sorted by above",
			cells: []string{"zone1", "zone2"},
			keyspace: &vtctldatapb.Keyspace{
				Name:     "testkeyspace",
				Keyspace: &topodatapb.Keyspace{},
			},
			req: &vtctldatapb.UpdateQueryThrottlerConfigRequest{
				Keyspace: "testkeyspace",
				QueryThrottlerConfig: &querythrottler.Config{
					Enabled:  true,
					Strategy: querythrottler.ThrottlingStrategy_TABLET_THROTTLER,
					TabletStrategyConfig: &querythrottler.TabletStrategyConfig{
						TabletRules: map[string]*querythrottler.StatementRuleSet{
							"PRIMARY": {
								StatementRules: map[string]*querythrottler.MetricRuleSet{
									"INSERT": {
										MetricRules: map[string]*querythrottler.MetricRule{
											"lag": {
												Thresholds: []*querythrottler.ThrottleThreshold{
													// Throttle descends as above ascends, so a sort on the wrong field fails.
													{Above: 10, Throttle: 25},
													{Above: 2, Throttle: 100},
													{Above: 5, Throttle: 50},
												},
											},
										},
									},
								},
							},
						},
					},
				},
			},
			expected: &vtctldatapb.UpdateQueryThrottlerConfigResponse{},
			wantConfig: &querythrottler.Config{
				Enabled:  true,
				Strategy: querythrottler.ThrottlingStrategy_TABLET_THROTTLER,
				TabletStrategyConfig: &querythrottler.TabletStrategyConfig{
					TabletRules: map[string]*querythrottler.StatementRuleSet{
						"PRIMARY": {
							StatementRules: map[string]*querythrottler.MetricRuleSet{
								"INSERT": {
									MetricRules: map[string]*querythrottler.MetricRule{
										"lag": {
											Thresholds: []*querythrottler.ThrottleThreshold{
												{Above: 2, Throttle: 100},
												{Above: 5, Throttle: 50},
												{Above: 10, Throttle: 25},
											},
										},
									},
								},
							},
						},
					},
				},
			},
		},
		{
			name:  "keyspace not found",
			cells: []string{"zone1"},
			keyspace: &vtctldatapb.Keyspace{
				Name:     "otherkeyspace",
				Keyspace: &topodatapb.Keyspace{},
			},
			req: &vtctldatapb.UpdateQueryThrottlerConfigRequest{
				Keyspace: "nonexistent",
				QueryThrottlerConfig: &querythrottler.Config{
					Enabled:  true,
					Strategy: querythrottler.ThrottlingStrategy_TABLET_THROTTLER,
					TabletStrategyConfig: &querythrottler.TabletStrategyConfig{
						TabletRules: map[string]*querythrottler.StatementRuleSet{
							"PRIMARY": {
								StatementRules: map[string]*querythrottler.MetricRuleSet{
									"SELECT": {
										MetricRules: map[string]*querythrottler.MetricRule{
											"lag": {
												Thresholds: []*querythrottler.ThrottleThreshold{
													{Above: 5.0, Throttle: 100},
												},
											},
										},
									},
								},
							},
						},
					},
				},
			},
			wantCode:        vtrpc.Code_NOT_FOUND,
			wantErrContains: "failed to lock keyspace nonexistent",
		},
		{
			name:  "SrvKeyspace update fails",
			cells: []string{"zone1", "zone2"},
			keyspace: &vtctldatapb.Keyspace{
				Name:     "testkeyspace",
				Keyspace: &topodatapb.Keyspace{},
			},
			req: &vtctldatapb.UpdateQueryThrottlerConfigRequest{
				Keyspace: "testkeyspace",
				QueryThrottlerConfig: &querythrottler.Config{
					Enabled:  true,
					Strategy: querythrottler.ThrottlingStrategy_TABLET_THROTTLER,
					TabletStrategyConfig: &querythrottler.TabletStrategyConfig{
						TabletRules: map[string]*querythrottler.StatementRuleSet{
							"PRIMARY": {
								StatementRules: map[string]*querythrottler.MetricRuleSet{
									"SELECT": {
										MetricRules: map[string]*querythrottler.MetricRule{
											"lag": {
												Thresholds: []*querythrottler.ThrottleThreshold{
													{Above: 5.0, Throttle: 100},
												},
											},
										},
									},
								},
							},
						},
					},
				},
			},
			failSrvKeyspaceUpdate: true,
			wantCode:              vtrpc.Code_UNAVAILABLE,
			wantErrContains:       "re-run the command",
		},
		{
			name:  "reading the cells times out after the keyspace update",
			cells: []string{"zone1"},
			keyspace: &vtctldatapb.Keyspace{
				Name:     "testkeyspace",
				Keyspace: &topodatapb.Keyspace{},
			},
			req: &vtctldatapb.UpdateQueryThrottlerConfigRequest{
				Keyspace:             "testkeyspace",
				QueryThrottlerConfig: &querythrottler.Config{Enabled: false},
			},
			failCellListRead: true,
			wantCode:         vtrpc.Code_DEADLINE_EXCEEDED,
			wantErrContains:  "re-run the command",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()

			ts, factory := memorytopo.NewServerAndFactory(ctx, tt.cells...)
			vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, nil, func(ts *topo.Server) vtctlservicepb.VtctldServer {
				return NewVtctldServer(vtenv.NewTestEnv(), ts)
			})

			// Add the keyspace
			testutil.AddKeyspace(ctx, t, ts, tt.keyspace)

			// Add SrvKeyspace for the keyspace in all cells
			for _, cell := range tt.cells {
				err := ts.UpdateSrvKeyspace(ctx, cell, tt.keyspace.Name, &topodatapb.SrvKeyspace{})
				require.NoError(t, err)
			}

			if tt.failSrvKeyspaceUpdate {
				factory.AddOperationError(memorytopo.Update, "SrvKeyspace$", errors.New("cell unreachable"))
			}
			if tt.failCellListRead {
				factory.AddOperationError(memorytopo.ListDir, "cells$", topo.NewError(topo.Timeout, "cells"))
			}

			// Call the RPC
			resp, err := vtctld.UpdateQueryThrottlerConfig(ctx, tt.req)

			if tt.wantCode != vtrpc.Code_OK {
				require.Error(t, err)
				assert.Equal(t, tt.wantCode, vterrors.Code(err), "error: %v", err)
				assert.ErrorContains(t, err, tt.wantErrContains)
				if tt.failSrvKeyspaceUpdate || tt.failCellListRead {
					// The Keyspace is written before the SrvKeyspaces, so it already holds the config.
					ks, err := ts.GetKeyspace(ctx, tt.req.Keyspace)
					require.NoError(t, err)
					utils.MustMatch(t, tt.req.QueryThrottlerConfig, ks.QueryThrottlerConfig)
				}
				return
			}

			require.NoError(t, err)
			utils.MustMatch(t, tt.expected, resp)

			wantConfig := tt.wantConfig
			if wantConfig == nil {
				wantConfig = tt.req.QueryThrottlerConfig
			}

			// Verify the keyspace was updated
			ks, err := ts.GetKeyspace(ctx, tt.req.Keyspace)
			require.NoError(t, err)
			utils.MustMatch(t, wantConfig, ks.QueryThrottlerConfig)

			// Verify SrvKeyspace was updated in all cells
			for _, cell := range tt.cells {
				srvKs, err := ts.GetSrvKeyspace(ctx, cell, tt.req.Keyspace)
				require.NoError(t, err)
				utils.MustMatch(t, wantConfig, srvKs.QueryThrottlerConfig)
			}
		})
	}
}

func TestMain(m *testing.M) {
	_flag.ParseFlagsForTest()
	os.Exit(m.Run())
}

// TestValidateTabletThrottlerStrategyConfig_RejectsUnenforceableRules covers configs that would be
// accepted as enabled while containing a rule that can never throttle a query.
func TestValidateTabletThrottlerStrategyConfig_RejectsUnenforceableRules(t *testing.T) {
	// config builds an enabled TABLET_THROTTLER config with a single PRIMARY rule set.
	config := func(stmtRules map[string]*querythrottler.MetricRuleSet) *querythrottler.Config {
		return &querythrottler.Config{
			Enabled:  true,
			Strategy: querythrottler.ThrottlingStrategy_TABLET_THROTTLER,
			TabletStrategyConfig: &querythrottler.TabletStrategyConfig{
				TabletRules: map[string]*querythrottler.StatementRuleSet{
					"PRIMARY": {StatementRules: stmtRules},
				},
			},
		}
	}
	// rule builds a single-metric rule set for stmtType.
	rule := func(stmtType string, thresholds ...*querythrottler.ThrottleThreshold) map[string]*querythrottler.MetricRuleSet {
		return map[string]*querythrottler.MetricRuleSet{
			stmtType: {MetricRules: map[string]*querythrottler.MetricRule{
				"lag": {Thresholds: thresholds},
			}},
		}
	}

	tests := []struct {
		name    string
		config  *querythrottler.Config
		wantErr string
	}{
		{
			name:    "empty statement_rules",
			config:  config(nil),
			wantErr: "statement_rules cannot be empty (tablet_type=PRIMARY)",
		},
		{
			name:    "empty metric_rules",
			config:  config(map[string]*querythrottler.MetricRuleSet{"SELECT": {}}),
			wantErr: "metric_rules cannot be empty (tablet_type=PRIMARY, statement=SELECT)",
		},
		{
			name: "nil metric rule",
			config: config(map[string]*querythrottler.MetricRuleSet{
				"SELECT": {MetricRules: map[string]*querythrottler.MetricRule{"lag": nil}},
			}),
			wantErr: "thresholds cannot be empty (tablet_type=PRIMARY, statement=SELECT, metric=lag)",
		},
		{
			name:    "empty thresholds",
			config:  config(rule("SELECT")),
			wantErr: "thresholds cannot be empty (tablet_type=PRIMARY, statement=SELECT, metric=lag)",
		},
		{
			name:    "NaN above",
			config:  config(rule("SELECT", &querythrottler.ThrottleThreshold{Above: math.NaN(), Throttle: 100})),
			wantErr: "threshold[0] 'above' must be a finite number, got NaN",
		},
		{
			name:    "positive infinity above",
			config:  config(rule("SELECT", &querythrottler.ThrottleThreshold{Above: math.Inf(1), Throttle: 100})),
			wantErr: "threshold[0] 'above' must be a finite number, got +Inf",
		},
		{
			name:    "negative infinity above",
			config:  config(rule("SELECT", &querythrottler.ThrottleThreshold{Above: math.Inf(-1), Throttle: 100})),
			wantErr: "threshold[0] 'above' must be a finite number, got -Inf",
		},
	}
	// DDL plans can reach the throttler without a parsed query, and their rules still apply,
	// so DDL is a valid statement type like the data-plane ones.
	for _, stmtType := range []string{"SELECT", "INSERT", "REPLACE", "UPDATE", "DELETE", "DDL"} {
		tests = append(tests, struct {
			name    string
			config  *querythrottler.Config
			wantErr string
		}{
			name:   stmtType + " statement type is supported",
			config: config(rule(stmtType, &querythrottler.ThrottleThreshold{Above: 5, Throttle: 100})),
		})
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateTabletThrottlerStrategyConfig(tt.config)
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}
