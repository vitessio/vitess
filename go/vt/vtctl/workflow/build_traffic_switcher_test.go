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
	"errors"
	"fmt"
	"path"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vterrors"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

// setTopoReadConcurrency sets topo.DefaultReadConcurrency to limit until the
// test ends.
func setTopoReadConcurrency(t *testing.T, limit int64) {
	t.Helper()
	prev := topo.DefaultReadConcurrency
	topo.DefaultReadConcurrency = limit
	t.Cleanup(func() {
		topo.DefaultReadConcurrency = prev
	})
}

// recordPeak raises peak to current if current is higher.
func recordPeak(peak *atomic.Int32, current int32) {
	for {
		prev := peak.Load()
		if current <= prev || peak.CompareAndSwap(prev, current) {
			return
		}
	}
}

// TestBuildTargetsBoundedConcurrency verifies that BuildTargets reads the
// workflow from at most topo.DefaultReadConcurrency target primaries at once.
func TestBuildTargetsBoundedConcurrency(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	setTopoReadConcurrency(t, 3)

	shards := []string{
		"-10", "10-20", "20-30", "30-40",
		"40-50", "50-60", "60-70", "70-80",
		"80-a0", "a0-c0", "c0-e0", "e0-",
	}
	ts, _ := newRecordingTopo(t, ctx, defaultCellName)
	createKeyspaceShardsAndPrimaries(t, ctx, ts, defaultCellName, "targetks", shards, 200, true)

	var (
		active       atomic.Int32
		peak         atomic.Int32
		reachedLimit = make(chan struct{})
		releaseOnce  sync.Once
	)

	tmc := &hookTMClient{
		onReadWorkflow: func(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.ReadVReplicationWorkflowRequest) (*tabletmanagerdatapb.ReadVReplicationWorkflowResponse, error) {
			cur := active.Add(1)
			defer active.Add(-1)
			recordPeak(&peak, cur)
			if cur == 3 {
				releaseOnce.Do(func() { close(reachedLimit) })
			}
			select {
			case <-reachedLimit:
			case <-ctx.Done():
				return nil, ctx.Err()
			}

			return makeWorkflowResponse(req.Workflow, "sourceks", []string{"0"}, []string{"t1"}), nil
		},
	}

	tgtInfo, err := BuildTargets(ctx, ts, tmc, "targetks", "wf1")
	require.NoError(t, err)
	require.Len(t, tgtInfo.Targets, len(shards))
	assert.Equal(t, int32(3), peak.Load(), "expected concurrent execution capped at topo.DefaultReadConcurrency")
	for _, shard := range shards {
		assert.Contains(t, tgtInfo.Targets, shard)
	}
}

// TestBuildTargetsClampsNonPositiveConcurrency verifies that BuildTargets
// reads one target primary at a time when topo.DefaultReadConcurrency is zero
// or negative.
func TestBuildTargetsClampsNonPositiveConcurrency(t *testing.T) {
	for _, limit := range []int64{0, -1} {
		t.Run(fmt.Sprintf("limit=%d", limit), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()

			shards := []string{"-40", "40-80", "80-"}
			ts, _ := newRecordingTopo(t, ctx, defaultCellName)
			createKeyspaceShardsAndPrimaries(t, ctx, ts, defaultCellName, "targetks", shards, 200, true)

			setTopoReadConcurrency(t, limit)
			assert.Equal(t, 1, shardReadConcurrency())

			var active, peak atomic.Int32
			tmc := &hookTMClient{
				onReadWorkflow: func(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.ReadVReplicationWorkflowRequest) (*tabletmanagerdatapb.ReadVReplicationWorkflowResponse, error) {
					cur := active.Add(1)
					defer active.Add(-1)
					recordPeak(&peak, cur)
					return makeWorkflowResponse(req.Workflow, "sourceks", []string{"0"}, []string{"t1"}), nil
				},
			}

			tgtInfo, err := BuildTargets(ctx, ts, tmc, "targetks", "wf1")
			require.NoError(t, err)
			require.Len(t, tgtInfo.Targets, len(shards))
			assert.Equal(t, int32(1), peak.Load())
		})
	}
}

// TestBuildTargetsDeterministicAggregationAndErrors verifies that BuildTargets
// combines the workflows of the target shards in shard order, and that a
// missing primary or a failed read fails it.
func TestBuildTargetsDeterministicAggregationAndErrors(t *testing.T) {
	t.Run("deterministic metadata hash frozen and skipped shards", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()

		shards := []string{"-40", "40-80", "80-c0", "c0-"}
		ts, _ := newRecordingTopo(t, ctx, defaultCellName)
		createKeyspaceShardsAndPrimaries(t, ctx, ts, defaultCellName, "targetks", shards, 200, true)

		tmc := &hookTMClient{
			onReadWorkflow: func(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.ReadVReplicationWorkflowRequest) (*tabletmanagerdatapb.ReadVReplicationWorkflowResponse, error) {
				switch tablet.Shard {
				case "-40":
					resp := makeWorkflowResponse(req.Workflow, "sourceks", []string{"0"}, []string{"t1"})
					resp.Cells = "cell1"
					resp.TabletTypes = []topodatapb.TabletType{topodatapb.TabletType_REPLICA}
					resp.Options = `{"tenant_id":"t-a"}`
					return resp, nil
				case "40-80":
					return &tabletmanagerdatapb.ReadVReplicationWorkflowResponse{Workflow: req.Workflow}, nil
				case "80-c0":
					resp := makeWorkflowResponse(req.Workflow, "sourceks", []string{"0"}, []string{"t1"})
					resp.Cells = "cell2"
					resp.TabletTypes = []topodatapb.TabletType{topodatapb.TabletType_RDONLY}
					resp.Streams[0].Message = Frozen
					return resp, nil
				case "c0-":
					resp := makeWorkflowResponse(req.Workflow, "sourceks", []string{"0"}, []string{"t1"})
					resp.Cells = "cell3"
					resp.TabletTypes = []topodatapb.TabletType{topodatapb.TabletType_PRIMARY}
					resp.Options = `{"tenant_id":"t-final"}`
					resp.WorkflowSubType = binlogdatapb.VReplicationWorkflowSubType_Partial
					return resp, nil
				default:
					return nil, fmt.Errorf("unexpected shard %s", tablet.Shard)
				}
			},
		}

		var wantHash int64
		for i := range 5 {
			tgtInfo, err := BuildTargets(ctx, ts, tmc, "targetks", "wf1")
			require.NoError(t, err)
			require.Len(t, tgtInfo.Targets, 3)
			assert.NotContains(t, tgtInfo.Targets, "40-80")
			assert.True(t, tgtInfo.Frozen)
			assert.Equal(t, "cell3", tgtInfo.OptCells)
			assert.Equal(t, "primary", tgtInfo.OptTabletTypes)
			assert.Equal(t, binlogdatapb.VReplicationWorkflowSubType_Partial, tgtInfo.WorkflowSubType)
			assert.Equal(t, "t-final", tgtInfo.Options.GetTenantId())

			h := HashStreams("targetks", tgtInfo.Targets)
			if i == 0 {
				wantHash = h
			} else {
				assert.Equal(t, wantHash, h)
			}
		}
	})

	t.Run("missing primary fails before tablet or workflow reads", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()

		shards := []string{"-40", "40-80", "80-c0", "c0-"}
		ts, factory := newRecordingTopo(t, ctx, defaultCellName)
		createKeyspaceShardsAndPrimaries(t, ctx, ts, defaultCellName, "targetks", shards, 200, true)

		for _, missing := range []string{"40-80", "80-c0"} {
			_, err := ts.UpdateShardFields(ctx, "targetks", missing, func(si *topo.ShardInfo) error {
				si.PrimaryAlias = nil
				return nil
			})
			require.NoError(t, err)
		}
		firstMissing, err := ts.GetShard(ctx, "targetks", "40-80")
		require.NoError(t, err)
		factory.resetCounts()

		var tmcCalls atomic.Int32
		tmc := &hookTMClient{
			onReadWorkflow: func(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.ReadVReplicationWorkflowRequest) (*tabletmanagerdatapb.ReadVReplicationWorkflowResponse, error) {
				tmcCalls.Add(1)
				return makeWorkflowResponse(req.Workflow, "sourceks", []string{"0"}, []string{"t1"}), nil
			},
		}

		_, err = BuildTargets(ctx, ts, tmc, "targetks", "wf1")
		require.Error(t, err)
		assert.Equal(t, vtrpcpb.Code_INTERNAL, vterrors.Code(err))
		assert.ErrorContains(t, err, fmt.Sprintf("shard targetks/%v doesn't have a primary set", firstMissing))
		assert.Zero(t, tmcCalls.Load())
		assert.Zero(t, factory.getCountWithPrefix("tablets/"))
	})

	t.Run("invalid options JSON reports lexicographically first shard deterministically", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()

		ts, _ := newRecordingTopo(t, ctx, defaultCellName)
		createKeyspaceShardsAndPrimaries(t, ctx, ts, defaultCellName, "targetks", []string{"-80", "80-"}, 200, true)

		tmc := &hookTMClient{
			onReadWorkflow: func(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.ReadVReplicationWorkflowRequest) (*tabletmanagerdatapb.ReadVReplicationWorkflowResponse, error) {
				resp := makeWorkflowResponse(req.Workflow, "sourceks", []string{"0"}, []string{"t1"})
				if tablet.Shard == "-80" {
					resp.Options = "{bad-first"
				} else {
					resp.Options = "{bad-second"
				}
				return resp, nil
			},
		}

		for range 20 {
			_, err := BuildTargets(ctx, ts, tmc, "targetks", "wf1")
			require.ErrorContains(t, err, "failed to unmarshal options: {bad-first")
		}
	})

	t.Run("worker error cancels siblings", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()

		setTopoReadConcurrency(t, 4)

		ts, _ := newRecordingTopo(t, ctx, defaultCellName)
		createKeyspaceShardsAndPrimaries(t, ctx, ts, defaultCellName, "targetks", []string{"-40", "40-80", "80-c0", "c0-"}, 200, true)

		wantErr := errors.New("tablet rpc failed")
		siblingStarted := make(chan struct{})
		siblingCanceled := make(chan struct{})
		var startOnce, cancelOnce sync.Once
		tmc := &hookTMClient{
			onReadWorkflow: func(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.ReadVReplicationWorkflowRequest) (*tabletmanagerdatapb.ReadVReplicationWorkflowResponse, error) {
				if tablet.Shard == "40-80" {
					select {
					case <-siblingStarted:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
					return nil, wantErr
				}
				startOnce.Do(func() { close(siblingStarted) })
				<-ctx.Done()
				cancelOnce.Do(func() { close(siblingCanceled) })
				return nil, ctx.Err()
			},
		}

		_, err := BuildTargets(ctx, ts, tmc, "targetks", "wf1")
		require.ErrorIs(t, err, wantErr)
		select {
		case <-siblingCanceled:
		default:
			require.Fail(t, "expected in-flight sibling workflow read to be canceled")
		}
	})
}

// TestBuildTrafficSwitcherSourceResolution verifies which topo reads
// buildTrafficSwitcher makes to resolve the source shards and their primaries
// for each kind of workflow.
func TestBuildTrafficSwitcherSourceResolution(t *testing.T) {
	t.Run("intra-keyspace reshard reuses target shards and primaries with zero extra shard or tablet reads", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()

		ts, factory := newRecordingTopo(t, ctx, defaultCellName)
		sourceShards := []string{"-80", "80-"}
		targetShards := []string{"-40", "40-80", "80-c0", "c0-"}
		createKeyspaceShardsAndPrimaries(t, ctx, ts, defaultCellName, "ks", sourceShards, 100, true)
		createKeyspaceShardsAndPrimaries(t, ctx, ts, defaultCellName, "ks", targetShards, 200, false)

		tmc := &hookTMClient{
			onReadWorkflow: func(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.ReadVReplicationWorkflowRequest) (*tabletmanagerdatapb.ReadVReplicationWorkflowResponse, error) {
				if slices.Contains(sourceShards, tablet.Shard) {
					return nil, nil
				}
				resp := makeWorkflowResponse(req.Workflow, "ks", sourceShards, []string{"t1"})
				resp.WorkflowType = binlogdatapb.VReplicationWorkflowType_Reshard
				return resp, nil
			},
		}
		ws := NewServer(vtenv.NewTestEnv(), ts, tmc)
		factory.resetCounts()

		sw, err := ws.buildTrafficSwitcher(ctx, "ks", "reshard_wf")
		require.NoError(t, err)
		assert.Equal(t, binlogdatapb.MigrationType_SHARDS, sw.MigrationType())
		assert.Len(t, sw.sources, len(sourceShards))
		assert.Len(t, sw.targets, len(targetShards))
		assert.NotNil(t, sw.sourceKSSchema)
		assert.Equal(t, 1, factory.listCount("keyspaces/ks/shards"))
		assert.Zero(t, factory.getCountWithPrefix("keyspaces/ks/shards/"))
		assert.Equal(t, len(sourceShards)+len(targetShards), factory.getCountWithPrefix("tablets/"))
	})

	t.Run("single source shard uses GetShard without FindAllShardsInKeyspace", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()

		ts, factory := newRecordingTopo(t, ctx, defaultCellName)
		createKeyspaceShardsAndPrimaries(t, ctx, ts, defaultCellName, "sourceks", []string{"0"}, 100, true)
		createKeyspaceShardsAndPrimaries(t, ctx, ts, defaultCellName, "targetks", []string{"-80", "80-"}, 200, true)

		tmc := &hookTMClient{
			onReadWorkflow: func(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.ReadVReplicationWorkflowRequest) (*tabletmanagerdatapb.ReadVReplicationWorkflowResponse, error) {
				return makeWorkflowResponse(req.Workflow, "sourceks", []string{"0"}, []string{"t1"}), nil
			},
		}
		ws := NewServer(vtenv.NewTestEnv(), ts, tmc)
		factory.resetCounts()

		sw, err := ws.buildTrafficSwitcher(ctx, "targetks", "mt_wf")
		require.NoError(t, err)
		assert.Equal(t, binlogdatapb.MigrationType_TABLES, sw.MigrationType())
		assert.Len(t, sw.sources, 1)
		assert.Zero(t, factory.listCount("keyspaces/sourceks/shards"))
		assert.Equal(t, 1, factory.getCount("keyspaces/sourceks/shards/0/Shard"))
	})

	t.Run("multi-shard source uses one FindAllShardsInKeyspace and zero GetShard", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()

		ts, factory := newRecordingTopo(t, ctx, defaultCellName)
		sourceShards := []string{"-40", "40-80", "80-c0", "c0-"}
		createKeyspaceShardsAndPrimaries(t, ctx, ts, defaultCellName, "sourceks", sourceShards, 100, true)
		createKeyspaceShardsAndPrimaries(t, ctx, ts, defaultCellName, "targetks", []string{"-80", "80-"}, 200, true)

		tmc := &hookTMClient{
			onReadWorkflow: func(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.ReadVReplicationWorkflowRequest) (*tabletmanagerdatapb.ReadVReplicationWorkflowResponse, error) {
				return makeWorkflowResponse(req.Workflow, "sourceks", sourceShards, []string{"t1"}), nil
			},
		}
		ws := NewServer(vtenv.NewTestEnv(), ts, tmc)
		factory.resetCounts()

		sw, err := ws.buildTrafficSwitcher(ctx, "targetks", "mt_wf")
		require.NoError(t, err)
		assert.Len(t, sw.sources, len(sourceShards))
		assert.Equal(t, 1, factory.listCount("keyspaces/sourceks/shards"))
		assert.Zero(t, factory.getCountWithPrefix("keyspaces/sourceks/shards/"))
	})

	t.Run("multi-shard source missing shard falls back to GetShard preserving NoNode", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()

		ts, factory := newRecordingTopo(t, ctx, defaultCellName)
		createKeyspaceShardsAndPrimaries(t, ctx, ts, defaultCellName, "sourceks", []string{"-80"}, 100, true)
		createKeyspaceShardsAndPrimaries(t, ctx, ts, defaultCellName, "targetks", []string{"0"}, 200, true)

		tmc := &hookTMClient{
			onReadWorkflow: func(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.ReadVReplicationWorkflowRequest) (*tabletmanagerdatapb.ReadVReplicationWorkflowResponse, error) {
				return makeWorkflowResponse(req.Workflow, "sourceks", []string{"-80", "80-"}, []string{"t1"}), nil
			},
		}
		ws := NewServer(vtenv.NewTestEnv(), ts, tmc)
		factory.resetCounts()

		_, err := ws.buildTrafficSwitcher(ctx, "targetks", "mt_wf")
		require.Error(t, err)
		assert.True(t, topo.IsErrType(err, topo.NoNode), "expected topo.NoNode, got %v", err)
		assert.Equal(t, 1, factory.listCount("keyspaces/sourceks/shards"))
		assert.Equal(t, 1, factory.getCount("keyspaces/sourceks/shards/80-/Shard"))
	})

	t.Run("external cluster reads from external topo even when keyspace name matches target", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()

		ts, _ := newRecordingTopo(t, ctx, defaultCellName)
		createKeyspaceShardsAndPrimaries(t, ctx, ts, defaultCellName, "sameks", []string{"0"}, 200, true)

		extTopo, extFactory := newRecordingTopo(t, ctx, "extcell")
		createKeyspaceShardsAndPrimaries(t, ctx, extTopo, "extcell", "sameks", []string{"-80", "80-"}, 500, true)

		extTopoType := "memorytopo-build-ts-ext-" + uuid.NewString()
		topo.RegisterFactory(extTopoType, extFactory)
		require.NoError(t, ts.CreateExternalVitessCluster(ctx, "ext", &topodatapb.ExternalVitessCluster{
			TopoConfig: &topodatapb.TopoConfig{TopoType: extTopoType},
		}))

		tmc := &hookTMClient{
			onReadWorkflow: func(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.ReadVReplicationWorkflowRequest) (*tabletmanagerdatapb.ReadVReplicationWorkflowResponse, error) {
				resp := makeWorkflowResponse(req.Workflow, "sameks", []string{"-80", "80-"}, []string{"t1"})
				resp.WorkflowType = binlogdatapb.VReplicationWorkflowType_Migrate
				for _, stream := range resp.Streams {
					stream.Bls.ExternalCluster = "ext"
				}
				return resp, nil
			},
		}
		ws := NewServer(vtenv.NewTestEnv(), ts, tmc)
		extFactory.resetCounts()

		sw, err := ws.buildTrafficSwitcher(ctx, "sameks", "migrate_wf")
		require.NoError(t, err)
		require.NotNil(t, sw.externalTopo)
		assert.Equal(t, binlogdatapb.MigrationType_TABLES, sw.MigrationType())
		require.Len(t, sw.sources, 2)
		assert.Equal(t, uint32(500), sw.sources["-80"].GetPrimary().Alias.Uid)
		assert.Equal(t, uint32(501), sw.sources["80-"].GetPrimary().Alias.Uid)
		assert.Equal(t, 1, extFactory.listCount("keyspaces/sameks/shards"))
	})

	t.Run("ignoreSourceKeyspace skips source reads and classifies a workflow within one keyspace as SHARDS", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()

		ts, factory := newRecordingTopo(t, ctx, defaultCellName)
		createKeyspaceShardsAndPrimaries(t, ctx, ts, defaultCellName, "ks", []string{"-80"}, 200, true)

		tmc := &hookTMClient{
			onReadWorkflow: func(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.ReadVReplicationWorkflowRequest) (*tabletmanagerdatapb.ReadVReplicationWorkflowResponse, error) {
				resp := makeWorkflowResponse(req.Workflow, "ks", []string{"-80"}, []string{"t1"})
				resp.WorkflowType = binlogdatapb.VReplicationWorkflowType_Materialize
				return resp, nil
			},
		}
		ws := NewServer(vtenv.NewTestEnv(), ts, tmc)
		factory.resetCounts()

		sw, err := ws.buildTrafficSwitcher(ctx, "ks", "mat_wf", IgnoreSourceKeyspace())
		require.NoError(t, err)
		assert.Empty(t, sw.sources)
		assert.Nil(t, sw.sourceKSSchema)
		assert.Equal(t, binlogdatapb.MigrationType_SHARDS, sw.MigrationType())
		assert.Zero(t, factory.getCount("keyspaces/ks/VSchema"))
	})
}

// TestBuildTrafficSwitcherValidationErrorsBeforeSourceIO verifies that
// buildTrafficSwitcher rejects inconsistent streams and source shards without
// a primary before it reads from the source keyspace.
func TestBuildTrafficSwitcherValidationErrorsBeforeSourceIO(t *testing.T) {
	testCases := []struct {
		name      string
		buildResp func(shard string) *tabletmanagerdatapb.ReadVReplicationWorkflowResponse
		wantErr   string
	}{
		{
			name: "mismatched source keyspaces",
			buildResp: func(shard string) *tabletmanagerdatapb.ReadVReplicationWorkflowResponse {
				if shard == "-40" {
					return makeWorkflowResponse("wf1", "ks1", []string{"0"}, []string{"t1"})
				}
				return makeWorkflowResponse("wf1", "ks2", []string{"0"}, []string{"t1"})
			},
			wantErr: "source keyspaces are mismatched across streams: ks1 vs ks2",
		},
		{
			name: "nil filter",
			buildResp: func(shard string) *tabletmanagerdatapb.ReadVReplicationWorkflowResponse {
				resp := makeWorkflowResponse("wf1", "sourceks", []string{"0"}, []string{"t1"})
				if shard == "c0-" {
					resp.Streams[0].Bls.Filter = nil
				}
				return resp
			},
			wantErr: "missing filters for sourceks/0",
		},
		{
			name: "nil filter rules",
			buildResp: func(shard string) *tabletmanagerdatapb.ReadVReplicationWorkflowResponse {
				resp := makeWorkflowResponse("wf1", "sourceks", []string{"0"}, []string{"t1"})
				if shard == "c0-" {
					resp.Streams[0].Bls.Filter.Rules = nil
				}
				return resp
			},
			wantErr: "missing filters for sourceks/0",
		},
		{
			name: "mismatched tables",
			buildResp: func(shard string) *tabletmanagerdatapb.ReadVReplicationWorkflowResponse {
				if shard == "-40" {
					return makeWorkflowResponse("wf1", "sourceks", []string{"0"}, []string{"t2", "t1"})
				}
				return makeWorkflowResponse("wf1", "sourceks", []string{"0"}, []string{"t1", "t3"})
			},
			wantErr: "table lists are mismatched across streams: [t1 t2] vs [t1 t3]",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()

			ts, factory := newRecordingTopo(t, ctx, defaultCellName)
			createKeyspaceShardsAndPrimaries(t, ctx, ts, defaultCellName, "targetks", []string{"-40", "40-80", "80-c0", "c0-"}, 200, true)

			tmc := &hookTMClient{
				onReadWorkflow: func(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.ReadVReplicationWorkflowRequest) (*tabletmanagerdatapb.ReadVReplicationWorkflowResponse, error) {
					return tc.buildResp(tablet.Shard), nil
				},
			}
			ws := NewServer(vtenv.NewTestEnv(), ts, tmc)
			factory.resetCounts()

			_, err := ws.buildTrafficSwitcher(ctx, "targetks", "wf1")
			require.Error(t, err)
			assert.Equal(t, vtrpcpb.Code_FAILED_PRECONDITION, vterrors.Code(err))
			assert.ErrorContains(t, err, tc.wantErr)
			assert.Zero(t, factory.listCount("keyspaces/sourceks/shards"))
			assert.Zero(t, factory.getCountWithPrefix("keyspaces/sourceks/"))
			assert.Zero(t, factory.getCountWithPrefix("keyspaces/ks1/"))
			assert.Zero(t, factory.getCountWithPrefix("keyspaces/ks2/"))
		})
	}

	t.Run("missing source primary fails before tablet and vschema reads", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()

		ts, factory := newRecordingTopo(t, ctx, defaultCellName)
		createKeyspaceShardsAndPrimaries(t, ctx, ts, defaultCellName, "sourceks", []string{"-80", "80-"}, 100, true)
		createKeyspaceShardsAndPrimaries(t, ctx, ts, defaultCellName, "targetks", []string{"0"}, 200, true)

		_, err := ts.UpdateShardFields(ctx, "sourceks", "80-", func(si *topo.ShardInfo) error {
			si.PrimaryAlias = nil
			return nil
		})
		require.NoError(t, err)

		tmc := &hookTMClient{
			onReadWorkflow: func(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.ReadVReplicationWorkflowRequest) (*tabletmanagerdatapb.ReadVReplicationWorkflowResponse, error) {
				return makeWorkflowResponse(req.Workflow, "sourceks", []string{"-80", "80-"}, []string{"t1"}), nil
			},
		}
		ws := NewServer(vtenv.NewTestEnv(), ts, tmc)
		factory.resetCounts()

		_, err = ws.buildTrafficSwitcher(ctx, "targetks", "wf1")
		require.Error(t, err)
		assert.Equal(t, vtrpcpb.Code_FAILED_PRECONDITION, vterrors.Code(err))
		assert.ErrorContains(t, err, "source shard sourceks/80- currently has no primary tablet")
		assert.Zero(t, factory.getCount("keyspaces/sourceks/VSchema"))
		assert.Zero(t, factory.getCount("tablets/cell-0000000100/Tablet"))
	})
}

// TestBuildTrafficSwitcherSourceResolutionCancelsSiblings verifies that a
// failed source VSchema read cancels the source primary reads in flight.
func TestBuildTrafficSwitcherSourceResolutionCancelsSiblings(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	sourceShards := []string{"-40", "40-80", "80-c0", "c0-"}
	ts, factory := newRecordingTopo(t, ctx, defaultCellName)
	createKeyspaceShardsAndPrimaries(t, ctx, ts, defaultCellName, "sourceks", sourceShards, 100, true)
	createKeyspaceShardsAndPrimaries(t, ctx, ts, defaultCellName, "targetks", []string{"0"}, 200, true)

	wantErr := errors.New("source vschema failed")
	siblingStarted := make(chan struct{})
	siblingCanceled := make(chan struct{})
	var startOnce, cancelOnce sync.Once

	factory.mu.Lock()
	factory.onGet = func(ctx context.Context, cell, filePath string) error {
		switch filePath {
		case "tablets/cell-0000000100/Tablet":
			startOnce.Do(func() { close(siblingStarted) })
			<-ctx.Done()
			cancelOnce.Do(func() { close(siblingCanceled) })
			return ctx.Err()
		case "keyspaces/sourceks/VSchema":
			select {
			case <-siblingStarted:
			case <-ctx.Done():
				return ctx.Err()
			}
			return wantErr
		default:
			return nil
		}
	}
	factory.mu.Unlock()

	tmc := &hookTMClient{
		onReadWorkflow: func(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.ReadVReplicationWorkflowRequest) (*tabletmanagerdatapb.ReadVReplicationWorkflowResponse, error) {
			return makeWorkflowResponse(req.Workflow, "sourceks", sourceShards, []string{"t1"}), nil
		},
	}
	ws := NewServer(vtenv.NewTestEnv(), ts, tmc)

	_, err := ws.buildTrafficSwitcher(ctx, "targetks", "mt_wf")
	require.ErrorIs(t, err, wantErr)
	select {
	case <-siblingCanceled:
	default:
		require.Fail(t, "expected the in-flight source primary read to be canceled")
	}
}

// TestBuildTrafficSwitcherReadsCellInfoOncePerKeyspace verifies that
// buildTrafficSwitcher reads the CellInfo of the primaries' cell once for the
// target keyspace and once for the source keyspace, rather than once per
// primary tablet.
func TestBuildTrafficSwitcherReadsCellInfoOncePerKeyspace(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	sourceShards := []string{"-40", "40-80", "80-c0", "c0-"}
	targetShards := []string{"-80", "80-"}
	ts, factory := newRecordingTopo(t, ctx, defaultCellName)
	createKeyspaceShardsAndPrimaries(t, ctx, ts, defaultCellName, "sourceks", sourceShards, 100, true)
	createKeyspaceShardsAndPrimaries(t, ctx, ts, defaultCellName, "targetks", targetShards, 200, true)

	tmc := &hookTMClient{
		onReadWorkflow: func(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.ReadVReplicationWorkflowRequest) (*tabletmanagerdatapb.ReadVReplicationWorkflowResponse, error) {
			return makeWorkflowResponse(req.Workflow, "sourceks", sourceShards, []string{"t1"}), nil
		},
	}
	ws := NewServer(vtenv.NewTestEnv(), ts, tmc)
	factory.resetCounts()

	sw, err := ws.buildTrafficSwitcher(ctx, "targetks", "mt_wf")
	require.NoError(t, err)
	assert.Len(t, sw.sources, len(sourceShards))
	assert.Len(t, sw.targets, len(targetShards))
	assert.Equal(t, 2, factory.getCount(path.Join(topo.CellsPath, defaultCellName, topo.CellInfoFile)))
	assert.Equal(t, len(sourceShards)+len(targetShards), factory.getCountWithPrefix(topo.TabletsPath+"/"))
}
