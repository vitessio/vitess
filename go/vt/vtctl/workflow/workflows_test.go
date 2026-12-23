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

package workflow

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/test/utils"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vttablet/tmclient"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
)

func TestGetStreamState(t *testing.T) {
	testCases := []struct {
		name    string
		stream  *vtctldatapb.Workflow_Stream
		rstream *tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream
		want    string
	}{
		{
			name: "error state",
			stream: &vtctldatapb.Workflow_Stream{
				Message: "test error",
			},
			want: "Error",
		},
		{
			name: "copying state",
			stream: &vtctldatapb.Workflow_Stream{
				State: "Running",
				CopyStates: []*vtctldatapb.Workflow_Stream_CopyState{
					{
						Table: "table1",
					},
				},
			},
			want: "Copying",
		},
		{
			name: "non-running and error free",
			stream: &vtctldatapb.Workflow_Stream{
				State: "Stopped",
			},
			rstream: &tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream{
				State: binlogdatapb.VReplicationWorkflowState_Stopped,
			},
			want: "Stopped",
		},
	}

	for _, tt := range testCases {
		t.Run(tt.name, func(t *testing.T) {
			state := getStreamState(tt.stream, tt.rstream)
			assert.Equal(t, tt.want, state)
		})
	}
}

func TestGetWorkflowCopyStates(t *testing.T) {
	ctx := t.Context()

	sourceShards := []string{"-"}
	targetShards := []string{"-"}

	te := newTestMaterializerEnv(t, ctx, &vtctldatapb.MaterializeSettings{
		SourceKeyspace: "source_keyspace",
		TargetKeyspace: "target_keyspace",
		Workflow:       "test_workflow",
		TableSettings: []*vtctldatapb.TableMaterializeSettings{
			{
				TargetTable:      "table1",
				SourceExpression: "select * from " + "table1",
			},
			{
				TargetTable:      "table2",
				SourceExpression: "select * from " + "table2",
			},
		},
	}, sourceShards, targetShards)

	wf := workflowFetcher{
		ts:  te.ws.ts,
		tmc: te.tmc,
	}

	tablet := &topodatapb.Tablet{
		Alias: &topodatapb.TabletAlias{
			Cell: "zone1",
			Uid:  100,
		},
	}

	query := "select vrepl_id, table_name, lastpk from _vt.copy_state where vrepl_id in (1) and id in (select max(id) from _vt.copy_state where vrepl_id in (1) group by vrepl_id, table_name)"
	te.tmc.expectVRQuery(100, query, sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("vrepl_id|table_name|lastpk", "int64|varchar|varchar"),
		"1|table1|2", "1|table2|1",
	))

	copyStates, err := wf.getWorkflowCopyStates(ctx, &topo.TabletInfo{
		Tablet: tablet,
	}, []int32{1})
	require.NoError(t, err)
	assert.Len(t, copyStates, 2)

	state1 := &vtctldatapb.Workflow_Stream_CopyState{
		Table:    "table1",
		LastPk:   "2",
		StreamId: 1,
	}
	state2 := &vtctldatapb.Workflow_Stream_CopyState{
		Table:    "table2",
		LastPk:   "1",
		StreamId: 1,
	}
	assert.Contains(t, copyStates, state1)
	assert.Contains(t, copyStates, state2)
}

func TestFetchCopyStatesByShardStream(t *testing.T) {
	ctx := t.Context()

	sourceShards := []string{"-"}
	targetShards := []string{"-"}

	te := newTestMaterializerEnv(t, ctx, &vtctldatapb.MaterializeSettings{
		SourceKeyspace: "source_keyspace",
		TargetKeyspace: "target_keyspace",
		Workflow:       "test_workflow",
		TableSettings: []*vtctldatapb.TableMaterializeSettings{
			{
				TargetTable:      "table1",
				SourceExpression: "select * from " + "table1",
			},
			{
				TargetTable:      "table2",
				SourceExpression: "select * from " + "table2",
			},
		},
	}, sourceShards, targetShards)

	wf := workflowFetcher{
		ts:  te.ws.ts,
		tmc: te.tmc,
	}

	tablet := &topodatapb.Tablet{
		Shard: "-80",
		Alias: &topodatapb.TabletAlias{
			Cell: "zone1",
			Uid:  100,
		},
	}
	tablet2 := &topodatapb.Tablet{
		Shard: "80-",
		Alias: &topodatapb.TabletAlias{
			Cell: "zone1",
			Uid:  101,
		},
	}

	query := "select vrepl_id, table_name, lastpk from _vt.copy_state where vrepl_id in (1, 2) and id in (select max(id) from _vt.copy_state where vrepl_id in (1, 2) group by vrepl_id, table_name)"
	te.tmc.expectVRQuery(100, query, sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("vrepl_id|table_name|lastpk", "int64|varchar|varchar"),
		"1|table1|2", "2|table2|1", "2|table1|1",
	))

	te.tmc.expectVRQuery(101, query, sqltypes.MakeTestResult(
		sqltypes.MakeTestFields("vrepl_id|table_name|lastpk", "int64|varchar|varchar"),
		"1|table1|2", "1|table2|1",
	))

	ti := &topo.TabletInfo{
		Tablet: tablet,
	}
	ti2 := &topo.TabletInfo{
		Tablet: tablet2,
	}

	readVReplicationResponse := []*shardWorkflows{
		{
			tablet: ti,
			workflows: &tabletmanagerdatapb.ReadVReplicationWorkflowsResponse{
				Workflows: []*tabletmanagerdatapb.ReadVReplicationWorkflowResponse{
					{
						Streams: []*tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream{
							{
								Id: 1,
							}, {
								Id: 2,
							},
						},
					},
				},
			},
		},
		{
			tablet: ti2,
			workflows: &tabletmanagerdatapb.ReadVReplicationWorkflowsResponse{
				Workflows: []*tabletmanagerdatapb.ReadVReplicationWorkflowResponse{
					{
						Streams: []*tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream{
							{
								Id: 1,
							}, {
								Id: 2,
							},
						},
					},
				},
			},
		},
	}
	copyStatesByStreamId, err := wf.fetchCopyStatesByShardStream(ctx, readVReplicationResponse)
	require.NoError(t, err)

	copyStates1 := copyStatesByStreamId["-80/1"]
	copyStates2 := copyStatesByStreamId["-80/2"]
	copyStates3 := copyStatesByStreamId["80-/1"]

	require.NotNil(t, copyStates1)
	require.NotNil(t, copyStates2)
	require.NotNil(t, copyStates3)

	assert.Len(t, copyStates1, 1)
	assert.Len(t, copyStates2, 2)
	assert.Len(t, copyStates3, 2)

	assert.Nil(t, copyStatesByStreamId["80-/2"])
}

// shardGetHookFactory wraps a memorytopo factory to intercept global GetShard calls.
type shardGetHookFactory struct {
	*memorytopo.Factory

	// mu protects onShardGet.
	mu sync.Mutex

	// onShardGet is an optional hook invoked before each global GetShard read.
	onShardGet func(ctx context.Context, keyspace, shard string) error
}

// Create wraps the global cell connection with shardGetHookConn.
func (f *shardGetHookFactory) Create(cell, serverAddr, root string) (topo.Conn, error) {
	conn, err := f.Factory.Create(cell, serverAddr, root)
	if err != nil || cell != topo.GlobalCell {
		return conn, err
	}
	return &shardGetHookConn{Conn: conn, factory: f}, nil
}

// setOnShardGet sets or clears the hook invoked before global GetShard reads.
func (f *shardGetHookFactory) setOnShardGet(fn func(ctx context.Context, keyspace, shard string) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onShardGet = fn
}

// shardGetHookConn intercepts global topo Get calls for shard records.
type shardGetHookConn struct {
	topo.Conn

	// factory owns the shared GetShard hook.
	factory *shardGetHookFactory
}

// Get invokes any configured shard hook before delegating to the underlying connection.
func (c *shardGetHookConn) Get(ctx context.Context, filePath string) ([]byte, topo.Version, error) {
	if ks, shard, ok := parseShardTopoPath(filePath); ok {
		c.factory.mu.Lock()
		hook := c.factory.onShardGet
		c.factory.mu.Unlock()

		if hook != nil {
			if err := hook(ctx, ks, shard); err != nil {
				return nil, nil, err
			}
		}
	}
	return c.Conn.Get(ctx, filePath)
}

// parseShardTopoPath extracts keyspace and shard from a global shard record path.
func parseShardTopoPath(filePath string) (string, string, bool) {
	parts := strings.Split(strings.TrimPrefix(filePath, "/"), "/")
	if len(parts) != 5 || parts[0] != topo.KeyspacesPath || parts[2] != topo.ShardsPath || parts[4] != topo.ShardFile {
		return "", "", false
	}
	return parts[1], parts[3], true
}

// newShardGetHookTopoServer constructs a memorytopo server that can intercept global GetShard calls.
func newShardGetHookTopoServer(t *testing.T, ctx context.Context, cells ...string) (*topo.Server, *shardGetHookFactory) {
	t.Helper()

	baseTS, memFactory := memorytopo.NewServerAndFactory(ctx, cells...)
	t.Cleanup(baseTS.Close)

	hf := &shardGetHookFactory{
		Factory: memFactory,
	}
	ts, err := topo.NewWithFactory(hf, "", "")
	require.NoError(t, err)
	t.Cleanup(ts.Close)

	return ts, hf
}

// TestGetWorkflowsCancelsSiblingGetShardOnFailure verifies that when one shard's
// global GetShard call fails inside forAllShards, sibling GetShard calls receive
// context cancellation promptly.
func TestGetWorkflowsCancelsSiblingGetShardOnFailure(t *testing.T) {
	ctx := t.Context()
	const keyspace = "target_ks"

	ts, hf := newShardGetHookTopoServer(t, ctx, "zone1")
	require.NoError(t, ts.CreateKeyspace(ctx, keyspace, &topodatapb.Keyspace{}))
	require.NoError(t, ts.CreateShard(ctx, keyspace, "-80"))
	require.NoError(t, ts.CreateShard(ctx, keyspace, "80-"))

	ws := NewServer(vtenv.NewTestEnv(), ts, nil)

	boomErr := errors.New("injected shard read failure")
	siblingStarted := make(chan struct{})
	siblingCanceled := make(chan struct{})
	var startOnce sync.Once
	var cancelOnce sync.Once

	hf.setOnShardGet(func(ctx context.Context, ks, shard string) error {
		switch shard {
		case "80-":
			startOnce.Do(func() { close(siblingStarted) })
			select {
			case <-ctx.Done():
				cancelOnce.Do(func() { close(siblingCanceled) })
				return ctx.Err()
			case <-time.After(30 * time.Second):
				return errors.New("timed out waiting for sibling GetShard cancellation")
			}
		case "-80":
			select {
			case <-siblingStarted:
				return boomErr
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(30 * time.Second):
				return errors.New("timed out waiting for sibling GetShard to start")
			}
		default:
			return nil
		}
	})

	_, err := ws.GetWorkflows(ctx, &vtctldatapb.GetWorkflowsRequest{
		Keyspace: keyspace,
	})
	require.ErrorIs(t, err, boomErr)

	select {
	case <-siblingCanceled:
	default:
		require.Fail(t, "expected sibling GetShard context to be canceled when another shard failed")
	}
}

// shardGetCounter counts global GetShard calls observed through a shardGetHookFactory hook.
type shardGetCounter struct {
	// mu protects counts.
	mu sync.Mutex

	// counts maps "<keyspace>/<shard>" to the number of global GetShard calls.
	counts map[string]int

	// callStats counts every call to the topo by operation, in all cells.
	callStats *stats.CountersWithMultiLabels
}

// newShardGetCounter constructs an empty shardGetCounter.
func newShardGetCounter() *shardGetCounter {
	return &shardGetCounter{
		counts: make(map[string]int),
	}
}

// hook records one global GetShard call for the given keyspace and shard.
func (c *shardGetCounter) hook(_ context.Context, keyspace, shard string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.counts[keyspace+"/"+shard]++
	return nil
}

// reset clears all recorded GetShard counts.
func (c *shardGetCounter) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.counts)
}

// total returns the total number of recorded global GetShard calls.
func (c *shardGetCounter) total() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	total := 0
	for _, n := range c.counts {
		total += n
	}
	return total
}

// count returns the number of recorded global GetShard calls for one shard.
func (c *shardGetCounter) count(keyspace, shard string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.counts[keyspace+"/"+shard]
}

// workflowsFakeTMC serves preconfigured workflow and copy-state responses for GetWorkflows tests.
type workflowsFakeTMC struct {
	tmclient.TabletManagerClient

	// workflowsByTablet maps tablet alias strings to ReadVReplicationWorkflows responses.
	workflowsByTablet map[string]*tabletmanagerdatapb.ReadVReplicationWorkflowsResponse

	// copyStatesByTablet maps tablet alias strings to _vt.copy_state query results.
	copyStatesByTablet map[string]*querypb.QueryResult

	// mu protects logQueries.
	mu sync.Mutex

	// logQueries maps tablet alias strings to the number of _vt.vreplication_log queries.
	logQueries map[string]int
}

// ReadVReplicationWorkflows returns a cloned workflow response for a tablet.
func (f *workflowsFakeTMC) ReadVReplicationWorkflows(
	ctx context.Context,
	tablet *topodatapb.Tablet,
	_ *tabletmanagerdatapb.ReadVReplicationWorkflowsRequest,
) (*tabletmanagerdatapb.ReadVReplicationWorkflowsResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	alias := topoproto.TabletAliasString(tablet.Alias)
	resp, ok := f.workflowsByTablet[alias]
	if !ok {
		return &tabletmanagerdatapb.ReadVReplicationWorkflowsResponse{}, nil
	}
	return resp.CloneVT(), nil
}

// VReplicationExec returns configured copy-state rows for a tablet.
func (f *workflowsFakeTMC) VReplicationExec(ctx context.Context, tablet *topodatapb.Tablet, query string) (*querypb.QueryResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	alias := topoproto.TabletAliasString(tablet.Alias)
	if strings.Contains(query, "_vt.vreplication_log") {
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.logQueries == nil {
			f.logQueries = make(map[string]int)
		}
		f.logQueries[alias]++
		return sqltypes.ResultToProto3(&sqltypes.Result{}), nil
	}
	if qr, ok := f.copyStatesByTablet[alias]; ok && strings.Contains(query, "_vt.copy_state") {
		return qr.CloneVT(), nil
	}
	return sqltypes.ResultToProto3(&sqltypes.Result{}), nil
}

// testShardSpec defines a shard and its primary tablet for GetWorkflows tests.
type testShardSpec struct {
	// shard is the shard name.
	shard string

	// uid is the primary tablet UID.
	uid uint32

	// isPrimaryServing controls the shard's IsPrimaryServing field in topo.
	isPrimaryServing bool

	// tabletControls are the shard's TabletControls stored in topo.
	tabletControls []*topodatapb.Shard_TabletControl
}

// setupMultiShardWorkflowTestEnv builds a multi-shard, multi-workflow Server backed by a counting topo.
func setupMultiShardWorkflowTestEnv(
	t *testing.T,
	ctx context.Context,
	keyspace string,
	shardSpecs []testShardSpec,
	workflowNames []string,
) (*Server, *shardGetCounter, map[string]*topo.TabletInfo) {
	t.Helper()

	const cell = "zone1"
	ts, hf := newShardGetHookTopoServer(t, ctx, cell)
	counter := newShardGetCounter()
	hf.setOnShardGet(counter.hook)
	counter.callStats = hf.GetCallStats()

	require.NoError(t, ts.CreateKeyspace(ctx, keyspace, &topodatapb.Keyspace{}))

	tmc := &workflowsFakeTMC{
		workflowsByTablet:  make(map[string]*tabletmanagerdatapb.ReadVReplicationWorkflowsResponse, len(shardSpecs)),
		copyStatesByTablet: make(map[string]*querypb.QueryResult, len(shardSpecs)),
	}
	tablets := make(map[string]*topo.TabletInfo, len(shardSpecs))

	for idx, spec := range shardSpecs {
		require.NoError(t, ts.CreateShard(ctx, keyspace, spec.shard))

		alias := &topodatapb.TabletAlias{Cell: cell, Uid: spec.uid}
		tablet := &topodatapb.Tablet{
			Alias:    alias,
			Keyspace: keyspace,
			Shard:    spec.shard,
			Type:     topodatapb.TabletType_PRIMARY,
		}
		require.NoError(t, ts.CreateTablet(ctx, tablet))

		_, err := ts.UpdateShardFields(ctx, keyspace, spec.shard, func(si *topo.ShardInfo) error {
			si.PrimaryAlias = alias
			si.IsPrimaryServing = spec.isPrimaryServing
			si.TabletControls = spec.tabletControls
			return nil
		})
		require.NoError(t, err)

		ti, err := ts.GetTablet(ctx, alias)
		require.NoError(t, err)
		tablets[spec.shard] = ti

		var wfResponses []*tabletmanagerdatapb.ReadVReplicationWorkflowResponse
		for wfIdx, wfName := range workflowNames {
			streams := []*tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream{
				{
					Id: int32(wfIdx*10 + 1),
					Bls: &binlogdatapb.BinlogSource{
						Keyspace: "source_ks",
						Shard:    spec.shard,
					},
					State: binlogdatapb.VReplicationWorkflowState_Running,
				},
			}
			if wfIdx == 0 {
				streams = []*tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream{
					{
						Id: 2,
						Bls: &binlogdatapb.BinlogSource{
							Keyspace: "source_ks",
							Shard:    spec.shard,
						},
						State: binlogdatapb.VReplicationWorkflowState_Running,
					},
					{
						Id: 1,
						Bls: &binlogdatapb.BinlogSource{
							Keyspace: "source_ks",
							Shard:    spec.shard,
						},
						State: binlogdatapb.VReplicationWorkflowState_Running,
					},
				}
			}
			wfResponses = append(wfResponses, &tabletmanagerdatapb.ReadVReplicationWorkflowResponse{
				Workflow:        wfName,
				WorkflowType:    binlogdatapb.VReplicationWorkflowType_MoveTables,
				WorkflowSubType: binlogdatapb.VReplicationWorkflowSubType_None,
				Cells:           cell,
				Streams:         streams,
			})
		}

		aliasStr := topoproto.TabletAliasString(alias)
		tmc.workflowsByTablet[aliasStr] = &tabletmanagerdatapb.ReadVReplicationWorkflowsResponse{
			Workflows: wfResponses,
		}

		if idx == 0 {
			tmc.copyStatesByTablet[aliasStr] = sqltypes.ResultToProto3(sqltypes.MakeTestResult(
				sqltypes.MakeTestFields("vrepl_id|table_name|lastpk", "int64|varchar|varchar"),
				"1|t1|42",
			))
		}
	}

	ws := NewServer(vtenv.NewTestEnv(), ts, tmc)
	counter.reset()
	return ws, counter, tablets
}

// TestGetWorkflowsReadsEachShardOnce verifies that GetWorkflows with IncludeLogs
// disabled reads each shard record from global topology only once regardless of
// how many workflows exist on the keyspace, while preserving shard metadata,
// stream ordering, copy states, and isolation of TabletControls across workflows.
func TestGetWorkflowsReadsEachShardOnce(t *testing.T) {
	ctx := t.Context()

	const keyspace = "target_ks"
	shardSpecs := []testShardSpec{
		{
			shard:            "-40",
			uid:              100,
			isPrimaryServing: true,
			tabletControls: []*topodatapb.Shard_TabletControl{
				{
					TabletType:   topodatapb.TabletType_PRIMARY,
					DeniedTables: []string{"t1"},
				},
			},
		},
		{
			shard:            "40-80",
			uid:              101,
			isPrimaryServing: false,
			tabletControls: []*topodatapb.Shard_TabletControl{
				{
					TabletType:   topodatapb.TabletType_REPLICA,
					Cells:        []string{"zone1"},
					DeniedTables: []string{"t2"},
				},
			},
		},
		{
			shard:            "80-c0",
			uid:              102,
			isPrimaryServing: true,
			tabletControls: []*topodatapb.Shard_TabletControl{
				{
					TabletType:   topodatapb.TabletType_PRIMARY,
					DeniedTables: []string{"t3"},
				},
			},
		},
		{
			shard:            "c0-",
			uid:              103,
			isPrimaryServing: false,
		},
	}
	workflowNames := []string{"wf1", "wf2", "wf3"}

	ws, counter, tablets := setupMultiShardWorkflowTestEnv(t, ctx, keyspace, shardSpecs, workflowNames)

	t.Run("all shards multiple workflows", func(t *testing.T) {
		counter.reset()

		res, err := ws.GetWorkflows(ctx, &vtctldatapb.GetWorkflowsRequest{
			Keyspace: keyspace,
		})
		require.NoError(t, err)

		assert.Equal(t, len(shardSpecs), counter.total(), "expected exactly one global GetShard call per shard")
		for _, spec := range shardSpecs {
			assert.Equal(t, 1, counter.count(keyspace, spec.shard), "shard %s should be read once", spec.shard)
		}

		require.Len(t, res.Workflows, len(workflowNames))
		byName := make(map[string]*vtctldatapb.Workflow, len(res.Workflows))
		for _, wf := range res.Workflows {
			byName[wf.Name] = wf
		}

		for _, wfName := range workflowNames {
			wf := byName[wfName]
			require.NotNil(t, wf, "missing workflow %s", wfName)
			require.Len(t, wf.ShardStreams, len(shardSpecs))
			assert.Equal(t, "source_ks", wf.Source.Keyspace)
			assert.Equal(t, keyspace, wf.Target.Keyspace)
			assert.Equal(t, []string{"-40", "40-80", "80-c0", "c0-"}, wf.Source.Shards)
			assert.Equal(t, []string{"-40", "40-80", "80-c0", "c0-"}, wf.Target.Shards)

			for _, spec := range shardSpecs {
				ssKey := fmt.Sprintf("%s/%s", spec.shard, tablets[spec.shard].AliasString())
				ss := wf.ShardStreams[ssKey]
				require.NotNil(t, ss, "missing shard stream %s for workflow %s", ssKey, wfName)
				assert.Equal(t, spec.isPrimaryServing, ss.IsPrimaryServing)
				utils.MustMatch(t, spec.tabletControls, ss.TabletControls)

				if wfName == "wf1" {
					require.Len(t, ss.Streams, 2)
					assert.Equal(t, int64(1), ss.Streams[0].Id)
					assert.Equal(t, int64(2), ss.Streams[1].Id)
					if spec.shard == "-40" {
						assert.Equal(t, binlogdatapb.VReplicationWorkflowState_Copying.String(), ss.Streams[0].State)
						require.Len(t, ss.Streams[0].CopyStates, 1)
						assert.Equal(t, "t1", ss.Streams[0].CopyStates[0].Table)
						assert.Equal(t, "42", ss.Streams[0].CopyStates[0].LastPk)
					}
				} else {
					require.Len(t, ss.Streams, 1)
				}
			}
		}

		firstKey := "-40/" + tablets["-40"].AliasString()
		byName["wf1"].ShardStreams[firstKey].TabletControls[0].DeniedTables[0] = "mutated"
		assert.Equal(t, []string{"t1"}, byName["wf2"].ShardStreams[firstKey].TabletControls[0].DeniedTables)
		assert.Equal(t, []string{"t1"}, byName["wf3"].ShardStreams[firstKey].TabletControls[0].DeniedTables)
	})

	t.Run("shard subset", func(t *testing.T) {
		counter.reset()

		subset := []string{"-40", "80-c0"}
		res, err := ws.GetWorkflows(ctx, &vtctldatapb.GetWorkflowsRequest{
			Keyspace: keyspace,
			Shards:   subset,
		})
		require.NoError(t, err)

		assert.Equal(t, len(subset), counter.total(), "expected exactly one global GetShard call per requested shard")
		assert.Equal(t, 1, counter.count(keyspace, "-40"))
		assert.Equal(t, 0, counter.count(keyspace, "40-80"))
		assert.Equal(t, 1, counter.count(keyspace, "80-c0"))
		assert.Equal(t, 0, counter.count(keyspace, "c0-"))

		require.Len(t, res.Workflows, len(workflowNames))
		for _, wf := range res.Workflows {
			assert.Equal(t, subset, wf.Target.Shards)
			assert.Len(t, wf.ShardStreams, len(subset))
		}
	})
}

// TestGetWorkflowsLogsReuseShardPrimaries verifies that fetching logs reads
// nothing more from the topo, however many workflows there are, and queries the
// primary of each requested shard once per workflow.
func TestGetWorkflowsLogsReuseShardPrimaries(t *testing.T) {
	const keyspace = "target_ks"
	shardSpecs := []testShardSpec{{shard: "-40", uid: 100}, {shard: "40-80", uid: 101}, {shard: "80-", uid: 102}}
	workflowNames := []string{"wf1", "wf2", "wf3"}

	testCases := []struct {
		name   string
		shards []string
		want   map[string]int
	}{
		{
			name: "all shards",
			want: map[string]int{"zone1-0000000100": 3, "zone1-0000000101": 3, "zone1-0000000102": 3},
		},
		{
			name:   "shard subset",
			shards: []string{"-40", "80-"},
			want:   map[string]int{"zone1-0000000100": 3, "zone1-0000000102": 3},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ws, counter, _ := setupMultiShardWorkflowTestEnv(t, t.Context(), keyspace, shardSpecs, workflowNames)
			tmc := ws.tmc.(*workflowsFakeTMC)

			topoCalls := func(includeLogs bool) map[string]int64 {
				counter.callStats.ResetAll()
				res, err := ws.GetWorkflows(t.Context(), &vtctldatapb.GetWorkflowsRequest{
					Keyspace:    keyspace,
					Shards:      tc.shards,
					IncludeLogs: includeLogs,
				})
				require.NoError(t, err)
				require.Len(t, res.Workflows, len(workflowNames))
				return counter.callStats.Counts()
			}
			withoutLogs := topoCalls(false)
			assert.Empty(t, tmc.logQueries)
			assert.Equal(t, withoutLogs, topoCalls(true))
			assert.Equal(t, tc.want, tmc.logQueries)
		})
	}
}

// TestGetWorkflowsLogsSkipShardsWithoutWorkflow verifies that a workflow's logs
// are read only from the primaries of the shards that have the workflow.
func TestGetWorkflowsLogsSkipShardsWithoutWorkflow(t *testing.T) {
	const keyspace = "target_ks"
	shardSpecs := []testShardSpec{{shard: "-40", uid: 100}, {shard: "40-80", uid: 101}, {shard: "80-", uid: 102}}
	ws, _, _ := setupMultiShardWorkflowTestEnv(t, t.Context(), keyspace, shardSpecs, []string{"wf1", "wf2"})
	tmc := ws.tmc.(*workflowsFakeTMC)
	first := tmc.workflowsByTablet["zone1-0000000100"]
	first.Workflows = first.Workflows[:1]

	res, err := ws.GetWorkflows(t.Context(), &vtctldatapb.GetWorkflowsRequest{
		Keyspace:    keyspace,
		IncludeLogs: true,
	})
	require.NoError(t, err)
	require.Len(t, res.Workflows, 2)
	assert.Equal(t, map[string]int{"zone1-0000000100": 1, "zone1-0000000101": 2, "zone1-0000000102": 2}, tmc.logQueries)
}
