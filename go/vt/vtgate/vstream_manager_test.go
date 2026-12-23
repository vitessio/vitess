/*
Copyright 2019 The Vitess Authors.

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

package vtgate

import (
	"context"
	"errors"
	"expvar"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"runtime/pprof"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/test/utils"
	"vitess.io/vitess/go/vt/callerid"
	"vitess.io/vitess/go/vt/discovery"
	"vitess.io/vitess/go/vt/log/logtest"
	"vitess.io/vitess/go/vt/srvtopo"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/sandboxconn"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtgatepb "vitess.io/vitess/go/vt/proto/vtgate"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

var mu sync.Mutex

func TestVStreamSkew(t *testing.T) {
	stream := func(conn *sandboxconn.SandboxConn, keyspace, shard string, count, idx int64) {
		vevents := getVEvents(keyspace, shard, count, idx)
		for _, ev := range vevents {
			conn.VStreamCh <- ev
			time.Sleep(time.Duration(idx*100) * time.Millisecond)
		}
	}

	type skewTestCase struct {
		numEventsPerShard    int64
		shard0idx, shard1idx int64
		expectedDelays       int64
	}
	tcases := []*skewTestCase{
		// shard0 events are all attempted to be sent first along with the first event of shard1 due to the increased sleep
		// for shard1 in stream(). Third event and fourth events of shard0 need to wait for shard1 to catch up
		{numEventsPerShard: 4, shard0idx: 1, shard1idx: 2, expectedDelays: 2},

		// no delays if streams are aligned or if only one stream is present
		{numEventsPerShard: 4, shard0idx: 1, shard1idx: 1, expectedDelays: 0},
		{numEventsPerShard: 4, shard0idx: 0, shard1idx: 1, expectedDelays: 0},
		{numEventsPerShard: 4, shard0idx: 1, shard1idx: 0, expectedDelays: 0},
	}
	previousDelays := int64(0)
	if vstreamSkewDelayCount == nil {
		// HACK: without a mutex we are not guaranteed that this will avoid the panic caused by a race
		// between this initialization and the one in vtgate.go
		vstreamSkewDelayCount = stats.NewCounter("VStreamEventsDelayedBySkewAlignment",
			"Number of events that had to wait because the skew across shards was too high")
	}

	cell := "aa"
	for idx, tcase := range tcases {
		t.Run("", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()

				ks := fmt.Sprintf("TestVStreamSkew-%d", idx)
				_ = createSandbox(ks)
				hc := discovery.NewFakeHealthCheck(nil)
				st := getSandboxTopo(ctx, cell, ks, []string{"-20", "20-40"})
				vsm := newTestVStreamManager(ctx, hc, st, cell)
				vgtid := &binlogdatapb.VGtid{ShardGtids: []*binlogdatapb.ShardGtid{}}
				want := int64(0)
				var sbc0, sbc1 *sandboxconn.SandboxConn
				if tcase.shard0idx != 0 {
					sbc0 = hc.AddTestTablet(cell, "1.1.1.1", 1001, ks, "-20", topodatapb.TabletType_PRIMARY, true, 1, nil)
					addTabletToSandboxTopo(t, ctx, st, ks, "-20", sbc0.Tablet())
					sbc0.VStreamCh = make(chan *binlogdatapb.VEvent)
					want += 2 * tcase.numEventsPerShard
					vgtid.ShardGtids = append(vgtid.ShardGtids, &binlogdatapb.ShardGtid{Keyspace: ks, Gtid: "pos", Shard: "-20"})
					go stream(sbc0, ks, "-20", tcase.numEventsPerShard, tcase.shard0idx)
				}
				if tcase.shard1idx != 0 {
					sbc1 = hc.AddTestTablet(cell, "1.1.1.1", 1002, ks, "20-40", topodatapb.TabletType_PRIMARY, true, 1, nil)
					addTabletToSandboxTopo(t, ctx, st, ks, "20-40", sbc1.Tablet())
					sbc1.VStreamCh = make(chan *binlogdatapb.VEvent)
					want += 2 * tcase.numEventsPerShard
					vgtid.ShardGtids = append(vgtid.ShardGtids, &binlogdatapb.ShardGtid{Keyspace: ks, Gtid: "pos", Shard: "20-40"})
					go stream(sbc1, ks, "20-40", tcase.numEventsPerShard, tcase.shard1idx)
				}

				vstreamCtx, vstreamCancel := context.WithTimeout(ctx, 1*time.Minute)
				defer vstreamCancel()

				receivedEvents := make([]*binlogdatapb.VEvent, 0)
				err := vsm.VStream(vstreamCtx, topodatapb.TabletType_PRIMARY, vgtid, nil, &vtgatepb.VStreamFlags{MinimizeSkew: true}, func(events []*binlogdatapb.VEvent) error {
					receivedEvents = append(receivedEvents, events...)

					if int64(len(receivedEvents)) == want {
						// Stop streaming after receiving both expected responses.
						vstreamCancel()
					}

					return nil
				})

				require.Error(t, err)
				require.ErrorIs(t, vterrors.UnwrapAll(err), context.Canceled)

				require.Equal(t, int(want), int(len(receivedEvents)))
				require.Equal(t, tcase.expectedDelays, vsm.GetTotalStreamDelay()-previousDelays)
				previousDelays = vsm.GetTotalStreamDelay()
			})
		})
	}
}

func TestVStreamEventsExcludeKeyspaceFromTableName(t *testing.T) {
	ctx := t.Context()

	cell := "aa"
	ks := "TestVStream"
	_ = createSandbox(ks)
	hc := discovery.NewFakeHealthCheck(nil)
	st := getSandboxTopo(ctx, cell, ks, []string{"-20"})

	vsm := newTestVStreamManager(ctx, hc, st, cell)
	sbc0 := hc.AddTestTablet(cell, "1.1.1.1", 1001, ks, "-20", topodatapb.TabletType_PRIMARY, true, 1, nil)
	addTabletToSandboxTopo(t, ctx, st, ks, "-20", sbc0.Tablet())

	send1 := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "gtid01"},
		{Type: binlogdatapb.VEventType_FIELD, FieldEvent: &binlogdatapb.FieldEvent{TableName: "f0"}},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{TableName: "t0"}},
		{Type: binlogdatapb.VEventType_COMMIT},
	}
	want1 := &binlogdatapb.VStreamResponse{Events: []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_VGTID, Vgtid: &binlogdatapb.VGtid{
			ShardGtids: []*binlogdatapb.ShardGtid{{
				Keyspace: ks,
				Shard:    "-20",
				Gtid:     "gtid01",
			}},
		}},
		// Verify that the table names lack the keyspace
		{Type: binlogdatapb.VEventType_FIELD, FieldEvent: &binlogdatapb.FieldEvent{TableName: "f0"}},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{TableName: "t0"}},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}
	sbc0.AddVStreamEvents(send1, nil)

	send2 := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "gtid02"},
		{Type: binlogdatapb.VEventType_DDL},
	}
	want2 := &binlogdatapb.VStreamResponse{Events: []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_VGTID, Vgtid: &binlogdatapb.VGtid{
			ShardGtids: []*binlogdatapb.ShardGtid{{
				Keyspace: ks,
				Shard:    "-20",
				Gtid:     "gtid02",
			}},
		}},
		{Type: binlogdatapb.VEventType_DDL},
	}}
	sbc0.AddVStreamEvents(send2, nil)

	vgtid := &binlogdatapb.VGtid{
		ShardGtids: []*binlogdatapb.ShardGtid{{
			Keyspace: ks,
			Shard:    "-20",
			Gtid:     "pos",
		}},
	}

	vstreamCtx, vstreamCancel := context.WithCancel(ctx)
	defer vstreamCancel()

	receivedResponses := make([]*binlogdatapb.VStreamResponse, 0)
	err := vsm.VStream(vstreamCtx, topodatapb.TabletType_PRIMARY, vgtid, nil, &vtgatepb.VStreamFlags{ExcludeKeyspaceFromTableName: true}, func(events []*binlogdatapb.VEvent) error {
		receivedResponses = append(receivedResponses, &binlogdatapb.VStreamResponse{Events: events})

		if len(receivedResponses) == 2 {
			// Stop streaming after receiving both expected responses.
			vstreamCancel()
		}

		return nil
	})

	require.Error(t, err)
	require.ErrorIs(t, vterrors.UnwrapAll(err), context.Canceled)

	require.ElementsMatch(t, []*binlogdatapb.VStreamResponse{want1, want2}, receivedResponses)
}

func TestVStreamEvents(t *testing.T) {
	ctx := t.Context()
	cell := "aa"
	ks := "TestVStream"
	_ = createSandbox(ks)
	hc := discovery.NewFakeHealthCheck(nil)
	st := getSandboxTopo(ctx, cell, ks, []string{"-20"})

	vsm := newTestVStreamManager(ctx, hc, st, cell)
	sbc0 := hc.AddTestTablet(cell, "1.1.1.1", 1001, ks, "-20", topodatapb.TabletType_PRIMARY, true, 1, nil)
	addTabletToSandboxTopo(t, ctx, st, ks, "-20", sbc0.Tablet())

	send1 := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "gtid01"},
		{Type: binlogdatapb.VEventType_FIELD, FieldEvent: &binlogdatapb.FieldEvent{TableName: "f0"}},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{TableName: "t0"}},
		{Type: binlogdatapb.VEventType_COMMIT},
	}
	want1 := &binlogdatapb.VStreamResponse{Events: []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_VGTID, Vgtid: &binlogdatapb.VGtid{
			ShardGtids: []*binlogdatapb.ShardGtid{{
				Keyspace: ks,
				Shard:    "-20",
				Gtid:     "gtid01",
			}},
		}},
		{Type: binlogdatapb.VEventType_FIELD, FieldEvent: &binlogdatapb.FieldEvent{TableName: "TestVStream.f0"}},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{TableName: "TestVStream.t0"}},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}
	sbc0.AddVStreamEvents(send1, nil)

	send2 := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "gtid02"},
		{Type: binlogdatapb.VEventType_DDL},
	}
	want2 := &binlogdatapb.VStreamResponse{Events: []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_VGTID, Vgtid: &binlogdatapb.VGtid{
			ShardGtids: []*binlogdatapb.ShardGtid{{
				Keyspace: ks,
				Shard:    "-20",
				Gtid:     "gtid02",
			}},
		}},
		{Type: binlogdatapb.VEventType_DDL},
	}}
	sbc0.AddVStreamEvents(send2, nil)

	vgtid := &binlogdatapb.VGtid{
		ShardGtids: []*binlogdatapb.ShardGtid{{
			Keyspace: ks,
			Shard:    "-20",
			Gtid:     "pos",
		}},
	}

	vstreamCtx, vstreamCancel := context.WithCancel(ctx)
	defer vstreamCancel()

	receivedEvents := make([]*binlogdatapb.VStreamResponse, 0)
	err := vsm.VStream(vstreamCtx, topodatapb.TabletType_PRIMARY, vgtid, nil, &vtgatepb.VStreamFlags{}, func(events []*binlogdatapb.VEvent) error {
		receivedEvents = append(receivedEvents, &binlogdatapb.VStreamResponse{Events: events})

		if len(receivedEvents) == 2 {
			// Stop streaming after receiving both expected responses.
			vstreamCancel()
		}

		return nil
	})

	require.Error(t, err)
	require.ErrorIs(t, vterrors.UnwrapAll(err), context.Canceled)

	require.ElementsMatch(t, []*binlogdatapb.VStreamResponse{want1, want2}, receivedEvents)

	// Confirm that the VStream request sent to the tablet had NoTimeouts=true so that the
	// MAX_EXECUTION_TIME query hint is not added to copy/sync queries (see issue #20039).
	require.NotEmpty(t, sbc0.VStreamRequests)
	for _, req := range sbc0.VStreamRequests {
		require.NotNil(t, req.Options)
		require.True(t, req.Options.NoTimeouts, "expected VStream request Options.NoTimeouts to be true")
		// FromVtgate makes the tablet check its throttler as vstreamer:vtgate-vstream and
		// rowstreamer:vtgate-vstream for this stream, so that it can be throttled or exempted apart from
		// VReplication workflows (see issue #21673).
		require.True(t, req.Options.FromVtgate, "expected VStream request Options.FromVtgate to be true")
	}
}

func BenchmarkVStreamEvents(b *testing.B) {
	tests := []struct {
		name                         string
		excludeKeyspaceFromTableName bool
	}{
		{"ExcludeKeyspaceFromTableName=true", true},
		{"ExcludeKeyspaceFromTableName=false", false},
	}
	for _, tt := range tests {
		b.Run(tt.name, func(b *testing.B) {
			var f *os.File
			var err error
			if os.Getenv("PROFILE_CPU") == "true" {
				f, err = os.Create("cpu.prof")
				if err != nil {
					b.Fatal(err)
				}
				defer f.Close()
			}
			ctx := b.Context()
			cell := "aa"
			ks := "TestVStream"
			_ = createSandbox(ks)
			hc := discovery.NewFakeHealthCheck(nil)
			st := getSandboxTopo(ctx, cell, ks, []string{"-20"})

			vsm := newTestVStreamManager(ctx, hc, st, cell)
			sbc0 := hc.AddTestTablet(cell, "1.1.1.1", 1001, ks, "-20", topodatapb.TabletType_PRIMARY, true, 1, nil)
			addTabletToSandboxTopo(b, ctx, st, ks, "-20", sbc0.Tablet())

			const totalEvents = 100_000
			batchSize := 10_000
			for i := 0; i < totalEvents; i += batchSize {
				var events []*binlogdatapb.VEvent
				events = append(events, &binlogdatapb.VEvent{
					Type: binlogdatapb.VEventType_GTID,
					Gtid: fmt.Sprintf("gtid-%d", i),
				})
				for j := 0; j < batchSize-2; j++ {
					events = append(events, &binlogdatapb.VEvent{
						Type: binlogdatapb.VEventType_ROW,
						RowEvent: &binlogdatapb.RowEvent{
							TableName: fmt.Sprintf("t%d", j),
						},
					})
				}
				events = append(events, &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_COMMIT})
				sbc0.AddVStreamEvents(events, nil)
			}

			vgtid := &binlogdatapb.VGtid{
				ShardGtids: []*binlogdatapb.ShardGtid{{
					Keyspace: ks,
					Shard:    "-20",
					Gtid:     "pos",
				}},
			}

			// Start the timer and CPU profile after all setup is done
			b.ResetTimer()
			if os.Getenv("PROFILE_CPU") == "true" {
				pprof.StartCPUProfile(f)
			}

			vstreamCtx, vstreamCancel := context.WithCancel(ctx)
			defer vstreamCancel()

			received := 0
			err = vsm.VStream(vstreamCtx, topodatapb.TabletType_PRIMARY, vgtid, nil, &vtgatepb.VStreamFlags{ExcludeKeyspaceFromTableName: tt.excludeKeyspaceFromTableName}, func(events []*binlogdatapb.VEvent) error {
				received += len(events)

				if received >= totalEvents {
					vstreamCancel()
				}

				return nil
			})

			b.Logf("Received events %d, expected total %d", received, totalEvents)
			b.StopTimer()
			if os.Getenv("PROFILE_CPU") == "true" {
				pprof.StopCPUProfile()
			}

			require.Error(b, err)
			require.ErrorIs(b, vterrors.UnwrapAll(err), context.Canceled)

			require.GreaterOrEqual(b, received, totalEvents)
		})
	}
}

// TestVStreamChunks ensures that a transaction that's broken
// into chunks is sent together.
func TestVStreamChunks(t *testing.T) {
	ctx := t.Context()

	ks := "TestVStream"
	cell := "aa"
	_ = createSandbox(ks)
	hc := discovery.NewFakeHealthCheck(nil)
	st := getSandboxTopo(ctx, cell, ks, []string{"-20", "20-40"})
	vsm := newTestVStreamManager(ctx, hc, st, cell)
	sbc0 := hc.AddTestTablet("aa", "1.1.1.1", 1001, ks, "-20", topodatapb.TabletType_PRIMARY, true, 1, nil)
	addTabletToSandboxTopo(t, ctx, st, ks, "-20", sbc0.Tablet())
	sbc1 := hc.AddTestTablet("aa", "1.1.1.1", 1002, ks, "20-40", topodatapb.TabletType_PRIMARY, true, 1, nil)
	addTabletToSandboxTopo(t, ctx, st, ks, "20-40", sbc1.Tablet())

	for range 100 {
		sbc0.AddVStreamEvents([]*binlogdatapb.VEvent{{Type: binlogdatapb.VEventType_DDL}}, nil)
		sbc1.AddVStreamEvents([]*binlogdatapb.VEvent{{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{TableName: "t0"}}}, nil)
	}
	sbc1.AddVStreamEvents([]*binlogdatapb.VEvent{{Type: binlogdatapb.VEventType_COMMIT}}, nil)

	rowEncountered := false
	doneCounting := false
	vgtid := &binlogdatapb.VGtid{
		ShardGtids: []*binlogdatapb.ShardGtid{{
			Keyspace: ks,
			Shard:    "-20",
			Gtid:     "pos",
		}, {
			Keyspace: ks,
			Shard:    "20-40",
			Gtid:     "pos",
		}},
	}

	vstreamCtx, vstreamCancel := context.WithCancel(ctx)
	defer vstreamCancel()

	var rowCount, ddlCount int
	err := vsm.VStream(vstreamCtx, topodatapb.TabletType_PRIMARY, vgtid, nil, &vtgatepb.VStreamFlags{}, func(events []*binlogdatapb.VEvent) error {
		switch events[0].Type {
		case binlogdatapb.VEventType_ROW:
			if doneCounting {
				assert.Failf(t, "unexpected event", "Unexpected event, only expecting DDL: %v", events[0])
				return fmt.Errorf("unexpected event: %v", events[0])
			}
			rowEncountered = true
			rowCount += 1

		case binlogdatapb.VEventType_COMMIT:
			if !rowEncountered {
				assert.Failf(t, "unexpected event", "Unexpected event, COMMIT after non-rows: %v", events[0])
				return fmt.Errorf("unexpected event: %v", events[0])
			}
			doneCounting = true

		case binlogdatapb.VEventType_DDL:
			if !doneCounting && rowEncountered {
				assert.Failf(t, "unexpected event", "Unexpected event, DDL during ROW events: %v", events[0])
				return fmt.Errorf("unexpected event: %v", events[0])
			}
			ddlCount += 1

		default:
			assert.Failf(t, "unexpected event", "Unexpected event: %v", events[0])
			return fmt.Errorf("unexpected event: %v", events[0])
		}

		if rowCount == 100 && ddlCount == 100 {
			vstreamCancel()
		}

		return nil
	})

	require.Error(t, err)
	require.ErrorIs(t, vterrors.UnwrapAll(err), context.Canceled)

	require.Equal(t, 100, rowCount)
	require.Equal(t, 100, ddlCount)
}

// Verifies that large chunked transactions from one shard
// are not interleaved with events from other shards.
func TestVStreamChunksOverSizeThreshold(t *testing.T) {
	ctx := t.Context()
	ks := "TestVStream"
	cell := "aa"
	_ = createSandbox(ks)
	hc := discovery.NewFakeHealthCheck(nil)
	st := getSandboxTopo(ctx, cell, ks, []string{"-20", "20-40"})
	vsm := newTestVStreamManager(ctx, hc, st, cell)
	vsm.vstreamsTransactionsChunked.ResetAll()
	sbc0 := hc.AddTestTablet("aa", "1.1.1.1", 1001, ks, "-20", topodatapb.TabletType_PRIMARY, true, 1, nil)
	addTabletToSandboxTopo(t, ctx, st, ks, "-20", sbc0.Tablet())
	sbc1 := hc.AddTestTablet("aa", "1.1.1.1", 1002, ks, "20-40", topodatapb.TabletType_PRIMARY, true, 1, nil)
	addTabletToSandboxTopo(t, ctx, st, ks, "20-40", sbc1.Tablet())

	rowData := make([]byte, 100)
	for i := range rowData {
		rowData[i] = byte(i % 256)
	}

	sbc0.AddVStreamEvents([]*binlogdatapb.VEvent{{Type: binlogdatapb.VEventType_BEGIN}}, nil)
	for range 50 {
		sbc0.AddVStreamEvents([]*binlogdatapb.VEvent{{
			Type: binlogdatapb.VEventType_ROW,
			RowEvent: &binlogdatapb.RowEvent{
				TableName: "shard0_table",
				RowChanges: []*binlogdatapb.RowChange{{
					After: &querypb.Row{
						Lengths: []int64{int64(len(rowData))},
						Values:  rowData,
					},
				}},
			},
		}}, nil)
	}

	sbc1.AddVStreamEvents([]*binlogdatapb.VEvent{{Type: binlogdatapb.VEventType_BEGIN}}, nil)
	sbc1.AddVStreamEvents([]*binlogdatapb.VEvent{{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{
			TableName: "shard0_table",
			RowChanges: []*binlogdatapb.RowChange{{
				After: &querypb.Row{
					Lengths: []int64{8},
					Values:  rowData[:8],
				},
			}},
		},
	}}, nil)
	sbc1.AddVStreamEvents([]*binlogdatapb.VEvent{{Type: binlogdatapb.VEventType_COMMIT}}, nil)

	for range 50 {
		sbc0.AddVStreamEvents([]*binlogdatapb.VEvent{{
			Type: binlogdatapb.VEventType_ROW,
			RowEvent: &binlogdatapb.RowEvent{
				TableName: "shard0_table",
				RowChanges: []*binlogdatapb.RowChange{{
					After: &querypb.Row{
						Lengths: []int64{int64(len(rowData))},
						Values:  rowData,
					},
				}},
			},
		}}, nil)
	}
	sbc0.AddVStreamEvents([]*binlogdatapb.VEvent{{Type: binlogdatapb.VEventType_COMMIT}}, nil)

	vgtid := &binlogdatapb.VGtid{
		ShardGtids: []*binlogdatapb.ShardGtid{{
			Keyspace: ks,
			Shard:    "-20",
			Gtid:     "pos",
		}, {
			Keyspace: ks,
			Shard:    "20-40",
			Gtid:     "pos",
		}},
	}

	vstreamCtx, vstreamCancel := context.WithCancel(ctx)
	defer vstreamCancel()

	// Track transaction states
	type txState struct {
		shard     string
		hasBegin  bool
		hasCommit bool
		rowCount  int
	}
	var currentTx *txState
	var completedTxs []*txState

	flags := &vtgatepb.VStreamFlags{
		TransactionChunkSize: 1024,
	}

	err := vsm.VStream(vstreamCtx, topodatapb.TabletType_PRIMARY, vgtid, nil, flags, func(events []*binlogdatapb.VEvent) error {
		for _, event := range events {
			switch event.Type {
			case binlogdatapb.VEventType_VGTID:
				if event.Keyspace != "" && event.Shard != "" {
					shard := event.Keyspace + "/" + event.Shard
					if currentTx != nil && currentTx.shard != "" && currentTx.shard != shard {
						return fmt.Errorf("VGTID from shard %s while transaction from shard %s is in progress (interleaving detected)", shard, currentTx.shard)
					}
					if currentTx != nil && currentTx.shard == "" {
						currentTx.shard = shard
					}
				}
			case binlogdatapb.VEventType_BEGIN:
				if currentTx != nil && !currentTx.hasCommit {
					return fmt.Errorf("BEGIN received while transaction %s is still open (interleaving detected)", currentTx.shard)
				}
				currentTx = &txState{hasBegin: true}
			case binlogdatapb.VEventType_ROW:
				if currentTx == nil {
					return errors.New("ROW event outside transaction")
				}
				currentTx.rowCount++
			case binlogdatapb.VEventType_COMMIT:
				if currentTx == nil {
					return errors.New("COMMIT without BEGIN")
				}
				currentTx.hasCommit = true
				completedTxs = append(completedTxs, currentTx)
				t.Logf("COMMIT transaction for shard %s (rows=%d, completed_txs=%d)", currentTx.shard, currentTx.rowCount, len(completedTxs))
				currentTx = nil
			default:
			}
		}

		if len(completedTxs) == 2 {
			vstreamCancel()
		}

		return nil
	})

	require.Error(t, err)
	require.ErrorIs(t, vterrors.UnwrapAll(err), context.Canceled)
	require.Len(t, completedTxs, 2, "Should receive both transactions")

	var rowCounts []int
	for _, tx := range completedTxs {
		require.True(t, tx.hasBegin, "Transaction should have BEGIN")
		require.True(t, tx.hasCommit, "Transaction should have COMMIT")
		rowCounts = append(rowCounts, tx.rowCount)
	}
	require.ElementsMatch(t, []int{1, 100}, rowCounts, "Should have one transaction with 1 row and one with 100 rows")

	chunkedCounts := vsm.vstreamsTransactionsChunked.Counts()
	require.Contains(t, chunkedCounts, "TestVStream.-20.PRIMARY", "Should have chunked transaction metric for -20 shard")
	require.GreaterOrEqual(t, chunkedCounts["TestVStream.-20.PRIMARY"], int64(1), "Should have at least one chunked transaction")
}

func TestVStreamMulti(t *testing.T) {
	ctx := t.Context()
	cell := "aa"
	ks := "TestVStream"
	_ = createSandbox(ks)
	hc := discovery.NewFakeHealthCheck(nil)
	st := getSandboxTopo(ctx, cell, ks, []string{"-20", "20-40"})
	vsm := newTestVStreamManager(ctx, hc, st, "aa")
	sbc0 := hc.AddTestTablet(cell, "1.1.1.1", 1001, ks, "-20", topodatapb.TabletType_PRIMARY, true, 1, nil)
	addTabletToSandboxTopo(t, ctx, st, ks, "-20", sbc0.Tablet())
	sbc1 := hc.AddTestTablet(cell, "1.1.1.1", 1002, ks, "20-40", topodatapb.TabletType_PRIMARY, true, 1, nil)
	addTabletToSandboxTopo(t, ctx, st, ks, "20-40", sbc1.Tablet())

	send0 := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "gtid01"},
		{Type: binlogdatapb.VEventType_COMMIT},
	}
	sbc0.AddVStreamEvents(send0, nil)

	send1 := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "gtid02"},
		{Type: binlogdatapb.VEventType_COMMIT},
	}
	sbc1.AddVStreamEvents(send1, nil)

	vgtid := &binlogdatapb.VGtid{
		ShardGtids: []*binlogdatapb.ShardGtid{{
			Keyspace: ks,
			Shard:    "-20",
			Gtid:     "pos",
		}, {
			Keyspace: ks,
			Shard:    "20-40",
			Gtid:     "pos",
		}},
	}

	vstreamCtx, vstreamCancel := context.WithCancel(ctx)
	defer vstreamCancel()

	receivedEvents := make([]*binlogdatapb.VEvent, 0)
	err := vsm.VStream(vstreamCtx, topodatapb.TabletType_PRIMARY, vgtid, nil, &vtgatepb.VStreamFlags{}, func(events []*binlogdatapb.VEvent) error {
		receivedEvents = append(receivedEvents, events...)

		if len(receivedEvents) == 4 {
			// Stop streaming after receiving both expected responses.
			vstreamCancel()
		}

		return nil
	})

	require.Error(t, err)
	require.ErrorIs(t, vterrors.UnwrapAll(err), context.Canceled)

	require.Len(t, receivedEvents, 4)

	var got *binlogdatapb.VGtid
	for _, ev := range receivedEvents {
		if ev.Type == binlogdatapb.VEventType_VGTID {
			got = ev.Vgtid
		}
	}

	want := &binlogdatapb.VGtid{
		ShardGtids: []*binlogdatapb.ShardGtid{{
			Keyspace: ks,
			Shard:    "-20",
			Gtid:     "gtid01",
		}, {
			Keyspace: ks,
			Shard:    "20-40",
			Gtid:     "gtid02",
		}},
	}

	require.ElementsMatch(t, got.ShardGtids, want.ShardGtids)
}

func TestVStreamsMetrics(t *testing.T) {
	ctx := t.Context()
	// Use a unique cell to avoid parallel tests interfering with each other's metrics
	cell := "ab"
	ks := "TestVStream"
	_ = createSandbox(ks)
	hc := discovery.NewFakeHealthCheck(nil)
	st := getSandboxTopo(ctx, cell, ks, []string{"-20", "20-40"})
	vsm := newTestVStreamManager(ctx, hc, st, cell)
	vsm.vstreamsCreated.ResetAll()
	vsm.vstreamsCount.ResetAll()
	vsm.vstreamsEventsStreamed.ResetAll()
	vsm.vstreamsEndedWithErrors.ResetAll()
	sbc0 := hc.AddTestTablet(cell, "1.1.1.1", 1001, ks, "-20", topodatapb.TabletType_PRIMARY, true, 1, nil)
	addTabletToSandboxTopo(t, ctx, st, ks, "-20", sbc0.Tablet())
	sbc1 := hc.AddTestTablet(cell, "1.1.1.2", 1002, ks, "20-40", topodatapb.TabletType_PRIMARY, true, 1, nil)
	addTabletToSandboxTopo(t, ctx, st, ks, "20-40", sbc1.Tablet())

	send0 := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "gtid01"},
		{Type: binlogdatapb.VEventType_COMMIT, Timestamp: 10, CurrentTime: 15 * 1e9},
	}
	sbc0.AddVStreamEvents(send0, nil)

	send1 := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "gtid02"},
		{Type: binlogdatapb.VEventType_COMMIT, Timestamp: 10, CurrentTime: 17 * 1e9},
	}
	sbc1.AddVStreamEvents(send1, nil)

	vgtid := &binlogdatapb.VGtid{
		ShardGtids: []*binlogdatapb.ShardGtid{{
			Keyspace: ks,
			Shard:    "-20",
			Gtid:     "pos",
		}, {
			Keyspace: ks,
			Shard:    "20-40",
			Gtid:     "pos",
		}},
	}

	expectedLabels1 := "TestVStream.-20.PRIMARY"
	expectedLabels2 := "TestVStream.20-40.PRIMARY"

	vstreamCtx, vstreamCancel := context.WithCancel(ctx)
	defer vstreamCancel()

	receivedResponses := make([]*binlogdatapb.VStreamResponse, 0)
	vstreamErr := make(chan error, 1)
	go func() {
		vstreamErr <- vsm.VStream(vstreamCtx, topodatapb.TabletType_PRIMARY, vgtid, nil, &vtgatepb.VStreamFlags{}, func(events []*binlogdatapb.VEvent) error {
			receivedResponses = append(receivedResponses, &binlogdatapb.VStreamResponse{Events: events})
			return nil
		})
	}()

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		lag := vsm.vstreamsLag.Counts()
		assert.Equal(c, int64(5), lag[expectedLabels1], "Shard -20 should have lag of 5 while streaming")
		assert.Equal(c, int64(7), lag[expectedLabels2], "Shard 20-40 should have lag of 7 while streaming")
	}, 10*time.Second, 10*time.Millisecond)
	vstreamCancel()
	err := <-vstreamErr

	require.Error(t, err)
	require.ErrorIs(t, vterrors.UnwrapAll(err), context.Canceled)
	require.Len(t, receivedResponses, 2)

	counts := vsm.vstreamsCount.Counts()
	require.Contains(t, counts, expectedLabels1, "Should have count for shard -20")
	require.Contains(t, counts, expectedLabels2, "Should have count for shard 20-40")
	require.Equal(t, int64(0), counts[expectedLabels1], "Shard -20 should have 0 active streams after completion")
	require.Equal(t, int64(0), counts[expectedLabels2], "Shard 20-40 should have 0 active streams after completion")

	created := vsm.vstreamsCreated.Counts()
	require.Contains(t, created, expectedLabels1, "Should have created count for shard -20")
	require.Contains(t, created, expectedLabels2, "Should have created count for shard 20-40")
	require.Equal(t, int64(1), created[expectedLabels1], "Shard -20 should have created 1 stream")
	require.Equal(t, int64(1), created[expectedLabels2], "Shard 20-40 should have created 1 stream")

	lag := vsm.vstreamsLag.Counts()
	require.NotContains(t, lag, expectedLabels1, "Shard -20 should stop reporting lag once its stream ends")
	require.NotContains(t, lag, expectedLabels2, "Shard 20-40 should stop reporting lag once its stream ends")

	streamed := vsm.vstreamsEventsStreamed.Counts()
	require.Contains(t, streamed, expectedLabels1, "Should have events streamed for shard -20")
	require.Contains(t, streamed, expectedLabels2, "Should have events streamed for shard 20-40")
	require.Equal(t, int64(2), streamed[expectedLabels1], "Shard -20 should have streamed 2 events")
	require.Equal(t, int64(2), streamed[expectedLabels2], "Shard 20-40 should have streamed 2 events")

	errors := vsm.vstreamsEndedWithErrors.Counts()
	require.Contains(t, errors, expectedLabels1, "Should have error count for shard -20")
	require.Contains(t, errors, expectedLabels2, "Should have error count for shard 20-40")
	require.Equal(t, int64(0), errors[expectedLabels1], "Shard -20 should have 0 errors")
	require.Equal(t, int64(0), errors[expectedLabels2], "Shard 20-40 should have 0 errors")
}

func TestVStreamsLagIsNotReportedForStreamsThatOnlySawCopyEvents(t *testing.T) {
	ctx := t.Context()
	cell := "ah"
	ks := "TestVStream"
	_ = createSandbox(ks)
	hc := discovery.NewFakeHealthCheck(nil)
	st := getSandboxTopo(ctx, cell, ks, []string{"-20"})
	vsm := newTestVStreamManager(ctx, hc, st, cell)
	vsm.vstreamsEventsStreamed.ResetAll()
	sbc := hc.AddTestTablet(cell, "1.1.1.1", 1001, ks, "-20", topodatapb.TabletType_PRIMARY, true, 1, nil)
	addTabletToSandboxTopo(t, ctx, st, ks, "-20", sbc.Tablet())
	sbc.AddVStreamEvents([]*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_BEGIN},
		{Type: binlogdatapb.VEventType_FIELD, FieldEvent: &binlogdatapb.FieldEvent{TableName: "t1"}},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{TableName: "t1"}},
		{Type: binlogdatapb.VEventType_COMMIT},
	}, nil)

	vstreamCtx, vstreamCancel := context.WithCancel(ctx)
	t.Cleanup(vstreamCancel)
	vgtid := &binlogdatapb.VGtid{ShardGtids: []*binlogdatapb.ShardGtid{{Keyspace: ks, Shard: "-20", Gtid: "pos"}}}
	go func() {
		_ = vsm.VStream(vstreamCtx, topodatapb.TabletType_PRIMARY, vgtid, nil, &vtgatepb.VStreamFlags{}, func(events []*binlogdatapb.VEvent) error {
			return nil
		})
	}()

	labels := "TestVStream.-20.PRIMARY"
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Equal(c, int64(4), vsm.vstreamsEventsStreamed.Counts()[labels])
	}, 30*time.Second, 10*time.Millisecond)
	assert.NotContains(t, vsm.vstreamsLag.Counts(), labels)
}

func TestVStreamsMetricsCallerIDLabel(t *testing.T) {
	// Each case uses its own cell because the exporter reuses metrics by name
	// per cell, and the two cases register them with different label counts.
	testCases := []struct {
		name                string
		cell                string
		includeCaller       bool
		expectedLagByLabels map[string]int64
	}{
		{
			name:          "caller label enabled reports each caller separately",
			cell:          "ad",
			includeCaller: true,
			expectedLagByLabels: map[string]int64{
				"TestVStream.-20.PRIMARY.app1": 5,
				"TestVStream.-20.PRIMARY.app2": 9,
			},
		},
		{
			name:          "caller label disabled keeps shard labels",
			cell:          "ae",
			includeCaller: false,
			expectedLagByLabels: map[string]int64{
				"TestVStream.-20.PRIMARY": 9,
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			originalIncludeCaller := vstreamMetricsIncludeCaller
			vstreamMetricsIncludeCaller = tc.includeCaller
			t.Cleanup(func() { vstreamMetricsIncludeCaller = originalIncludeCaller })

			ctx := t.Context()
			ks := "TestVStream"
			_ = createSandbox(ks)
			hc := discovery.NewFakeHealthCheck(nil)
			st := getSandboxTopo(ctx, tc.cell, ks, []string{"-20"})
			vsm := newTestVStreamManager(ctx, hc, st, tc.cell)
			vsm.vstreamsEventsStreamed.ResetAll()
			sbc := hc.AddTestTablet(tc.cell, "1.1.1.1", 1001, ks, "-20", topodatapb.TabletType_PRIMARY, true, 1, nil)
			addTabletToSandboxTopo(t, ctx, st, ks, "-20", sbc.Tablet())

			vstreamCtx, vstreamCancel := context.WithCancel(ctx)
			t.Cleanup(vstreamCancel)
			eventsPerStream := int64(2)
			streamsStarted := int64(0)
			startCallerStream := func(principal string, lagSeconds int64) {
				sbc.AddVStreamEvents([]*binlogdatapb.VEvent{
					{Type: binlogdatapb.VEventType_GTID, Gtid: "gtid01"},
					{Type: binlogdatapb.VEventType_COMMIT, Timestamp: 10, CurrentTime: (10 + lagSeconds) * 1e9},
				}, nil)
				callerCtx := callerid.NewContext(vstreamCtx, callerid.NewEffectiveCallerID(principal, "pod-1", ""), nil)
				vgtid := &binlogdatapb.VGtid{ShardGtids: []*binlogdatapb.ShardGtid{{Keyspace: ks, Shard: "-20", Gtid: "pos"}}}
				go func() {
					_ = vsm.VStream(callerCtx, topodatapb.TabletType_PRIMARY, vgtid, nil, &vtgatepb.VStreamFlags{}, func(events []*binlogdatapb.VEvent) error {
						return nil
					})
				}()
				streamsStarted++
				require.EventuallyWithT(t, func(c *assert.CollectT) {
					eventsStreamed := int64(0)
					for _, count := range vsm.vstreamsEventsStreamed.Counts() {
						eventsStreamed += count
					}
					assert.Equal(c, streamsStarted*eventsPerStream, eventsStreamed)
				}, 30*time.Second, 10*time.Millisecond)
			}
			startCallerStream("app2", 9)
			startCallerStream("app1", 5)

			assert.Equal(t, tc.expectedLagByLabels, vsm.vstreamsLag.Counts())
			assert.ElementsMatch(t, slices.Collect(maps.Keys(tc.expectedLagByLabels)), slices.Collect(maps.Keys(vsm.vstreamsCreated.Counts())))
		})
	}
}

func TestVStreamLagTrackerReportsMaxLagOfLiveStreams(t *testing.T) {
	tracker := newVStreamLagTracker(nil)
	shardLabels := []string{"ks", "-80", "PRIMARY"}
	otherShardLabels := []string{"ks", "80-", "PRIMARY"}

	caughtUpLag, endCaughtUpStream := tracker.register(shardLabels)
	behindLag, endBehindStream := tracker.register(shardLabels)
	otherShardLag, endOtherShardStream := tracker.register(otherShardLabels)
	caughtUpLag.Store(1)
	behindLag.Store(120)
	otherShardLag.Store(3)
	assert.Equal(t, map[string]int64{"ks.-80.PRIMARY": 120, "ks.80-.PRIMARY": 3}, tracker.maxLagByLabel())

	endBehindStream()
	assert.Equal(t, map[string]int64{"ks.-80.PRIMARY": 1, "ks.80-.PRIMARY": 3}, tracker.maxLagByLabel())

	endCaughtUpStream()
	endOtherShardStream()
	assert.Empty(t, tracker.maxLagByLabel())
}

func TestVStreamLagTrackerSkipsStreamsWithoutLag(t *testing.T) {
	tracker := newVStreamLagTracker(nil)
	shardLabels := []string{"ks", "-80", "PRIMARY"}

	firstLag, endFirstStream := tracker.register(shardLabels)
	defer endFirstStream()
	assert.Empty(t, tracker.maxLagByLabel())

	_, endReconnectedStream := tracker.register(shardLabels)
	defer endReconnectedStream()
	firstLag.Store(-2)
	assert.Equal(t, map[string]int64{"ks.-80.PRIMARY": -2}, tracker.maxLagByLabel())
}

func TestVStreamsLagKeepsLiveStreamsWhenAnotherManagerIsCreatedForTheCell(t *testing.T) {
	ctx := t.Context()
	cell := "ag"
	ks := "TestVStream"
	_ = createSandbox(ks)
	hc := discovery.NewFakeHealthCheck(nil)
	st := getSandboxTopo(ctx, cell, ks, []string{"-20"})

	liveStreamManager := newTestVStreamManager(ctx, hc, st, cell)
	lag, endStream := liveStreamManager.vstreamsLagTracker.register([]string{ks, "-20", "PRIMARY"})
	t.Cleanup(endStream)
	lag.Store(7)

	_ = newTestVStreamManager(ctx, hc, st, cell)

	exportedLag := expvar.Get("VStreamsLag").(*stats.GaugesFuncWithMultiLabels).Counts()
	assert.Equal(t, int64(7), exportedLag[cell+"."+ks+".-20.PRIMARY"])
}

func TestVStreamLagTrackerReportsMaxLagAcrossCombinedDimensions(t *testing.T) {
	tracker := newVStreamLagTracker([]bool{false, true, false})
	lowLag, endLowLagStream := tracker.register([]string{"ks", "-80", "PRIMARY"})
	defer endLowLagStream()
	highLag, endHighLagStream := tracker.register([]string{"ks", "80-", "PRIMARY"})
	defer endHighLagStream()
	lowLag.Store(3)
	highLag.Store(8)

	assert.Equal(t, map[string]int64{"ks.all.PRIMARY": 8}, tracker.maxLagByLabel())
}

func TestVStreamLagTrackerEscapesDotsInLabels(t *testing.T) {
	tracker := newVStreamLagTracker(nil)
	lag, endStream := tracker.register([]string{"my.ks", "-", "REPLICA"})
	defer endStream()
	lag.Store(4)

	assert.Equal(t, map[string]int64{"my_ks.-.REPLICA": 4}, tracker.maxLagByLabel())
}

func TestVStreamsMetricsErrors(t *testing.T) {
	ctx := t.Context()

	// Use a unique cell to avoid parallel tests interfering with each other's metrics
	cell := "ac"
	ks := "TestVStream"
	_ = createSandbox(ks)
	hc := discovery.NewFakeHealthCheck(nil)
	st := getSandboxTopo(ctx, cell, ks, []string{"-20", "20-40"})
	vsm := newTestVStreamManager(ctx, hc, st, cell)
	vsm.vstreamsCreated.ResetAll()
	vsm.vstreamsCount.ResetAll()
	vsm.vstreamsEventsStreamed.ResetAll()
	vsm.vstreamsEndedWithErrors.ResetAll()
	sbc0 := hc.AddTestTablet(cell, "1.1.1.1", 1001, ks, "-20", topodatapb.TabletType_PRIMARY, true, 1, nil)
	addTabletToSandboxTopo(t, ctx, st, ks, "-20", sbc0.Tablet())
	sbc1 := hc.AddTestTablet(cell, "1.1.1.2", 1002, ks, "20-40", topodatapb.TabletType_PRIMARY, true, 1, nil)
	addTabletToSandboxTopo(t, ctx, st, ks, "20-40", sbc1.Tablet())

	const wantErr = "Invalid arg message"
	sbc0.AddVStreamEvents(nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, wantErr))

	expectedEvents := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "gtid02"},
		{Type: binlogdatapb.VEventType_COMMIT, Timestamp: 10, CurrentTime: 17 * 1e9},
	}
	sbc1.AddVStreamEvents(expectedEvents, nil)

	vgtid := &binlogdatapb.VGtid{
		ShardGtids: []*binlogdatapb.ShardGtid{{
			Keyspace: ks,
			Shard:    "-20",
			Gtid:     "pos",
		}, {
			Keyspace: ks,
			Shard:    "20-40",
			Gtid:     "pos",
		}},
	}

	vstreamCtx, vstreamCancel := context.WithCancel(ctx)
	defer vstreamCancel()

	results := make([]*binlogdatapb.VStreamResponse, 0)
	err := vsm.VStream(vstreamCtx, topodatapb.TabletType_PRIMARY, vgtid, nil, &vtgatepb.VStreamFlags{}, func(events []*binlogdatapb.VEvent) error {
		results = append(results, &binlogdatapb.VStreamResponse{Events: events})

		if len(results) == 2 {
			// We should never actually see 2 responses come in
			vstreamCancel()
		}

		return nil
	})

	require.Error(t, err)
	require.ErrorContains(t, err, wantErr)

	// Because there's essentially a race condition between the two streams,
	// we may get 0 or 1 results, depending on whether the error from
	// sbc0 or the events from sbc1 come first.
	require.LessOrEqual(t, len(results), 1)
	if len(results) == 1 {
		require.Len(t, results[0].Events, 2)
	}

	// When we verify the metrics, we should see that the -20 stream had an error,
	// while the 20-40 stream might have one too (if the error from -20 came first),
	// or might not (if the events from 20-40 came first).
	// So we only verify the -20 metrics exactly, while the 20-40 metrics are
	// verified to be at least 0 or 1 as appropriate.

	errorCounts := vsm.vstreamsEndedWithErrors.Counts()
	require.Contains(t, errorCounts, "TestVStream.-20.PRIMARY")
	require.Contains(t, errorCounts, "TestVStream.20-40.PRIMARY")

	require.Equal(t, int64(1), errorCounts["TestVStream.-20.PRIMARY"])
	require.LessOrEqual(t, errorCounts["TestVStream.20-40.PRIMARY"], int64(1))
}

func TestVStreamErrorInCallback(t *testing.T) {
	ctx := t.Context()

	// Use a unique cell to avoid parallel tests interfering with each other's metrics
	cell := "ac"
	ks := "TestVStream"
	_ = createSandbox(ks)
	hc := discovery.NewFakeHealthCheck(nil)
	st := getSandboxTopo(ctx, cell, ks, []string{"-20", "20-40"})
	vsm := newTestVStreamManager(ctx, hc, st, cell)
	vsm.vstreamsCreated.ResetAll()
	vsm.vstreamsCount.ResetAll()
	vsm.vstreamsEventsStreamed.ResetAll()
	vsm.vstreamsEndedWithErrors.ResetAll()
	sbc0 := hc.AddTestTablet(cell, "1.1.1.1", 1001, ks, "-20", topodatapb.TabletType_PRIMARY, true, 1, nil)
	addTabletToSandboxTopo(t, ctx, st, ks, "-20", sbc0.Tablet())
	sbc1 := hc.AddTestTablet(cell, "1.1.1.2", 1002, ks, "20-40", topodatapb.TabletType_PRIMARY, true, 1, nil)
	addTabletToSandboxTopo(t, ctx, st, ks, "20-40", sbc1.Tablet())

	send1 := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "gtid01"},
		{Type: binlogdatapb.VEventType_COMMIT, Timestamp: 10, CurrentTime: 15 * 1e9},
	}
	sbc0.AddVStreamEvents(send1, nil)

	send2 := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "gtid02"},
		{Type: binlogdatapb.VEventType_COMMIT, Timestamp: 10, CurrentTime: 17 * 1e9},
	}
	sbc1.AddVStreamEvents(send2, nil)

	vgtid := &binlogdatapb.VGtid{
		ShardGtids: []*binlogdatapb.ShardGtid{{
			Keyspace: ks,
			Shard:    "-20",
			Gtid:     "pos",
		}, {
			Keyspace: ks,
			Shard:    "20-40",
			Gtid:     "pos",
		}},
	}

	expectedError := errors.New("callback error")

	err := vsm.VStream(ctx, topodatapb.TabletType_PRIMARY, vgtid, nil, &vtgatepb.VStreamFlags{}, func(events []*binlogdatapb.VEvent) error {
		return expectedError
	})

	require.Error(t, err)
	require.ErrorIs(t, vterrors.UnwrapAll(err), expectedError)
}

func TestVStreamRetriableErrors(t *testing.T) {
	type testCase struct {
		name         string
		code         vtrpcpb.Code
		msg          string
		shouldRetry  bool
		ignoreTablet bool
	}

	tcases := []testCase{
		{
			name:         "failed precondition",
			code:         vtrpcpb.Code_FAILED_PRECONDITION,
			msg:          "",
			shouldRetry:  true,
			ignoreTablet: false,
		},
		{
			name:         "gtid mismatch",
			code:         vtrpcpb.Code_INVALID_ARGUMENT,
			msg:          vterrors.GTIDSetMismatch + " aa",
			shouldRetry:  true,
			ignoreTablet: true,
		},
		{
			name:         "unavailable",
			code:         vtrpcpb.Code_UNAVAILABLE,
			msg:          "",
			shouldRetry:  true,
			ignoreTablet: false,
		},
		{
			name:         "invalid argument",
			code:         vtrpcpb.Code_INVALID_ARGUMENT,
			msg:          "final error",
			shouldRetry:  false,
			ignoreTablet: false,
		},
		{
			name:         "query interrupted",
			code:         vtrpcpb.Code_UNKNOWN,
			msg:          "vttablet: rpc error: code = Unknown desc = Query execution was interrupted, maximum statement execution time exceeded (errno 3024) (sqlstate HY000)",
			shouldRetry:  true,
			ignoreTablet: false,
		},
		{
			name:         "binary log purged",
			code:         vtrpcpb.Code_UNKNOWN,
			msg:          "vttablet: rpc error: code = Unknown desc = stream (at source tablet) error @ (including the GTID we failed to process) 013c5ddc-dd89-11ed-b3a1-125a006436b9:1-305627274,fe50e15a-0213-11ee-bfbe-0a048e8090b5:1-340389717: Cannot replicate because the source purged required binary logs. Replicate the missing transactions from elsewhere, or provision a new replica from backup. Consider increasing the source's binary log expiration period. The GTID sets and the missing purged transactions are too long to print in this message. For more information, please see the source's error log or the manual for GTID_SUBTRACT (errno 1236) (sqlstate HY000)",
			shouldRetry:  true,
			ignoreTablet: true,
		},
		{
			name:         "source purged required gtids",
			code:         vtrpcpb.Code_UNKNOWN,
			msg:          "vttablet: rpc error: code = Unknown desc = Cannot replicate because the source purged required binary logs. Replicate the missing transactions from elsewhere, or provision a new replica from backup. Consider increasing the source's binary log expiration period. Missing transactions are: 013c5ddc-dd89-11ed-b3a1-125a006436b9:305627275-305627280 (errno 1789) (sqlstate HY000)",
			shouldRetry:  true,
			ignoreTablet: true,
		},
		{
			name:         "non-ephemeral sql error",
			code:         vtrpcpb.Code_UNKNOWN,
			msg:          "vttablet: rpc error: code = Unknown desc = Duplicate entry '1' for key 'PRIMARY' (errno 1062) (sqlstate 23000)",
			shouldRetry:  false,
			ignoreTablet: false,
		},
	}

	commit := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_COMMIT},
	}

	for _, tcase := range tcases {
		t.Run(tcase.name, func(t *testing.T) {
			ctx := t.Context()

			// aa will be the local cell for this test, but that tablet will have a vstream error.
			cells := []string{"aa", "ab"}

			ks := "TestVStream"
			_ = createSandbox(ks)
			hc := discovery.NewFakeHealthCheck(nil)

			st := getSandboxTopoMultiCell(ctx, cells, ks, []string{"-20"})

			sbc0 := hc.AddTestTablet(cells[0], "1.1.1.1", 1001, ks, "-20", topodatapb.TabletType_REPLICA, true, 1, nil)
			sbc1 := hc.AddTestTablet(cells[1], "1.1.1.1", 1002, ks, "-20", topodatapb.TabletType_REPLICA, true, 1, nil)

			addTabletToSandboxTopo(t, ctx, st, ks, "-20", sbc0.Tablet())
			addTabletToSandboxTopo(t, ctx, st, ks, "-20", sbc1.Tablet())

			vsm := newTestVStreamManager(ctx, hc, st, cells[0])

			// Always have the local cell tablet error so it's ignored on retry and we pick the other one
			// if the error requires ignoring the tablet on retry.
			sbc0.AddVStreamEvents(nil, vterrors.New(tcase.code, tcase.msg))

			if tcase.ignoreTablet {
				sbc1.AddVStreamEvents(commit, nil)
			} else {
				sbc0.AddVStreamEvents(commit, nil)
			}

			vgtid := &binlogdatapb.VGtid{
				ShardGtids: []*binlogdatapb.ShardGtid{{
					Keyspace: ks,
					Shard:    "-20",
					Gtid:     "pos",
				}},
			}

			vstreamCtx, vstreamCancel := context.WithCancel(ctx)
			defer vstreamCancel()

			err := vsm.VStream(vstreamCtx, topodatapb.TabletType_REPLICA, vgtid, nil, &vtgatepb.VStreamFlags{Cells: strings.Join(cells, ",")}, func(events []*binlogdatapb.VEvent) error {
				defer vstreamCancel()

				require.Len(t, events, 1)
				require.Equal(t, commit, events)

				return nil
			})

			if tcase.shouldRetry {
				// Expect a cancel error because the stream was retried and our callback
				// was called.
				require.Error(t, err)
				require.ErrorIs(t, vterrors.UnwrapAll(err), context.Canceled)
			} else {
				// Expect the original error because no retry was done.
				require.Error(t, err)
				require.ErrorContains(t, err, tcase.msg)
			}
		})
	}
}

func TestVStreamShouldNotSendSourceHeartbeats(t *testing.T) {
	ctx := t.Context()
	cell := "aa"
	ks := "TestVStream"
	_ = createSandbox(ks)
	hc := discovery.NewFakeHealthCheck(nil)
	st := getSandboxTopo(ctx, cell, ks, []string{"-20"})
	vsm := newTestVStreamManager(ctx, hc, st, cell)
	sbc0 := hc.AddTestTablet(cell, "1.1.1.1", 1001, ks, "-20", topodatapb.TabletType_PRIMARY, true, 1, nil)
	addTabletToSandboxTopo(t, ctx, st, ks, "-20", sbc0.Tablet())

	send0 := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_HEARTBEAT},
	}
	sbc0.AddVStreamEvents(send0, nil)

	send1 := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_HEARTBEAT},
		{Type: binlogdatapb.VEventType_GTID, Gtid: "gtid01"},
		{Type: binlogdatapb.VEventType_FIELD, FieldEvent: &binlogdatapb.FieldEvent{TableName: "f0"}},
		{Type: binlogdatapb.VEventType_HEARTBEAT},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{TableName: "t0"}},
		{Type: binlogdatapb.VEventType_COMMIT},
	}
	want := &binlogdatapb.VStreamResponse{Events: []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_VGTID, Vgtid: &binlogdatapb.VGtid{
			ShardGtids: []*binlogdatapb.ShardGtid{{
				Keyspace: ks,
				Shard:    "-20",
				Gtid:     "gtid01",
			}},
		}},
		{Type: binlogdatapb.VEventType_FIELD, FieldEvent: &binlogdatapb.FieldEvent{TableName: "TestVStream.f0"}},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{TableName: "TestVStream.t0"}},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}
	sbc0.AddVStreamEvents(send1, nil)

	vgtid := &binlogdatapb.VGtid{
		ShardGtids: []*binlogdatapb.ShardGtid{{
			Keyspace: ks,
			Shard:    "-20",
			Gtid:     "pos",
		}},
	}

	vstreamCtx, vstreamCancel := context.WithCancel(ctx)
	defer vstreamCancel()

	receivedResponses := make([]*binlogdatapb.VStreamResponse, 0)
	err := vsm.VStream(vstreamCtx, topodatapb.TabletType_PRIMARY, vgtid, nil, &vtgatepb.VStreamFlags{}, func(events []*binlogdatapb.VEvent) error {
		receivedResponses = append(receivedResponses, &binlogdatapb.VStreamResponse{Events: events})

		if len(receivedResponses) == 1 {
			// Stop streaming after receiving the expected response.
			vstreamCancel()
		}
		return nil
	})

	require.Error(t, err)
	require.ErrorIs(t, vterrors.UnwrapAll(err), context.Canceled)

	require.Len(t, receivedResponses, 1)
	require.EqualExportedValues(t, want, receivedResponses[0])
}

func TestVStreamJournalOneToMany(t *testing.T) {
	logs := logtest.Capture(t, slog.LevelInfo)
	ctx := t.Context()
	cell := "aa"
	ks := "TestVStream"
	_ = createSandbox(ks)
	hc := discovery.NewFakeHealthCheck(nil)
	st := getSandboxTopo(ctx, cell, ks, []string{"-20", "-10", "10-20"})
	vsm := newTestVStreamManager(ctx, hc, st, "aa")
	sbc0 := hc.AddTestTablet(cell, "1.1.1.1", 1001, ks, "-20", topodatapb.TabletType_PRIMARY, true, 1, nil)
	addTabletToSandboxTopo(t, ctx, st, ks, "-20", sbc0.Tablet())
	sbc1 := hc.AddTestTablet(cell, "1.1.1.1", 1002, ks, "-10", topodatapb.TabletType_PRIMARY, true, 1, nil)
	addTabletToSandboxTopo(t, ctx, st, ks, "-10", sbc1.Tablet())
	sbc2 := hc.AddTestTablet(cell, "1.1.1.1", 1003, ks, "10-20", topodatapb.TabletType_PRIMARY, true, 1, nil)
	addTabletToSandboxTopo(t, ctx, st, ks, "10-20", sbc2.Tablet())

	send1 := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "gtid01"},
		{Type: binlogdatapb.VEventType_FIELD, FieldEvent: &binlogdatapb.FieldEvent{TableName: "f0"}},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{TableName: "t0"}},
		{Type: binlogdatapb.VEventType_COMMIT},
	}
	// The copy phase's primary key values, which are logged under last_pk
	// rather than with the journal's shard GTIDs.
	tablePKs := []*binlogdatapb.TableLastPK{{
		TableName: "t0",
		Lastpk:    sqltypes.ResultToProto3(sqltypes.MakeTestResult(sqltypes.MakeTestFields("id", "varchar"), "journal-sentinel")),
	}}
	want1 := &binlogdatapb.VStreamResponse{Events: []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_VGTID, Vgtid: &binlogdatapb.VGtid{
			ShardGtids: []*binlogdatapb.ShardGtid{{
				Keyspace: ks,
				Shard:    "-20",
				Gtid:     "gtid01",
				TablePKs: tablePKs,
			}},
		}},
		{Type: binlogdatapb.VEventType_FIELD, FieldEvent: &binlogdatapb.FieldEvent{TableName: "TestVStream.f0"}},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{TableName: "TestVStream.t0"}},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}
	sbc0.AddVStreamEvents(send1, nil)

	send2 := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_JOURNAL, Journal: &binlogdatapb.Journal{
			Id:            1,
			MigrationType: binlogdatapb.MigrationType_SHARDS,
			ShardGtids: []*binlogdatapb.ShardGtid{{
				Keyspace: ks,
				Shard:    "-10",
				Gtid:     "pos10",
			}, {
				Keyspace: ks,
				Shard:    "10-20",
				Gtid:     "pos1020",
			}},
			Participants: []*binlogdatapb.KeyspaceShard{{
				Keyspace: ks,
				Shard:    "-20",
			}},
		}},
		{Type: binlogdatapb.VEventType_GTID, Gtid: "gtid02"},
		{Type: binlogdatapb.VEventType_COMMIT},
	}
	sbc0.AddVStreamEvents(send2, nil)

	send3 := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "gtid03"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{TableName: "t3"}},
		{Type: binlogdatapb.VEventType_COMMIT},
	}
	sbc1.ExpectVStreamStartPos("pos10")
	sbc1.AddVStreamEvents(send3, nil)

	send4 := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "gtid04"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{TableName: "t4"}},
		{Type: binlogdatapb.VEventType_COMMIT},
	}
	sbc2.ExpectVStreamStartPos("pos1020")
	sbc2.AddVStreamEvents(send4, nil)

	vgtid := &binlogdatapb.VGtid{
		ShardGtids: []*binlogdatapb.ShardGtid{{
			Keyspace: ks,
			Shard:    "-20",
			Gtid:     "pos",
			TablePKs: tablePKs,
		}},
	}

	vstreamCtx, vstreamCancel := context.WithCancel(ctx)
	t.Cleanup(vstreamCancel)

	receivedEvents := make([]*binlogdatapb.VStreamResponse, 0)
	err := vsm.VStream(vstreamCtx, topodatapb.TabletType_PRIMARY, vgtid, nil, &vtgatepb.VStreamFlags{}, func(events []*binlogdatapb.VEvent) error {
		receivedEvents = append(receivedEvents, &binlogdatapb.VStreamResponse{Events: events})

		if len(receivedEvents) == 3 {
			// Stop streaming after receiving all expected responses.
			vstreamCancel()
		}

		return nil
	})

	require.Error(t, err)
	require.ErrorIs(t, vterrors.UnwrapAll(err), context.Canceled)

	require.Len(t, receivedEvents, 3)

	// First event should be the first transaction from the first shard.
	require.EqualExportedValues(t, want1, receivedEvents[0])

	// The second and third events can come in any order.
	// So instead of comparing them directly, we simply verify that the GTID
	// after the last event is the expected combined GTID.

	require.EqualExportedValues(t, &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_VGTID,
		Vgtid: &binlogdatapb.VGtid{
			ShardGtids: []*binlogdatapb.ShardGtid{{
				Keyspace: ks,
				Shard:    "-10",
				Gtid:     "gtid03",
			}, {
				Keyspace: ks,
				Shard:    "10-20",
				Gtid:     "gtid04",
			}},
		},
	}, receivedEvents[2].Events[0])

	// shard_gtids is not a data key, so the copy phase's primary key values
	// must only be under last_pk.
	removing := logs.Record(t, "Removing shard gtids")
	assert.Equal(t, "INFO", removing["level"])
	assert.Contains(t, removing["shard_gtids"], `shard:"-20"`)
	assert.Contains(t, removing["shard_gtids"], `gtid:"gtid01"`)
	assert.NotContains(t, removing["shard_gtids"], "journal-sentinel")
	assert.Contains(t, removing["last_pk"], "journal-sentinel")
}

func TestVStreamsCountDropsShardStreamEndedByJournal(t *testing.T) {
	ctx := t.Context()
	// Use a unique cell to avoid parallel tests interfering with each other's metrics
	cell := "af"
	ks := "TestVStream"
	_ = createSandbox(ks)
	hc := discovery.NewFakeHealthCheck(nil)
	st := getSandboxTopo(ctx, cell, ks, []string{"-20", "-10", "10-20"})
	vsm := newTestVStreamManager(ctx, hc, st, cell)
	sbc0 := hc.AddTestTablet(cell, "1.1.1.1", 1001, ks, "-20", topodatapb.TabletType_PRIMARY, true, 1, nil)
	addTabletToSandboxTopo(t, ctx, st, ks, "-20", sbc0.Tablet())
	sbc1 := hc.AddTestTablet(cell, "1.1.1.1", 1002, ks, "-10", topodatapb.TabletType_PRIMARY, true, 1, nil)
	addTabletToSandboxTopo(t, ctx, st, ks, "-10", sbc1.Tablet())
	sbc2 := hc.AddTestTablet(cell, "1.1.1.1", 1003, ks, "10-20", topodatapb.TabletType_PRIMARY, true, 1, nil)
	addTabletToSandboxTopo(t, ctx, st, ks, "10-20", sbc2.Tablet())

	sbc0.AddVStreamEvents([]*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_JOURNAL, Journal: &binlogdatapb.Journal{
			Id:            1,
			MigrationType: binlogdatapb.MigrationType_SHARDS,
			ShardGtids: []*binlogdatapb.ShardGtid{
				{Keyspace: ks, Shard: "-10", Gtid: "pos10"},
				{Keyspace: ks, Shard: "10-20", Gtid: "pos1020"},
			},
			Participants: []*binlogdatapb.KeyspaceShard{{Keyspace: ks, Shard: "-20"}},
		}},
	}, nil)
	vgtid := &binlogdatapb.VGtid{ShardGtids: []*binlogdatapb.ShardGtid{{Keyspace: ks, Shard: "-20", Gtid: "pos"}}}

	vstreamCtx, vstreamCancel := context.WithCancel(ctx)
	t.Cleanup(vstreamCancel)
	go func() {
		_ = vsm.VStream(vstreamCtx, topodatapb.TabletType_PRIMARY, vgtid, nil, &vtgatepb.VStreamFlags{}, func(events []*binlogdatapb.VEvent) error {
			return nil
		})
	}()

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Equal(c, map[string]int64{
			"TestVStream.-20.PRIMARY":   0,
			"TestVStream.-10.PRIMARY":   1,
			"TestVStream.10-20.PRIMARY": 1,
		}, vsm.vstreamsCount.Counts())
	}, 30*time.Second, 10*time.Millisecond)
}

func TestVStreamJournalManyToOne(t *testing.T) {
	ctx := t.Context()

	// Variable names are maintained like in OneToMany, but order is different.
	ks := "TestVStream"
	cell := "aa"
	_ = createSandbox(ks)
	hc := discovery.NewFakeHealthCheck(nil)
	st := getSandboxTopo(ctx, cell, ks, []string{"-20", "-10", "10-20"})
	vsm := newTestVStreamManager(ctx, hc, st, cell)
	sbc0 := hc.AddTestTablet(cell, "1.1.1.1", 1001, ks, "-20", topodatapb.TabletType_PRIMARY, true, 1, nil)
	addTabletToSandboxTopo(t, ctx, st, ks, "-20", sbc0.Tablet())
	sbc1 := hc.AddTestTablet(cell, "1.1.1.1", 1002, ks, "-10", topodatapb.TabletType_PRIMARY, true, 1, nil)
	addTabletToSandboxTopo(t, ctx, st, ks, "-10", sbc1.Tablet())
	sbc2 := hc.AddTestTablet(cell, "1.1.1.1", 1003, ks, "10-20", topodatapb.TabletType_PRIMARY, true, 1, nil)
	addTabletToSandboxTopo(t, ctx, st, ks, "10-20", sbc2.Tablet())

	send3 := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "gtid03"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{TableName: "t3"}},
		{Type: binlogdatapb.VEventType_COMMIT},
	}
	sbc1.ExpectVStreamStartPos("pos10")
	sbc1.AddVStreamEvents(send3, nil)

	send4 := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "gtid04"},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{TableName: "t4"}},
		{Type: binlogdatapb.VEventType_COMMIT},
	}
	sbc2.ExpectVStreamStartPos("pos1020")
	sbc2.AddVStreamEvents(send4, nil)

	send2 := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_JOURNAL, Journal: &binlogdatapb.Journal{
			Id:            1,
			MigrationType: binlogdatapb.MigrationType_SHARDS,
			ShardGtids: []*binlogdatapb.ShardGtid{{
				Keyspace: ks,
				Shard:    "-20",
				Gtid:     "pos20",
			}},
			Participants: []*binlogdatapb.KeyspaceShard{{
				Keyspace: ks,
				Shard:    "-10",
			}, {
				Keyspace: ks,
				Shard:    "10-20",
			}},
		}},
		{Type: binlogdatapb.VEventType_GTID, Gtid: "gtid02"},
		{Type: binlogdatapb.VEventType_COMMIT},
	}
	// Journal event has to be sent by both shards.
	sbc1.AddVStreamEvents(send2, nil)
	sbc2.AddVStreamEvents(send2, nil)

	send1 := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "gtid01"},
		{Type: binlogdatapb.VEventType_FIELD, FieldEvent: &binlogdatapb.FieldEvent{TableName: "f0"}},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{TableName: "t0"}},
		{Type: binlogdatapb.VEventType_COMMIT},
	}
	want1 := &binlogdatapb.VStreamResponse{Events: []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_VGTID, Vgtid: &binlogdatapb.VGtid{
			ShardGtids: []*binlogdatapb.ShardGtid{{
				Keyspace: ks,
				Shard:    "-20",
				Gtid:     "gtid01",
			}},
		}},
		{Type: binlogdatapb.VEventType_FIELD, FieldEvent: &binlogdatapb.FieldEvent{TableName: "TestVStream.f0"}},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{TableName: "TestVStream.t0"}},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}
	sbc0.ExpectVStreamStartPos("pos20")
	sbc0.AddVStreamEvents(send1, nil)

	vgtid := &binlogdatapb.VGtid{
		ShardGtids: []*binlogdatapb.ShardGtid{{
			Keyspace: ks,
			Shard:    "-10",
			Gtid:     "pos10",
		}, {
			Keyspace: ks,
			Shard:    "10-20",
			Gtid:     "pos1020",
		}},
	}

	vstreamCtx, vstreamCancel := context.WithCancel(ctx)
	defer vstreamCancel()

	receivedResponses := make([]*binlogdatapb.VStreamResponse, 0)
	err := vsm.VStream(vstreamCtx, topodatapb.TabletType_PRIMARY, vgtid, nil, &vtgatepb.VStreamFlags{}, func(events []*binlogdatapb.VEvent) error {
		receivedResponses = append(receivedResponses, &binlogdatapb.VStreamResponse{Events: events})

		if len(receivedResponses) == 3 {
			// Stop streaming after receiving all expected responses.
			vstreamCancel()
		}

		return nil
	})

	require.Error(t, err)
	require.ErrorIs(t, vterrors.UnwrapAll(err), context.Canceled)

	require.Len(t, receivedResponses, 3)

	require.EqualExportedValues(t, &binlogdatapb.VEvent{
		Type: binlogdatapb.VEventType_VGTID,
		Vgtid: &binlogdatapb.VGtid{
			ShardGtids: []*binlogdatapb.ShardGtid{{
				Keyspace: ks,
				Shard:    "-10",
				Gtid:     "gtid03",
			}, {
				Keyspace: ks,
				Shard:    "10-20",
				Gtid:     "gtid04",
			}},
		},
	}, receivedResponses[1].Events[0])

	require.EqualExportedValues(t, want1, receivedResponses[2])
}

func TestVStreamStopOnReshardEndsWhenParticipantsConverge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()

		ks := "TestVStream"
		cell := "aa"
		_ = createSandbox(ks)
		hc := discovery.NewFakeHealthCheck(nil)
		st := getSandboxTopo(ctx, cell, ks, []string{"-80", "80-"})
		vsm := newTestVStreamManager(ctx, hc, st, cell)
		sbc0 := hc.AddTestTablet(cell, "1.1.1.1", 1001, ks, "-80", topodatapb.TabletType_PRIMARY, true, 1, nil)
		addTabletToSandboxTopo(t, ctx, st, ks, "-80", sbc0.Tablet())
		sbc1 := hc.AddTestTablet(cell, "1.1.1.1", 1002, ks, "80-", topodatapb.TabletType_PRIMARY, true, 1, nil)
		addTabletToSandboxTopo(t, ctx, st, ks, "80-", sbc1.Tablet())

		journal := &binlogdatapb.Journal{
			Id:            1,
			MigrationType: binlogdatapb.MigrationType_SHARDS,
			ShardGtids: []*binlogdatapb.ShardGtid{{
				Keyspace: ks,
				Shard:    "-40",
				Gtid:     "pos40",
			}, {
				Keyspace: ks,
				Shard:    "40-80",
				Gtid:     "pos4080",
			}, {
				Keyspace: ks,
				Shard:    "80-",
				Gtid:     "pos80",
			}},
			Participants: []*binlogdatapb.KeyspaceShard{{
				Keyspace: ks,
				Shard:    "-80",
			}, {
				Keyspace: ks,
				Shard:    "80-",
			}},
		}
		journalEvents := []*binlogdatapb.VEvent{
			{Type: binlogdatapb.VEventType_BEGIN},
			{Type: binlogdatapb.VEventType_JOURNAL, Journal: journal},
			{Type: binlogdatapb.VEventType_GTID, Gtid: "gtid"},
			{Type: binlogdatapb.VEventType_COMMIT},
		}
		sbc0.AddVStreamEvents(journalEvents, nil)
		sbc1.AddVStreamEvents(journalEvents, nil)

		vgtid := &binlogdatapb.VGtid{
			ShardGtids: []*binlogdatapb.ShardGtid{{
				Keyspace: ks,
				Shard:    "-80",
				Gtid:     "pos80",
			}, {
				Keyspace: ks,
				Shard:    "80-",
				Gtid:     "pos80",
			}},
		}

		var journalCount int
		err := vsm.VStream(ctx, topodatapb.TabletType_PRIMARY, vgtid, nil, &vtgatepb.VStreamFlags{StopOnReshard: true}, func(events []*binlogdatapb.VEvent) error {
			for _, ev := range events {
				if ev.Type == binlogdatapb.VEventType_JOURNAL {
					journalCount++
				}
			}
			return nil
		})

		require.NoError(t, err)
		require.Equal(t, 2, journalCount)
	})
}

func TestVStreamJournalNoMatch(t *testing.T) {
	ctx := t.Context()

	ks := "TestVStream"
	cell := "aa"
	_ = createSandbox(ks)
	hc := discovery.NewFakeHealthCheck(nil)
	st := getSandboxTopo(ctx, cell, ks, []string{"-20"})
	vsm := newTestVStreamManager(ctx, hc, st, "aa")
	sbc0 := hc.AddTestTablet("aa", "1.1.1.1", 1001, ks, "-20", topodatapb.TabletType_PRIMARY, true, 1, nil)
	addTabletToSandboxTopo(t, ctx, st, ks, "-20", sbc0.Tablet())

	send1 := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "gtid01"},
		{Type: binlogdatapb.VEventType_FIELD, FieldEvent: &binlogdatapb.FieldEvent{TableName: "f0"}},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{TableName: "t0"}},
		{Type: binlogdatapb.VEventType_COMMIT},
	}
	want1 := &binlogdatapb.VStreamResponse{Events: []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_VGTID, Vgtid: &binlogdatapb.VGtid{
			ShardGtids: []*binlogdatapb.ShardGtid{{
				Keyspace: ks,
				Shard:    "-20",
				Gtid:     "gtid01",
			}},
		}},
		{Type: binlogdatapb.VEventType_FIELD, FieldEvent: &binlogdatapb.FieldEvent{TableName: "TestVStream.f0"}},
		{Type: binlogdatapb.VEventType_ROW, RowEvent: &binlogdatapb.RowEvent{TableName: "TestVStream.t0"}},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}
	sbc0.AddVStreamEvents(send1, nil)

	tableJournal := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_JOURNAL, Journal: &binlogdatapb.Journal{
			Id:            1,
			MigrationType: binlogdatapb.MigrationType_TABLES,
		}},
		{Type: binlogdatapb.VEventType_GTID, Gtid: "jn1"},
		{Type: binlogdatapb.VEventType_COMMIT},
	}
	wantjn1 := &binlogdatapb.VStreamResponse{Events: []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_VGTID, Vgtid: &binlogdatapb.VGtid{
			ShardGtids: []*binlogdatapb.ShardGtid{{
				Keyspace: ks,
				Shard:    "-20",
				Gtid:     "jn1",
			}},
		}},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}
	sbc0.AddVStreamEvents(tableJournal, nil)

	send2 := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "gtid02"},
		{Type: binlogdatapb.VEventType_DDL},
	}
	want2 := &binlogdatapb.VStreamResponse{Events: []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_VGTID, Vgtid: &binlogdatapb.VGtid{
			ShardGtids: []*binlogdatapb.ShardGtid{{
				Keyspace: ks,
				Shard:    "-20",
				Gtid:     "gtid02",
			}},
		}},
		{Type: binlogdatapb.VEventType_DDL},
	}}
	sbc0.AddVStreamEvents(send2, nil)

	shardJournal := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_JOURNAL, Journal: &binlogdatapb.Journal{
			Id:            2,
			MigrationType: binlogdatapb.MigrationType_SHARDS,
			ShardGtids: []*binlogdatapb.ShardGtid{{
				Keyspace: ks,
				Shard:    "c0-",
				Gtid:     "posc0",
			}},
			Participants: []*binlogdatapb.KeyspaceShard{{
				Keyspace: ks,
				Shard:    "c0-e0",
			}, {
				Keyspace: ks,
				Shard:    "e0-",
			}},
		}},
		{Type: binlogdatapb.VEventType_GTID, Gtid: "jn2"},
		{Type: binlogdatapb.VEventType_COMMIT},
	}
	wantjn2 := &binlogdatapb.VStreamResponse{Events: []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_VGTID, Vgtid: &binlogdatapb.VGtid{
			ShardGtids: []*binlogdatapb.ShardGtid{{
				Keyspace: ks,
				Shard:    "-20",
				Gtid:     "jn2",
			}},
		}},
		{Type: binlogdatapb.VEventType_COMMIT},
	}}
	sbc0.AddVStreamEvents(shardJournal, nil)

	send3 := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "gtid03"},
		{Type: binlogdatapb.VEventType_DDL},
	}
	want3 := &binlogdatapb.VStreamResponse{Events: []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_VGTID, Vgtid: &binlogdatapb.VGtid{
			ShardGtids: []*binlogdatapb.ShardGtid{{
				Keyspace: ks,
				Shard:    "-20",
				Gtid:     "gtid03",
			}},
		}},
		{Type: binlogdatapb.VEventType_DDL},
	}}
	sbc0.AddVStreamEvents(send3, nil)

	vgtid := &binlogdatapb.VGtid{
		ShardGtids: []*binlogdatapb.ShardGtid{{
			Keyspace: ks,
			Shard:    "-20",
			Gtid:     "pos",
		}},
	}

	vstreamCtx, vstreamCancel := context.WithCancel(ctx)
	defer vstreamCancel()

	receivedResponses := make([]*binlogdatapb.VStreamResponse, 0)
	err := vsm.VStream(vstreamCtx, topodatapb.TabletType_PRIMARY, vgtid, nil, &vtgatepb.VStreamFlags{}, func(events []*binlogdatapb.VEvent) error {
		receivedResponses = append(receivedResponses, &binlogdatapb.VStreamResponse{Events: events})

		if len(receivedResponses) == 5 {
			// Stop streaming after receiving all expected responses.
			vstreamCancel()
		}

		return nil
	})

	require.Error(t, err)
	require.ErrorIs(t, vterrors.UnwrapAll(err), context.Canceled)

	require.Len(t, receivedResponses, 5)

	require.EqualExportedValues(t, want1, receivedResponses[0])
	require.EqualExportedValues(t, wantjn1, receivedResponses[1])
	require.EqualExportedValues(t, want2, receivedResponses[2])
	require.EqualExportedValues(t, wantjn2, receivedResponses[3])
	require.EqualExportedValues(t, want3, receivedResponses[4])
}

func TestVStreamJournalPartialMatch(t *testing.T) {
	ctx := t.Context()

	// Variable names are maintained like in OneToMany, but order is different.
	ks := "TestVStream"
	cell := "aa"
	_ = createSandbox(ks)
	hc := discovery.NewFakeHealthCheck(nil)
	st := getSandboxTopo(ctx, cell, ks, []string{"-20", "-10", "10-20"})
	vsm := newTestVStreamManager(ctx, hc, st, "aa")
	sbc1 := hc.AddTestTablet("aa", "1.1.1.1", 1002, ks, "-10", topodatapb.TabletType_PRIMARY, true, 1, nil)
	addTabletToSandboxTopo(t, ctx, st, ks, "-10", sbc1.Tablet())
	sbc2 := hc.AddTestTablet("aa", "1.1.1.1", 1003, ks, "10-20", topodatapb.TabletType_PRIMARY, true, 1, nil)
	addTabletToSandboxTopo(t, ctx, st, ks, "10-20", sbc2.Tablet())

	send := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_JOURNAL, Journal: &binlogdatapb.Journal{
			Id:            1,
			MigrationType: binlogdatapb.MigrationType_SHARDS,
			ShardGtids: []*binlogdatapb.ShardGtid{{
				Keyspace: ks,
				Shard:    "10-30",
				Gtid:     "pos1040",
			}},
			Participants: []*binlogdatapb.KeyspaceShard{{
				Keyspace: ks,
				Shard:    "10-20",
			}, {
				Keyspace: ks,
				Shard:    "20-30",
			}},
		}},
	}
	sbc2.AddVStreamEvents(send, nil)

	vgtid := &binlogdatapb.VGtid{
		ShardGtids: []*binlogdatapb.ShardGtid{{
			Keyspace: ks,
			Shard:    "-10",
			Gtid:     "pos10",
		}, {
			Keyspace: ks,
			Shard:    "10-20",
			Gtid:     "pos1020",
		}},
	}

	err := vsm.VStream(ctx, topodatapb.TabletType_PRIMARY, vgtid, nil, &vtgatepb.VStreamFlags{}, func(events []*binlogdatapb.VEvent) error {
		return fmt.Errorf("unexpected events: %v", events)
	})

	require.Error(t, err)
	require.Contains(t, err.Error(), "not all journaling participants are in the stream")

	// Try a different order (different code path)
	send = []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_JOURNAL, Journal: &binlogdatapb.Journal{
			Id:            1,
			MigrationType: binlogdatapb.MigrationType_SHARDS,
			ShardGtids: []*binlogdatapb.ShardGtid{{
				Keyspace: ks,
				Shard:    "10-30",
				Gtid:     "pos1040",
			}},
			Participants: []*binlogdatapb.KeyspaceShard{{
				Keyspace: ks,
				Shard:    "20-30",
			}, {
				Keyspace: ks,
				Shard:    "10-20",
			}},
		}},
	}
	sbc2.AddVStreamEvents(send, nil)

	err = vsm.VStream(ctx, topodatapb.TabletType_PRIMARY, vgtid, nil, &vtgatepb.VStreamFlags{}, func(events []*binlogdatapb.VEvent) error {
		return fmt.Errorf("unexpected events: %v", events)
	})

	require.Error(t, err)
	require.Contains(t, err.Error(), "not all journaling participants are in the stream")
}

func TestResolveVStreamParams(t *testing.T) {
	ctx := t.Context()

	name := "TestVStream"
	_ = createSandbox(name)
	hc := discovery.NewFakeHealthCheck(nil)
	vsm := newTestVStreamManager(ctx, hc, newSandboxForCells(ctx, []string{"aa"}), "aa")
	testcases := []struct {
		input  *binlogdatapb.VGtid
		output *binlogdatapb.VGtid
		err    string
	}{{
		input: nil,
		err:   "vgtid must have at least one value with a starting position",
	}, {
		input: &binlogdatapb.VGtid{
			ShardGtids: []*binlogdatapb.ShardGtid{{}},
		},
		err: "for an empty keyspace, the Gtid value must be 'current'",
	}, {
		input: &binlogdatapb.VGtid{
			ShardGtids: []*binlogdatapb.ShardGtid{{
				Keyspace: "TestVStream",
				Gtid:     "other",
			}},
		},
		err: "if shards are unspecified, the Gtid value must be 'current' or empty",
	}, {
		// Verify that the function maps the input missing the shard to a list of all shards in the topology.
		input: &binlogdatapb.VGtid{
			ShardGtids: []*binlogdatapb.ShardGtid{{
				Keyspace: "TestVStream",
			}},
		},
		output: &binlogdatapb.VGtid{
			ShardGtids: []*binlogdatapb.ShardGtid{{
				Keyspace: "TestVStream",
				Shard:    "-20",
			}, {
				Keyspace: "TestVStream",
				Shard:    "20-40",
			}, {
				Keyspace: "TestVStream",
				Shard:    "40-60",
			}, {
				Keyspace: "TestVStream",
				Shard:    "60-80",
			}, {
				Keyspace: "TestVStream",
				Shard:    "80-a0",
			}, {
				Keyspace: "TestVStream",
				Shard:    "a0-c0",
			}, {
				Keyspace: "TestVStream",
				Shard:    "c0-e0",
			}, {
				Keyspace: "TestVStream",
				Shard:    "e0-",
			}},
		},
	}, {
		input: &binlogdatapb.VGtid{
			ShardGtids: []*binlogdatapb.ShardGtid{{
				Keyspace: "TestVStream",
				Gtid:     "current",
			}},
		},
		output: &binlogdatapb.VGtid{
			ShardGtids: []*binlogdatapb.ShardGtid{{
				Keyspace: "TestVStream",
				Shard:    "-20",
				Gtid:     "current",
			}, {
				Keyspace: "TestVStream",
				Shard:    "20-40",
				Gtid:     "current",
			}, {
				Keyspace: "TestVStream",
				Shard:    "40-60",
				Gtid:     "current",
			}, {
				Keyspace: "TestVStream",
				Shard:    "60-80",
				Gtid:     "current",
			}, {
				Keyspace: "TestVStream",
				Shard:    "80-a0",
				Gtid:     "current",
			}, {
				Keyspace: "TestVStream",
				Shard:    "a0-c0",
				Gtid:     "current",
			}, {
				Keyspace: "TestVStream",
				Shard:    "c0-e0",
				Gtid:     "current",
			}, {
				Keyspace: "TestVStream",
				Shard:    "e0-",
				Gtid:     "current",
			}},
		},
	}, {
		input: &binlogdatapb.VGtid{
			ShardGtids: []*binlogdatapb.ShardGtid{{
				Keyspace: "TestVStream",
				Shard:    "-20",
				Gtid:     "current",
			}},
		},
		output: &binlogdatapb.VGtid{
			ShardGtids: []*binlogdatapb.ShardGtid{{
				Keyspace: "TestVStream",
				Shard:    "-20",
				Gtid:     "current",
			}},
		},
	}, {
		input: &binlogdatapb.VGtid{
			ShardGtids: []*binlogdatapb.ShardGtid{{
				Keyspace: "TestVStream",
				Shard:    "-20",
				Gtid:     "other",
			}},
		},
		output: &binlogdatapb.VGtid{
			ShardGtids: []*binlogdatapb.ShardGtid{{
				Keyspace: "TestVStream",
				Shard:    "-20",
				Gtid:     "other",
			}},
		},
	}}
	wantFilter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match: "/.*",
		}},
	}
	for _, tcase := range testcases {
		vgtid, filter, flags, err := vsm.resolveParams(t.Context(), topodatapb.TabletType_REPLICA, tcase.input, nil, nil)
		if tcase.err != "" {
			require.ErrorContainsf(t, err, tcase.err, "resolve(%v) err: %v, must contain %v", tcase.input, err, tcase.err)
			continue
		}
		require.NoError(t, err, tcase.input)
		assert.Equal(t, tcase.output, vgtid, tcase.input)
		assert.Equal(t, wantFilter, filter, tcase.input)
		require.False(t, flags.MinimizeSkew)
	}

	// Special-case: empty keyspace or keyspace containing wildcards because output is too big.
	// Verify that the function resolves input for multiple keyspaces into a list of all corresponding shards.
	// Ensure that the number of shards returned is greater than the number of shards in a single keyspace named 'TestVStream.'
	specialCases := []struct {
		input *binlogdatapb.ShardGtid
	}{
		{
			input: &binlogdatapb.ShardGtid{
				Gtid: "current",
			},
		},
		{
			input: &binlogdatapb.ShardGtid{
				Keyspace: "/.*",
			},
		},
		{
			input: &binlogdatapb.ShardGtid{
				Keyspace: "/.*",
				Gtid:     "current",
			},
		},
		{
			input: &binlogdatapb.ShardGtid{
				Keyspace: "/Test.*",
			},
		},
	}
	for _, tcase := range specialCases {
		input := &binlogdatapb.VGtid{
			ShardGtids: []*binlogdatapb.ShardGtid{tcase.input},
		}
		vgtid, _, _, err := vsm.resolveParams(t.Context(), topodatapb.TabletType_REPLICA, input, nil, nil)
		require.NoError(t, err, tcase.input)
		if got, expectTestVStreamShardNumber := len(vgtid.ShardGtids), 8; expectTestVStreamShardNumber >= got {
			assert.Failf(t, "too few shards", "len(vgtid.ShardGtids): %v, must be >%d", got, expectTestVStreamShardNumber)
		}
		for _, s := range vgtid.ShardGtids {
			require.Equal(t, tcase.input.Gtid, s.Gtid)
		}
	}

	for _, minimizeSkew := range []bool{true, false} {
		t.Run(fmt.Sprintf("resolveParams MinimizeSkew %t", minimizeSkew), func(t *testing.T) {
			flags := &vtgatepb.VStreamFlags{MinimizeSkew: minimizeSkew}
			vgtid := &binlogdatapb.VGtid{
				ShardGtids: []*binlogdatapb.ShardGtid{{
					Keyspace: "TestVStream",
					Shard:    "-20",
					Gtid:     "current",
				}},
			}
			_, _, flags2, err := vsm.resolveParams(t.Context(), topodatapb.TabletType_REPLICA, vgtid, nil, flags)
			require.NoError(t, err)
			require.Equal(t, minimizeSkew, flags2.MinimizeSkew)
		})
	}
}

func TestVStreamIdleHeartbeat(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	cell := "aa"
	ks := "TestVStream"
	_ = createSandbox(ks)
	hc := discovery.NewFakeHealthCheck(nil)
	st := getSandboxTopo(ctx, cell, ks, []string{"-20"})
	vsm := newTestVStreamManager(ctx, hc, st, cell)
	sbc0 := hc.AddTestTablet("aa", "1.1.1.1", 1001, ks, "-20", topodatapb.TabletType_PRIMARY, true, 1, nil)
	addTabletToSandboxTopo(t, ctx, st, ks, "-20", sbc0.Tablet())
	vgtid := &binlogdatapb.VGtid{
		ShardGtids: []*binlogdatapb.ShardGtid{{
			Keyspace: ks,
			Shard:    "-20",
			Gtid:     "pos",
		}},
	}

	type testcase struct {
		name              string
		heartbeatInterval uint32
		want              int
	}
	// each test waits for 4.5 seconds, hence expected #heartbeats = floor(4.5/heartbeatInterval)
	testcases := []testcase{
		{"off", 0, 0},
		{"on:1s", 1, 4},
		{"on:2s", 2, 2},
	}
	for _, tcase := range testcases {
		t.Run(tcase.name, func(t *testing.T) {
			var heartbeatCount int

			vstreamCtx, vstreamCancel := context.WithTimeout(ctx, time.Duration(4500)*time.Millisecond)
			defer vstreamCancel()

			err := vsm.VStream(vstreamCtx, topodatapb.TabletType_PRIMARY, vgtid, nil, &vtgatepb.VStreamFlags{HeartbeatInterval: tcase.heartbeatInterval}, func(events []*binlogdatapb.VEvent) error {
				for _, event := range events {
					if event.Type == binlogdatapb.VEventType_HEARTBEAT {
						heartbeatCount++
					}
				}

				return nil
			})

			require.Error(t, err)
			require.ErrorIs(t, vterrors.UnwrapAll(err), context.DeadlineExceeded)

			require.Equalf(t, tcase.want, heartbeatCount, "got %d, want %d", heartbeatCount, tcase.want)
		})
	}
}

func TestVStreamLivenessChecks(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	cell := "aa"
	ks := "TestVStream"
	_ = createSandbox(ks)
	hc := discovery.NewFakeHealthCheck(nil)
	st := getSandboxTopo(ctx, cell, ks, []string{"-20"})
	vsm := newTestVStreamManager(ctx, hc, st, cell)
	origLivenessTimeout := livenessTimeout
	defer func() {
		livenessTimeout = origLivenessTimeout
	}()
	fakeTablet := hc.AddTestTablet("aa", "1.1.1.1", 1001, ks, "-20", topodatapb.TabletType_PRIMARY, true, 1, nil)
	addTabletToSandboxTopo(t, ctx, st, fakeTablet.Tablet().Keyspace, fakeTablet.Tablet().Shard, fakeTablet.Tablet())
	vgtid := &binlogdatapb.VGtid{
		ShardGtids: []*binlogdatapb.ShardGtid{{
			Keyspace: fakeTablet.Tablet().Keyspace,
			Shard:    fakeTablet.Tablet().Shard,
		}},
	}

	type testcase struct {
		name            string
		livenessTimeout time.Duration
		// We use simulated tablet vstreamer heartbeats as a substitute for the hardcoded 900ms
		// heartbeats that come from a real tablet server's vstreamer because we have no real
		// tablet server here.
		simulateVstreamerHeartbeats bool
		wantErr                     string
	}
	testcases := []testcase{
		{
			name:            "should fail liveness check",
			livenessTimeout: 100 * time.Millisecond,
			wantErr:         fmt.Sprintf("vstream is fully throttled or otherwise hung: vstream failed liveness checks as there was no activity, including heartbeats, within the last %v", 100*time.Millisecond),
		},
		{
			name:                        "should not fail liveness check",
			livenessTimeout:             100 * time.Millisecond,
			simulateVstreamerHeartbeats: true,
		},
	}

	for _, tcase := range testcases {
		t.Run(tcase.name, func(t *testing.T) {
			vstreamCtx, vstreamCancel := context.WithTimeout(ctx, tcase.livenessTimeout*2)
			defer vstreamCancel()

			livenessTimeout = tcase.livenessTimeout
			if tcase.simulateVstreamerHeartbeats {
				// We need to ensure that there's a steady stream of vtgate<-vttablet vstream heartbeat
				// events so that we stay within the defined livenessTimeout and the stream ends when
				// the vstreamCtx times out.
				numEvents := tcase.livenessTimeout.Nanoseconds() / 1e5
				for range numEvents {
					event := &binlogdatapb.VEvent{Type: binlogdatapb.VEventType_HEARTBEAT}
					fakeTablet.AddVStreamEvents([]*binlogdatapb.VEvent{event}, nil)
				}
				origVStreamEventDelay := fakeTablet.VStreamEventDelay
				defer func() {
					fakeTablet.VStreamEventDelay = origVStreamEventDelay
				}()
				fakeTablet.VStreamEventDelay = time.Duration((tcase.livenessTimeout.Nanoseconds() / numEvents) * 2)
			}

			err := vsm.VStream(vstreamCtx, topodatapb.TabletType_PRIMARY, vgtid, nil, &vtgatepb.VStreamFlags{}, func(events []*binlogdatapb.VEvent) error {
				return nil
			})
			if tcase.wantErr == "" {
				// Then we expect the context ended error, which means that no real errors occurred
				// in the stream.
				tcase.wantErr = "context ended while sending events: context deadline exceeded"
			}
			require.EqualError(t, err, tcase.wantErr)
		})
	}
}

func TestVStreamMaxStreamAge(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	cell := "aa"
	ks := "TestVStream"
	_ = createSandbox(ks)
	hc := discovery.NewFakeHealthCheck(nil)
	st := getSandboxTopo(ctx, cell, ks, []string{"-20"})
	vsm := newTestVStreamManager(ctx, hc, st, cell)
	fakeTablet := hc.AddTestTablet("aa", "1.1.1.1", 1001, ks, "-20", topodatapb.TabletType_PRIMARY, true, 1, nil)
	addTabletToSandboxTopo(t, ctx, st, fakeTablet.Tablet().Keyspace, fakeTablet.Tablet().Shard, fakeTablet.Tablet())
	vgtid := &binlogdatapb.VGtid{
		ShardGtids: []*binlogdatapb.ShardGtid{{
			Keyspace: fakeTablet.Tablet().Keyspace,
			Shard:    fakeTablet.Tablet().Shard,
			Gtid:     "pos",
		}},
	}

	type testcase struct {
		name                string
		maxStreamAgeSeconds uint32
		streamDuration      time.Duration
		wantErr             string
		wantErrCode         vtrpcpb.Code
	}
	testcases := []testcase{
		{
			name:                "no max age - stream runs until context timeout",
			maxStreamAgeSeconds: 0,
			streamDuration:      200 * time.Millisecond,
			wantErr:             "context deadline exceeded",
			wantErrCode:         vtrpcpb.Code_DEADLINE_EXCEEDED,
		},
		{
			name:                "max age exceeded - stream terminated with UNAVAILABLE",
			maxStreamAgeSeconds: 1,
			streamDuration:      3 * time.Second,
			wantErr:             "vstream exceeded maximum age",
			wantErrCode:         vtrpcpb.Code_UNAVAILABLE,
		},
	}

	for _, tcase := range testcases {
		t.Run(tcase.name, func(t *testing.T) {
			vstreamCtx, vstreamCancel := context.WithTimeout(ctx, tcase.streamDuration)
			defer vstreamCancel()

			flags := &vtgatepb.VStreamFlags{
				MaxStreamAgeSeconds: tcase.maxStreamAgeSeconds,
			}

			err := vsm.VStream(vstreamCtx, topodatapb.TabletType_PRIMARY, vgtid, nil, flags, func(events []*binlogdatapb.VEvent) error {
				return nil
			})

			require.Error(t, err)
			require.Contains(t, err.Error(), tcase.wantErr)
			require.Equal(t, tcase.wantErrCode, vterrors.Code(err))
		})
	}
}

func TestVStreamMaxStreamAgeBlockedSend(t *testing.T) {
	ctx := utils.LeakCheckContext(t)
	cell := "aa"
	ks := "TestVStream"
	_ = createSandbox(ks)
	hc := discovery.NewFakeHealthCheck(nil)
	st := getSandboxTopo(ctx, cell, ks, []string{"-20"})
	vsm := newTestVStreamManager(ctx, hc, st, cell)
	fakeTablet := hc.AddTestTablet("aa", "1.1.1.1", 1001, ks, "-20", topodatapb.TabletType_PRIMARY, true, 1, nil)
	addTabletToSandboxTopo(t, ctx, st, fakeTablet.Tablet().Keyspace, fakeTablet.Tablet().Shard, fakeTablet.Tablet())

	fakeTablet.AddVStreamEvents([]*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_GTID, Gtid: "gtid01"},
		{Type: binlogdatapb.VEventType_COMMIT},
	}, nil)

	vgtid := &binlogdatapb.VGtid{
		ShardGtids: []*binlogdatapb.ShardGtid{{
			Keyspace: fakeTablet.Tablet().Keyspace,
			Shard:    fakeTablet.Tablet().Shard,
			Gtid:     "pos",
		}},
	}

	maxAge := 1 * time.Second
	callbackDelay := 3 * time.Second
	testTimeout := 10 * time.Second

	t.Log("test parameters",
		slog.Duration("max_age", maxAge),
		slog.Duration("callback_delay", callbackDelay),
		slog.Duration("test_timeout", testTimeout),
	)

	flags := &vtgatepb.VStreamFlags{
		MaxStreamAgeSeconds: uint32(maxAge.Seconds()),
	}

	var callbackInFlight atomic.Bool

	done := make(chan error, 1)
	start := time.Now()
	go func() {
		done <- vsm.VStream(ctx, topodatapb.TabletType_PRIMARY, vgtid, nil, flags, func(events []*binlogdatapb.VEvent) error {
			callbackInFlight.Store(true)
			defer callbackInFlight.Store(false)
			time.Sleep(callbackDelay)
			return nil
		})
	}()

	assert.Eventually(t, callbackInFlight.Load, 5*time.Second, 10*time.Millisecond,
		"callback was never entered")

	select {
	case err := <-done:
		elapsed := time.Since(start)
		t.Log("VStream returned",
			slog.Duration("elapsed", elapsed),
			slog.Any("error", err),
			slog.Any("code", vterrors.Code(err)),
		)
		require.Error(t, err)
		require.ErrorContains(t, err, "vstream exceeded maximum age")
		assert.Equal(t, vtrpcpb.Code_UNAVAILABLE, vterrors.Code(err))
		assert.Falsef(t, callbackInFlight.Load(),
			"callback is still in-flight after VStream() returned; lifecycle violation")
		assert.GreaterOrEqual(t, elapsed, callbackDelay,
			"VStream should wait for blocked send to finish before returning (best-effort max-age)")
	case <-time.After(testTimeout):
		require.FailNowf(t, "VStream did not terminate in time", "timeout=%v max_age=%v", testTimeout, maxAge)
	}
}

func TestKeyspaceHasBeenSharded(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	cell := "zone1"
	ks := "testks"

	type testcase struct {
		name            string
		oldshards       []string
		newshards       []string
		vgtid           *binlogdatapb.VGtid
		trafficSwitched bool
		want            bool
		wantErr         string
	}
	testcases := []testcase{
		{
			name: "2 to 4, split both, traffic not switched",
			oldshards: []string{
				"-80",
				"80-",
			},
			newshards: []string{
				"-40",
				"40-80",
				"80-c0",
				"c0-",
			},
			vgtid: &binlogdatapb.VGtid{
				ShardGtids: []*binlogdatapb.ShardGtid{
					{
						Keyspace: ks,
						Shard:    "-80",
					},
					{
						Keyspace: ks,
						Shard:    "80-",
					},
				},
			},
			trafficSwitched: false,
			want:            false,
		},
		{
			name: "2 to 4, split both, traffic not switched",
			oldshards: []string{
				"-80",
				"80-",
			},
			newshards: []string{
				"-40",
				"40-80",
				"80-c0",
				"c0-",
			},
			vgtid: &binlogdatapb.VGtid{
				ShardGtids: []*binlogdatapb.ShardGtid{
					{
						Keyspace: ks,
						Shard:    "-80",
					},
					{
						Keyspace: ks,
						Shard:    "80-",
					},
				},
			},
			trafficSwitched: false,
			want:            false,
		},
		{
			name: "2 to 8, split both, traffic switched",
			oldshards: []string{
				"-80",
				"80-",
			},
			newshards: []string{
				"-20",
				"20-40",
				"40-60",
				"60-80",
				"80-a0",
				"a0-c0",
				"c0-e0",
				"e0-",
			},
			vgtid: &binlogdatapb.VGtid{
				ShardGtids: []*binlogdatapb.ShardGtid{
					{
						Keyspace: ks,
						Shard:    "-80",
					},
					{
						Keyspace: ks,
						Shard:    "80-",
					},
				},
			},
			trafficSwitched: true,
			want:            true,
		},
		{
			name: "2 to 4, split only first shard, traffic switched",
			oldshards: []string{
				"-80",
				"80-",
			},
			newshards: []string{
				"-20",
				"20-40",
				"40-60",
				"60-80",
				// 80- is not being resharded.
			},
			vgtid: &binlogdatapb.VGtid{
				ShardGtids: []*binlogdatapb.ShardGtid{
					{
						Keyspace: ks,
						Shard:    "-80",
					},
					{
						Keyspace: ks,
						Shard:    "80-",
					},
				},
			},
			trafficSwitched: true,
			want:            true,
		},
		{
			name: "4 to 2, merge both shards, traffic switched",
			oldshards: []string{
				"-40",
				"40-80",
				"80-c0",
				"c0-",
			},
			newshards: []string{
				"-80",
				"80-",
			},
			vgtid: &binlogdatapb.VGtid{
				ShardGtids: []*binlogdatapb.ShardGtid{
					{
						Keyspace: ks,
						Shard:    "-40",
					},
					{
						Keyspace: ks,
						Shard:    "40-80",
					},
					{
						Keyspace: ks,
						Shard:    "80-c0",
					},
					{
						Keyspace: ks,
						Shard:    "c0-",
					},
				},
			},
			trafficSwitched: true,
			want:            true,
		},
		{
			name: "4 to 3, merge second half, traffic not switched",
			oldshards: []string{
				"-40",
				"40-80",
				"80-c0",
				"c0-",
			},
			newshards: []string{
				// -40 and 40-80 are not being resharded.
				"80-", // Merge of 80-c0 and c0-
			},
			vgtid: &binlogdatapb.VGtid{
				ShardGtids: []*binlogdatapb.ShardGtid{
					{
						Keyspace: ks,
						Shard:    "-40",
					},
					{
						Keyspace: ks,
						Shard:    "40-80",
					},
					{
						Keyspace: ks,
						Shard:    "80-c0",
					},
					{
						Keyspace: ks,
						Shard:    "c0-",
					},
				},
			},
			trafficSwitched: false,
			want:            false,
		},
		{
			name: "4 to 3, merge second half, traffic switched",
			oldshards: []string{
				"-40",
				"40-80",
				"80-c0",
				"c0-",
			},
			newshards: []string{
				// -40 and 40-80 are not being resharded.
				"80-", // Merge of 80-c0 and c0-
			},
			vgtid: &binlogdatapb.VGtid{
				ShardGtids: []*binlogdatapb.ShardGtid{
					{
						Keyspace: ks,
						Shard:    "-40",
					},
					{
						Keyspace: ks,
						Shard:    "40-80",
					},
					{
						Keyspace: ks,
						Shard:    "80-c0",
					},
					{
						Keyspace: ks,
						Shard:    "c0-",
					},
				},
			},
			trafficSwitched: true,
			want:            true,
		},
	}

	addTablet := func(t *testing.T, ctx context.Context, host string, port int32, cell, ks, shard string, ts *topo.Server, hc *discovery.FakeHealthCheck, serving bool) {
		tabletconn := hc.AddTestTablet(cell, host, port, ks, shard, topodatapb.TabletType_PRIMARY, serving, 0, nil)
		err := ts.CreateTablet(ctx, tabletconn.Tablet())
		require.NoError(t, err)
		var alias *topodatapb.TabletAlias
		if serving {
			alias = tabletconn.Tablet().Alias
		}
		_, err = ts.UpdateShardFields(ctx, ks, shard, func(si *topo.ShardInfo) error {
			si.PrimaryAlias = alias
			si.IsPrimaryServing = serving
			return nil
		})
		require.NoError(t, err)
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			hc := discovery.NewFakeHealthCheck(nil)
			_ = createSandbox(ks)
			st := getSandboxTopo(ctx, cell, ks, append(tc.oldshards, tc.newshards...))
			vsm := newTestVStreamManager(ctx, hc, st, cell)
			vs := vstream{
				vgtid:      tc.vgtid,
				tabletType: topodatapb.TabletType_PRIMARY,
				optCells:   cell,
				vsm:        vsm,
				ts:         st.topoServer,
			}
			for i, shard := range tc.oldshards {
				addTablet(t, ctx, fmt.Sprintf("1.1.0.%d", i), int32(1000+i), cell, ks, shard, st.topoServer, hc, !tc.trafficSwitched)
			}
			for i, shard := range tc.newshards {
				addTablet(t, ctx, fmt.Sprintf("1.1.1.%d", i), int32(2000+i), cell, ks, shard, st.topoServer, hc, tc.trafficSwitched)
			}
			got, err := vs.keyspaceHasBeenResharded(ctx, ks)
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.want, got)
		})
	}
}

// TestVStreamManagerHealthCheckResponseHandling tests the handling of healthcheck responses by
// the vstream manager to confirm that we are correctly restarting the vstream when we should.
func TestVStreamManagerHealthCheckResponseHandling(t *testing.T) {
	ctx := utils.LeakCheckContext(t)

	// Capture the vstream warning log. Otherwise we need to re-implement the vstream error
	// handling in SandboxConn's implementation and then we're not actually testing the
	// production code.
	logs := logtest.Capture(t, slog.LevelWarn)

	cell := "aa"
	ks := "TestVStream"
	shard := "0"
	tabletType := topodatapb.TabletType_REPLICA
	_ = createSandbox(ks)
	hc := discovery.NewFakeHealthCheck(nil)
	st := getSandboxTopo(ctx, cell, ks, []string{shard})
	vsm := newTestVStreamManager(ctx, hc, st, cell)
	vgtid := &binlogdatapb.VGtid{
		ShardGtids: []*binlogdatapb.ShardGtid{{
			Keyspace: ks,
			Shard:    shard,
		}},
	}
	source := hc.AddTestTablet(cell, "1.1.1.1", 1001, ks, shard, tabletType, true, 0, nil)
	tabletAlias := topoproto.TabletAliasString(source.Tablet().Alias)
	addTabletToSandboxTopo(t, ctx, st, ks, shard, source.Tablet())
	target := &querypb.Target{
		Cell:       cell,
		Keyspace:   ks,
		Shard:      shard,
		TabletType: tabletType,
	}
	highLag := uint32(discovery.GetLowReplicationLag().Seconds()) + 1

	type testcase struct {
		name    string
		hcRes   *querypb.StreamHealthResponse
		wantErr string
	}
	testcases := []testcase{
		{
			name: "all healthy", // Will hit the context timeout
		},
		{
			name: "failure",
			hcRes: &querypb.StreamHealthResponse{
				TabletAlias: source.Tablet().Alias,
				Target:      nil, // This is seen as a healthcheck stream failure
			},
			wantErr: "health check failed on " + tabletAlias,
		},
		{
			name: "tablet type changed",
			hcRes: &querypb.StreamHealthResponse{
				TabletAlias: source.Tablet().Alias,
				Target: &querypb.Target{
					Cell:       cell,
					Keyspace:   ks,
					Shard:      shard,
					TabletType: topodatapb.TabletType_PRIMARY,
				},
				PrimaryTermStartTimestamp: time.Now().Unix(),
				RealtimeStats:             &querypb.RealtimeStats{},
			},
			wantErr: fmt.Sprintf("tablet %s type has changed from %s to %s",
				tabletAlias, tabletType, topodatapb.TabletType_PRIMARY.String()),
		},
		{
			name: "unhealthy",
			hcRes: &querypb.StreamHealthResponse{
				TabletAlias: source.Tablet().Alias,
				Target:      target,
				RealtimeStats: &querypb.RealtimeStats{
					HealthError: "unhealthy",
				},
			},
			wantErr: fmt.Sprintf("tablet %s is no longer healthy", tabletAlias),
		},
		{
			name: "replication lag too high",
			hcRes: &querypb.StreamHealthResponse{
				TabletAlias: source.Tablet().Alias,
				Target:      target,
				RealtimeStats: &querypb.RealtimeStats{
					ReplicationLagSeconds: highLag,
				},
			},
			wantErr: fmt.Sprintf("%s has a replication lag of %d seconds which is beyond the value provided",
				tabletAlias, highLag),
		},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.wantErr != "" {
				source.SetStreamHealthResponse(tc.hcRes)
			}

			vstreamCtx, vstreamCancel := context.WithTimeout(ctx, 1*time.Second)
			t.Cleanup(vstreamCancel)

			// SandboxConn's VStream implementation always waits for the context to timeout.
			err := vsm.VStream(vstreamCtx, tabletType, vgtid, nil, nil, func(events []*binlogdatapb.VEvent) error {
				return fmt.Errorf("unexpected events: %v", events)
			})

			if tc.wantErr != "" {
				require.Error(t, err)
				// The message is logged by the health-check handling goroutine,
				// which may not have run yet when VStream returns on context
				// expiry, so poll for it.
				require.EventuallyWithT(t, func(c *assert.CollectT) {
					var found map[string]any
					for _, record := range logs.Records(c) {
						if record["msg"] == "Tablet state changed, attempting to restart" && strings.Contains(fmt.Sprint(record["error"]), tc.wantErr) {
							found = record
						}
					}
					if assert.NotNil(c, found, "logs:\n%s", logs.String()) {
						assert.Equal(c, "WARN", found["level"])
						assert.Equal(c, tabletAlias, found["tablet"])
					}
				}, 30*time.Second, 10*time.Millisecond)
			} else {
				// Otherwise we simply expect the context to timeout
				require.Error(t, err)
				require.ErrorIs(t, vterrors.UnwrapAll(err), context.DeadlineExceeded)
			}

			logs.Reset()
		})
	}
}

func newTestVStreamManager(ctx context.Context, hc discovery.HealthCheck, serv srvtopo.Server, cell string) *vstreamManager {
	gw := NewTabletGateway(ctx, hc, serv, cell)
	srvResolver := srvtopo.NewResolver(serv, gw, cell)
	return newVStreamManager(srvResolver, serv, cell)
}

func getVEvents(keyspace, shard string, count, idx int64) []*binlogdatapb.VEvent {
	mu.Lock()
	defer mu.Unlock()
	var vevents []*binlogdatapb.VEvent
	var i int64
	currentTime := time.Now().Unix()
	for i = count; i > 0; i-- {
		j := i + idx
		vevents = append(vevents, &binlogdatapb.VEvent{
			Type: binlogdatapb.VEventType_GTID, Gtid: fmt.Sprintf("gtid-%s-%d", shard, j),
			Timestamp:   currentTime - j,
			CurrentTime: currentTime * 1e9,
			Keyspace:    keyspace,
			Shard:       shard,
		})

		vevents = append(vevents, &binlogdatapb.VEvent{
			Type:        binlogdatapb.VEventType_COMMIT,
			Timestamp:   currentTime - j,
			CurrentTime: currentTime * 1e9,
			Keyspace:    keyspace,
			Shard:       shard,
		})
	}
	return vevents
}

func getSandboxTopo(ctx context.Context, cell string, keyspace string, shards []string) *sandboxTopo {
	st := newSandboxForCells(ctx, []string{cell})
	ts := st.topoServer
	ts.CreateCellInfo(ctx, cell, &topodatapb.CellInfo{})
	ts.CreateKeyspace(ctx, keyspace, &topodatapb.Keyspace{})
	for _, shard := range shards {
		ts.CreateShard(ctx, keyspace, shard)
	}
	return st
}

func getSandboxTopoMultiCell(ctx context.Context, cells []string, keyspace string, shards []string) *sandboxTopo {
	st := newSandboxForCells(ctx, cells)
	ts := st.topoServer

	for _, cell := range cells {
		ts.CreateCellInfo(ctx, cell, &topodatapb.CellInfo{})
	}

	ts.CreateKeyspace(ctx, keyspace, &topodatapb.Keyspace{})

	for _, shard := range shards {
		ts.CreateShard(ctx, keyspace, shard)
	}
	return st
}

func addTabletToSandboxTopo(tb testing.TB, ctx context.Context, st *sandboxTopo, ks, shard string, tablet *topodatapb.Tablet) {
	_, err := st.topoServer.UpdateShardFields(ctx, ks, shard, func(si *topo.ShardInfo) error {
		si.PrimaryAlias = tablet.Alias
		return nil
	})
	require.NoError(tb, err)
	err = st.topoServer.CreateTablet(ctx, tablet)
	require.NoError(tb, err)
}

func chunkedTxRowEvent(table string, rowBytes int) []*binlogdatapb.VEvent {
	return []*binlogdatapb.VEvent{{
		Type: binlogdatapb.VEventType_ROW,
		RowEvent: &binlogdatapb.RowEvent{
			TableName:  table,
			RowChanges: []*binlogdatapb.RowChange{{After: &querypb.Row{Lengths: []int64{int64(rowBytes)}, Values: make([]byte, rowBytes)}}},
		},
	}}
}

// chunkedTxSandbox returns a sandbox for the given shards whose first tablet
// sends BEGIN and one ROW event of rowBytes bytes for table t1.
func chunkedTxSandbox(t *testing.T, ks string, shards []string, rowBytes int) (*vstreamManager, []*sandboxconn.SandboxConn) {
	t.Helper()
	ctx := t.Context()
	cell := "aa"
	_ = createSandbox(ks)
	hc := discovery.NewFakeHealthCheck(nil)
	st := getSandboxTopo(ctx, cell, ks, shards)
	vsm := newTestVStreamManager(ctx, hc, st, cell)
	var sbcs []*sandboxconn.SandboxConn
	for i, shard := range shards {
		sbc := hc.AddTestTablet(cell, "1.1.1.1", int32(1001+i), ks, shard, topodatapb.TabletType_PRIMARY, true, 1, nil)
		addTabletToSandboxTopo(t, ctx, st, ks, shard, sbc.Tablet())
		sbcs = append(sbcs, sbc)
	}
	sbcs[0].AddVStreamEvents([]*binlogdatapb.VEvent{{Type: binlogdatapb.VEventType_BEGIN}}, nil)
	sbcs[0].AddVStreamEvents(chunkedTxRowEvent("t1", rowBytes), nil)
	return vsm, sbcs
}

// chunkedTxFailureSandbox returns a one-shard sandbox whose tablet fails with a
// retryable error after sending BEGIN and one ROW event of rowBytes bytes, and
// then, if the stream retries, sends a complete transaction.
func chunkedTxFailureSandbox(t *testing.T, ks string, rowBytes int) (*vstreamManager, *sandboxconn.SandboxConn) {
	t.Helper()
	vsm, sbcs := chunkedTxSandbox(t, ks, []string{"-20"}, rowBytes)
	sbc0 := sbcs[0]
	sbc0.AddVStreamEvents(nil, vterrors.New(vtrpcpb.Code_UNAVAILABLE, "tablet went away"))
	sbc0.AddVStreamEvents([]*binlogdatapb.VEvent{{Type: binlogdatapb.VEventType_BEGIN}}, nil)
	sbc0.AddVStreamEvents([]*binlogdatapb.VEvent{{Type: binlogdatapb.VEventType_COMMIT}}, nil)
	return vsm, sbc0
}

// TestVStreamChunkedTxFailureDoesNotDeadlock covers a tablet stream failing with a
// retryable error after a chunk of a large transaction has already been sent to
// the client, so vs.mu is held. Retrying would re-enter keyspaceHasBeenResharded
// with the lock still held and deadlock the whole VStream. The stream must
// instead end with an error, since the partially delivered transaction cannot be
// resumed in place.
func TestVStreamChunkedTxFailureDoesNotDeadlock(t *testing.T) {
	ks := "TestVStream"
	vsm, sbc0 := chunkedTxFailureSandbox(t, ks, 100)
	vgtid := &binlogdatapb.VGtid{ShardGtids: []*binlogdatapb.ShardGtid{{Keyspace: ks, Shard: "-20", Gtid: "pos"}}}
	flags := &vtgatepb.VStreamFlags{TransactionChunkSize: 10}

	vstreamCtx, vstreamCancel := context.WithCancel(t.Context())
	defer vstreamCancel()

	var begins, commits int
	done := make(chan error, 1)
	go func() {
		done <- vsm.VStream(vstreamCtx, topodatapb.TabletType_PRIMARY, vgtid, nil, flags, func(events []*binlogdatapb.VEvent) error {
			for _, ev := range events {
				switch ev.Type {
				case binlogdatapb.VEventType_BEGIN:
					begins++
				case binlogdatapb.VEventType_COMMIT:
					commits++
				}
			}
			return nil
		})
	}()

	select {
	case err := <-done:
		require.Error(t, err)
		require.Equal(t, vtrpcpb.Code_UNAVAILABLE, vterrors.Code(err))
		require.ErrorContains(t, err, "partially delivering a chunked transaction")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "VStream did not return: the stream is deadlocked")
	}
	require.Len(t, sbc0.VStreamRequests, 1, "a partially delivered chunked transaction must not be retried in place")
	require.Equal(t, 1, begins, "the client must not see the transaction's BEGIN replayed")
	require.Equal(t, 0, commits)
}

// TestVStreamChunkingEnabledSmallTxFailureRetries checks that with chunking
// enabled, a failure in a transaction that stayed under the chunk size (so no
// lock was taken and nothing was delivered) is still retried as before.
func TestVStreamChunkingEnabledSmallTxFailureRetries(t *testing.T) {
	ks := "TestVStream"
	vsm, sbc0 := chunkedTxFailureSandbox(t, ks, 8)
	vgtid := &binlogdatapb.VGtid{ShardGtids: []*binlogdatapb.ShardGtid{{Keyspace: ks, Shard: "-20", Gtid: "pos"}}}
	flags := &vtgatepb.VStreamFlags{TransactionChunkSize: 1024}

	vstreamCtx, vstreamCancel := context.WithCancel(t.Context())
	defer vstreamCancel()

	var begins, commits int
	err := vsm.VStream(vstreamCtx, topodatapb.TabletType_PRIMARY, vgtid, nil, flags, func(events []*binlogdatapb.VEvent) error {
		for _, ev := range events {
			switch ev.Type {
			case binlogdatapb.VEventType_BEGIN:
				begins++
			case binlogdatapb.VEventType_COMMIT:
				commits++
				vstreamCancel()
			}
		}
		return nil
	})
	require.Error(t, err)
	require.ErrorIs(t, vterrors.UnwrapAll(err), context.Canceled)
	require.Len(t, sbc0.VStreamRequests, 2, "the failed attempt should have been retried")
	require.Equal(t, 1, begins, "the aborted small transaction was never delivered, so only the retried one is seen")
	require.Equal(t, 1, commits)
}

// TestVStreamChunkedTxFailureBlocksOtherShards checks that when a tablet fails
// mid chunked transaction, a shard waiting on vs.mu to send its own transaction
// sees the stream error and does not deliver its events after the partially
// delivered transaction.
func TestVStreamChunkedTxFailureBlocksOtherShards(t *testing.T) {
	ks := "TestVStream"
	vsm, sbcs := chunkedTxSandbox(t, ks, []string{"-20", "20-40"}, 100)
	sbc0, sbc1 := sbcs[0], sbcs[1]
	sbc0.AddVStreamEvents(nil, vterrors.New(vtrpcpb.Code_UNAVAILABLE, "tablet went away"))
	sbc1.VStreamCh = make(chan *binlogdatapb.VEvent)
	// 20-40 takes vs.mu before it starts its tablet stream, so -20 must not
	// start chunking until 20-40 is streaming and can receive its events.
	otherShardStarted := make(chan struct{}, 1)
	sbc1.VStreamStarted = otherShardStarted
	sbc0.VStreamGate = otherShardStarted
	otherShardTx := []*binlogdatapb.VEvent{
		{Type: binlogdatapb.VEventType_BEGIN},
		chunkedTxRowEvent("t2", 100)[0],
	}

	vgtid := &binlogdatapb.VGtid{ShardGtids: []*binlogdatapb.ShardGtid{
		{Keyspace: ks, Shard: "-20", Gtid: "pos"},
		{Keyspace: ks, Shard: "20-40", Gtid: "pos"},
	}}
	flags := &vtgatepb.VStreamFlags{TransactionChunkSize: 10}

	vstreamCtx, vstreamCancel := context.WithCancel(t.Context())
	defer vstreamCancel()

	var begins int
	var otherShardRows int
	done := make(chan error, 1)
	go func() {
		done <- vsm.VStream(vstreamCtx, topodatapb.TabletType_PRIMARY, vgtid, nil, flags, func(events []*binlogdatapb.VEvent) error {
			for _, ev := range events {
				switch ev.Type {
				case binlogdatapb.VEventType_BEGIN:
					begins++
					if begins > 1 {
						continue
					}
					// -20 holds vs.mu until this returns, as its ROW chunk is still
					// unsent. Handing 20-40 an oversized ROW makes it wait on vs.mu to
					// start chunking, so it is blocked on the lock before -20 fails.
					for _, otherEv := range otherShardTx {
						select {
						case sbc1.VStreamCh <- otherEv:
						case <-vstreamCtx.Done():
							return nil
						}
					}
				case binlogdatapb.VEventType_ROW:
					if ev.RowEvent.TableName == ks+".t2" {
						otherShardRows++
					}
				}
			}
			return nil
		})
	}()

	var err error
	select {
	case err = <-done:
	case <-time.After(30 * time.Second):
		require.FailNow(t, "VStream did not return: the stream is deadlocked")
	}
	require.Error(t, err)
	require.ErrorContains(t, err, "partially delivering a chunked transaction")
	require.Equal(t, 1, begins, "no other transaction may be delivered after the partial one")
	require.Equal(t, 0, otherShardRows)
}
