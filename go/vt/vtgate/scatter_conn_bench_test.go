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

package vtgate

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"vitess.io/vitess/go/sqltypes"
	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtgatepb "vitess.io/vitess/go/vt/proto/vtgate"
	"vitess.io/vitess/go/vt/srvtopo"
	econtext "vitess.io/vitess/go/vt/vtgate/executorcontext"
	"vitess.io/vitess/go/vt/vttablet/queryservice"
	"vitess.io/vitess/go/vt/vttablet/sandboxconn"
)

// noopQueryService is a minimal QueryService stub for scatter-conn benchmarks.
type noopQueryService struct {
	*sandboxconn.SandboxConn

	// alias is the tablet alias returned by BeginExecute.
	alias *topodatapb.TabletAlias

	// result is the shared query result returned on every execution.
	result *sqltypes.Result

	// nextTx generates monotonically increasing transaction IDs for BeginExecute.
	nextTx atomic.Int64
}

func (n *noopQueryService) QueryServiceByAlias(ctx context.Context, alias *topodatapb.TabletAlias, target *querypb.Target) (queryservice.QueryService, error) {
	return n, nil
}

func (n *noopQueryService) Execute(ctx context.Context, session queryservice.Session, target *querypb.Target, sql string, bindVariables map[string]*querypb.BindVariable, transactionID, reservedID int64, options *querypb.ExecuteOptions) (*sqltypes.Result, error) {
	return n.result, nil
}

func (n *noopQueryService) BeginExecute(ctx context.Context, session queryservice.Session, target *querypb.Target, preQueries []string, sql string, bindVariables map[string]*querypb.BindVariable, reservedID int64, options *querypb.ExecuteOptions) (queryservice.TransactionState, *sqltypes.Result, error) {
	txID := n.nextTx.Add(1)
	return queryservice.TransactionState{
		TransactionID: txID,
		TabletAlias:   n.alias,
	}, n.result, nil
}

func makeBenchShardNames(n int) []string {
	if n == 1 {
		return []string{"-"}
	}
	names := make([]string, n)
	step := 0x10000 / n
	for i := range n {
		switch i {
		case 0:
			names[i] = fmt.Sprintf("-%04x", step)
		case n - 1:
			names[i] = fmt.Sprintf("%04x-", i*step)
		default:
			names[i] = fmt.Sprintf("%04x-%04x", i*step, (i+1)*step)
		}
	}
	return names
}

func newBenchScatter(n int, sharedResult *sqltypes.Result) (*ScatterConn, []*srvtopo.ResolvedShard, []*querypb.BoundQuery) {
	ks := fmt.Sprintf("bench_scatter_%d", n)
	sc := NewScatterConn("", NewTxConn(nil, &StaticConfig{TxMode: vtgatepb.TransactionMode_MULTI}), nil)

	names := makeBenchShardNames(n)
	rss := make([]*srvtopo.ResolvedShard, n)
	qs := make([]*querypb.BoundQuery, n)
	boundQuery := &querypb.BoundQuery{Sql: "select 1"}
	for i, sName := range names {
		nqs := &noopQueryService{
			alias:  &topodatapb.TabletAlias{Cell: "zone1", Uid: uint32(i) + 1},
			result: sharedResult,
		}
		rss[i] = &srvtopo.ResolvedShard{
			Target: &querypb.Target{
				Keyspace:   ks,
				Shard:      sName,
				TabletType: topodatapb.TabletType_PRIMARY,
				Cell:       "zone1",
			},
			Gateway: nqs,
		}
		qs[i] = boundQuery
	}

	return sc, rss, qs
}

// BenchmarkScatterConnExecuteMultiShardInTx benchmarks transactional multi-shard
// scatter execution for cold and warm sessions across shard counts.
func BenchmarkScatterConnExecuteMultiShardInTx(b *testing.B) {
	shardCounts := []int{1, 64, 512, 2048}
	ctx := b.Context()
	sharedResult := sqltypes.MakeTestResult(sqltypes.MakeTestFields("id", "int64"), "1")

	for _, n := range shardCounts {
		b.Run(fmt.Sprintf("Cold/N=%d", n), func(b *testing.B) {
			sc, rss, qs := newBenchScatter(n, sharedResult)
			warmup := econtext.NewSafeSession(&vtgatepb.Session{
				InTransaction:   true,
				TransactionMode: vtgatepb.TransactionMode_MULTI,
			})
			if _, errs := sc.ExecuteMultiShard(ctx, nil, rss, qs, warmup, false, false, nullResultsObserver{}, false); len(errs) != 0 {
				b.Fatalf("warmup errs: %v", errs[0])
			}

			b.ReportAllocs()
			for b.Loop() {
				session := econtext.NewSafeSession(&vtgatepb.Session{
					InTransaction:   true,
					TransactionMode: vtgatepb.TransactionMode_MULTI,
				})
				if _, errs := sc.ExecuteMultiShard(ctx, nil, rss, qs, session, false, false, nullResultsObserver{}, false); len(errs) != 0 {
					b.Fatalf("unexpected errs: %v", errs[0])
				}
			}
		})

		b.Run(fmt.Sprintf("Warm/N=%d", n), func(b *testing.B) {
			sc, rss, qs := newBenchScatter(n, sharedResult)
			warmSession := econtext.NewSafeSession(&vtgatepb.Session{
				InTransaction:   true,
				TransactionMode: vtgatepb.TransactionMode_MULTI,
			})
			if _, errs := sc.ExecuteMultiShard(ctx, nil, rss, qs, warmSession, false, false, nullResultsObserver{}, false); len(errs) != 0 {
				b.Fatalf("warm setup errs: %v", errs[0])
			}

			b.ReportAllocs()
			for b.Loop() {
				if _, errs := sc.ExecuteMultiShard(ctx, nil, rss, qs, warmSession, false, false, nullResultsObserver{}, false); len(errs) != 0 {
					b.Fatalf("unexpected errs: %v", errs[0])
				}
			}
		})
	}
}
