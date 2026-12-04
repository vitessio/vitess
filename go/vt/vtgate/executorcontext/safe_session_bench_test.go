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

package executorcontext

import (
	"fmt"
	"testing"

	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtgatepb "vitess.io/vitess/go/vt/proto/vtgate"
	"vitess.io/vitess/go/vt/srvtopo"
)

// benchActionInfo implements ShardActionInfo for safe-session lookup benchmarks.
type benchActionInfo struct {
	// txID is the simulated shard transaction ID.
	txID int64

	// reservedID is the simulated reserved connection ID.
	reservedID int64

	// rowsAffected reports whether the simulated query affected rows.
	rowsAffected bool

	// alias is the simulated target tablet alias.
	alias *topodatapb.TabletAlias
}

func (b benchActionInfo) TransactionID() int64           { return b.txID }
func (b benchActionInfo) ReservedID() int64              { return b.reservedID }
func (b benchActionInfo) RowsAffected() bool             { return b.rowsAffected }
func (b benchActionInfo) Alias() *topodatapb.TabletAlias { return b.alias }

func makeBenchShards(n int) ([]*srvtopo.ResolvedShard, []benchActionInfo) {
	rss := make([]*srvtopo.ResolvedShard, n)
	infos := make([]benchActionInfo, n)
	if n == 1 {
		rss[0] = &srvtopo.ResolvedShard{
			Target: &querypb.Target{
				Keyspace:   "commerce",
				Shard:      "-",
				TabletType: topodatapb.TabletType_PRIMARY,
				Cell:       "zone1",
			},
		}
		infos[0] = benchActionInfo{
			txID:  1_000_000,
			alias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 100000},
		}
		return rss, infos
	}
	step := 0x10000 / n
	for i := range n {
		var name string
		switch i {
		case 0:
			name = fmt.Sprintf("-%04x", step)
		case n - 1:
			name = fmt.Sprintf("%04x-", i*step)
		default:
			name = fmt.Sprintf("%04x-%04x", i*step, (i+1)*step)
		}
		rss[i] = &srvtopo.ResolvedShard{
			Target: &querypb.Target{
				Keyspace:   "commerce",
				Shard:      name,
				TabletType: topodatapb.TabletType_PRIMARY,
				Cell:       "zone1",
			},
		}
		infos[i] = benchActionInfo{
			txID: int64(1_000_000 + i),
			alias: &topodatapb.TabletAlias{
				Cell: "zone1",
				Uid:  uint32(100000 + i),
			},
		}
	}
	return rss, infos
}

func newBenchSession() *SafeSession {
	return NewSafeSession(&vtgatepb.Session{
		InTransaction:   true,
		TransactionMode: vtgatepb.TransactionMode_MULTI,
	})
}

func populateWarmSession(b *testing.B, rss []*srvtopo.ResolvedShard, infos []benchActionInfo) *SafeSession {
	b.Helper()
	ss := newBenchSession()
	for i := range rss {
		if err := ss.AppendOrUpdate(rss[i].Target, infos[i], nil, vtgatepb.TransactionMode_MULTI); err != nil {
			b.Fatalf("AppendOrUpdate failed: %v", err)
		}
	}
	return ss
}

// BenchmarkSafeSessionFindWarm compares per-shard and batched lookups when shard sessions already exist.
func BenchmarkSafeSessionFindWarm(b *testing.B) {
	shardCounts := []int{1, 16, 64, 512, 2048}
	for _, n := range shardCounts {
		b.Run(fmt.Sprintf("PerShard/N=%d", n), func(b *testing.B) {
			rss, infos := makeBenchShards(n)
			ss := populateWarmSession(b, rss, infos)
			b.ReportAllocs()
			for b.Loop() {
				for i := range n {
					t := rss[i].Target
					existing, err := ss.FindAndChangeSessionIfInSingleTxMode(
						t.Keyspace, t.Shard, t.TabletType, vtgatepb.TransactionMode_MULTI,
					)
					if err != nil || existing == nil {
						b.Fatalf("unexpected err=%v existing=%v", err, existing)
					}
				}
			}
		})

		b.Run(fmt.Sprintf("Batch/N=%d", n), func(b *testing.B) {
			rss, infos := makeBenchShards(n)
			ss := populateWarmSession(b, rss, infos)
			b.ReportAllocs()
			for b.Loop() {
				found, errs := ss.FindAndChangeSessionsIfInSingleTxMode(rss, vtgatepb.TransactionMode_MULTI)
				if len(errs) != 0 || len(found) != n {
					b.Fatalf("unexpected errs=%v len=%d", errs, len(found))
				}
			}
		})
	}
}

// BenchmarkSafeSessionFindCold compares per-shard and batched lookups on an empty session.
func BenchmarkSafeSessionFindCold(b *testing.B) {
	shardCounts := []int{1, 16, 64, 512, 2048}
	for _, n := range shardCounts {
		b.Run(fmt.Sprintf("PerShard/N=%d", n), func(b *testing.B) {
			rss, _ := makeBenchShards(n)
			ss := newBenchSession()
			b.ReportAllocs()
			for b.Loop() {
				for i := range n {
					t := rss[i].Target
					existing, err := ss.FindAndChangeSessionIfInSingleTxMode(
						t.Keyspace, t.Shard, t.TabletType, vtgatepb.TransactionMode_MULTI,
					)
					if err != nil || existing != nil {
						b.Fatalf("unexpected err=%v existing=%v", err, existing)
					}
				}
			}
		})

		b.Run(fmt.Sprintf("Batch/N=%d", n), func(b *testing.B) {
			rss, _ := makeBenchShards(n)
			ss := newBenchSession()
			b.ReportAllocs()
			for b.Loop() {
				found, errs := ss.FindAndChangeSessionsIfInSingleTxMode(rss, vtgatepb.TransactionMode_MULTI)
				if len(errs) != 0 || len(found) != 0 {
					b.Fatalf("unexpected errs=%v len=%d", errs, len(found))
				}
			}
		})
	}
}

// BenchmarkSafeSessionFindSparse compares per-shard and batched lookups when
// a smaller subset of targets is queried against a 2,048-shard session.
func BenchmarkSafeSessionFindSparse(b *testing.B) {
	allRss, infos := makeBenchShards(2048)
	cases := []struct {
		name string
		rss  []*srvtopo.ResolvedShard
	}{
		{
			name: "R=32_S=2048_First",
			rss:  allRss[:32],
		},
		{
			name: "R=32_S=2048_Spread",
			rss: func() []*srvtopo.ResolvedShard {
				out := make([]*srvtopo.ResolvedShard, 32)
				for i := range 32 {
					out[i] = allRss[i*64]
				}
				return out
			}(),
		},
		{
			name: "R=64_S=2048_Spread",
			rss: func() []*srvtopo.ResolvedShard {
				out := make([]*srvtopo.ResolvedShard, 64)
				for i := range 64 {
					out[i] = allRss[i*32]
				}
				return out
			}(),
		},
	}

	for _, tc := range cases {
		b.Run(fmt.Sprintf("PerShard/%s", tc.name), func(b *testing.B) {
			ss := populateWarmSession(b, allRss, infos)
			b.ReportAllocs()
			for b.Loop() {
				for i := range tc.rss {
					t := tc.rss[i].Target
					existing, err := ss.FindAndChangeSessionIfInSingleTxMode(
						t.Keyspace, t.Shard, t.TabletType, vtgatepb.TransactionMode_MULTI,
					)
					if err != nil || existing == nil {
						b.Fatalf("unexpected err=%v existing=%v", err, existing)
					}
				}
			}
		})

		b.Run(fmt.Sprintf("Batch/%s", tc.name), func(b *testing.B) {
			ss := populateWarmSession(b, allRss, infos)
			b.ReportAllocs()
			for b.Loop() {
				found, errs := ss.FindAndChangeSessionsIfInSingleTxMode(tc.rss, vtgatepb.TransactionMode_MULTI)
				if len(errs) != 0 || len(found) != len(tc.rss) {
					b.Fatalf("unexpected errs=%v len=%d", errs, len(found))
				}
			}
		})
	}
}
