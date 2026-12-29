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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/protoutil"

	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/vtctl/grpcvtctldserver/testutil"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/maintained/checksum"
	"vitess.io/vitess/go/vt/vttablet/tmclient"

	replicationdatapb "vitess.io/vitess/go/vt/proto/replicationdata"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
	vtctlservicepb "vitess.io/vitess/go/vt/proto/vtctlservice"
)

const (
	testChecksumUUID   = "3e11fa47-71ca-11e1-9e33-c80aa9429562"
	testChecksumPos    = "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-10"
	testChecksumPast   = "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-11"
	testChecksumErrant = "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-10,8e2b9a2e-71ca-11e1-9e33-c80aa9429562:1"
)

// checksumTMC answers PrimaryStatus and MaintainedCapture. Any other RPC
// panics.
type checksumTMC struct {
	tmclient.TabletManagerClient

	mu sync.Mutex
	// status returns the primary's executed GTIDs for its n-th request.
	// Nil means testChecksumPos.
	status      func(n int) string
	statusCalls int
	// captures returns each tablet's capture for its n-th request.
	captures func(alias string, n int, req *tabletmanagerdatapb.MaintainedCaptureRequest) (*tabletmanagerdatapb.MaintainedCaptureResponse, error)
	calls    map[string]int
	requests []*tabletmanagerdatapb.MaintainedCaptureRequest
}

func (c *checksumTMC) PrimaryStatus(context.Context, *topodatapb.Tablet) (*replicationdatapb.PrimaryStatus, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := c.statusCalls
	c.statusCalls++
	pos := testChecksumPos
	if c.status != nil {
		pos = c.status(n)
	}
	return &replicationdatapb.PrimaryStatus{Position: pos, ServerUuid: testChecksumUUID}, nil
}

func (c *checksumTMC) MaintainedCapture(_ context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.MaintainedCaptureRequest) (*tabletmanagerdatapb.MaintainedCaptureResponse, error) {
	c.mu.Lock()
	alias := topoproto.TabletAliasString(tablet.Alias)
	n := c.calls[alias]
	c.calls[alias]++
	c.requests = append(c.requests, req)
	c.mu.Unlock()
	return c.captures(alias, n, req)
}

func checksumJSON(t *testing.T, s checksum.Snapshot) []byte {
	t.Helper()
	b, err := json.Marshal(s)
	require.NoError(t, err)
	return b
}

func TestCompareTableChecksums(t *testing.T) {
	ctx := t.Context()
	ts := memorytopo.NewServer(ctx, "zone1")
	tablet := func(uid uint32, typ topodatapb.TabletType) *topodatapb.Tablet {
		return &topodatapb.Tablet{Alias: &topodatapb.TabletAlias{Cell: "zone1", Uid: uid}, Keyspace: "ks", Shard: "-", Type: typ}
	}
	testutil.AddTablets(ctx, t, ts, &testutil.AddTabletOptions{AlsoSetShardPrimary: true},
		tablet(100, topodatapb.TabletType_PRIMARY),
		tablet(101, topodatapb.TabletType_REPLICA),
		tablet(102, topodatapb.TabletType_REPLICA),
		tablet(103, topodatapb.TabletType_RDONLY),
		tablet(104, topodatapb.TabletType_REPLICA),
		tablet(105, topodatapb.TabletType_BACKUP),
	)

	primary := checksum.Snapshot{Sum: "aa", Rows: 3, Coverage: checksum.CoverageFull, BucketColumn: "id", BucketWidth: 10, Buckets: []checksum.Bucket{
		{Lo: "-10", Hi: "-1", Sum: "a1", Rows: 1},
		{Lo: "0", Hi: "9", Sum: "a2", Rows: 1},
		{Lo: "100", Hi: "109", Sum: "a3", Rows: 1},
	}}
	differs := primary
	differs.Sum = "bb"
	differs.Buckets = []checksum.Bucket{
		{Lo: "-10", Hi: "-1", Sum: "a1", Rows: 1},
		{Lo: "0", Hi: "9", Sum: "b2", Rows: 1},
		{Lo: "20", Hi: "29", Sum: "b9", Rows: 1},
		{Lo: "100", Hi: "109", Sum: "a3", Rows: 1},
	}
	tmc := &checksumTMC{calls: make(map[string]int)}
	tmc.captures = func(alias string, n int, req *tabletmanagerdatapb.MaintainedCaptureRequest) (*tabletmanagerdatapb.MaintainedCaptureResponse, error) {
		resp := func(pos string, s checksum.Snapshot) (*tabletmanagerdatapb.MaintainedCaptureResponse, error) {
			return &tabletmanagerdatapb.MaintainedCaptureResponse{Key: "checksum/t1", Position: pos, Value: checksumJSON(t, s)}, nil
		}
		switch alias {
		case "zone1-0000000100":
			return resp(testChecksumPos, primary)
		case "zone1-0000000101":
			return resp(testChecksumPos, primary)
		case "zone1-0000000102":
			return resp(testChecksumPos, differs)
		case "zone1-0000000103":
			return resp(testChecksumErrant, primary)
		case "zone1-0000000104":
			return nil, errors.New("maintained state is off on this tablet")
		}
		return nil, errors.New("unexpected tablet " + alias)
	}
	vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
		return NewVtctldServer(vtenv.NewTestEnv(), ts)
	})

	resp, err := vtctld.CompareTableChecksums(ctx, &vtctldatapb.CompareTableChecksumsRequest{Keyspace: "ks", Shard: "-", Table: "t1"})
	require.NoError(t, err)
	assert.Equal(t, testChecksumPos, resp.Primary.Position)
	assert.Equal(t, "aa", resp.Primary.Sum)
	results := make(map[string]vtctldatapb.TableChecksumComparison_Result)
	for _, r := range resp.Replicas {
		results[topoproto.TabletAliasString(r.TabletAlias)] = r.Result
	}
	assert.Equal(t, map[string]vtctldatapb.TableChecksumComparison_Result{
		"zone1-0000000101": vtctldatapb.TableChecksumComparison_MATCH,
		"zone1-0000000102": vtctldatapb.TableChecksumComparison_MISMATCH,
		// Never a mismatch: the replica has a transaction the primary lacks.
		"zone1-0000000103": vtctldatapb.TableChecksumComparison_INCOMPARABLE,
		"zone1-0000000104": vtctldatapb.TableChecksumComparison_ERROR,
	}, results, "the BACKUP tablet is left out")

	var mismatch *vtctldatapb.TableChecksumComparison
	for _, r := range resp.Replicas {
		if r.Result == vtctldatapb.TableChecksumComparison_MISMATCH {
			mismatch = r
		}
	}
	require.NotNil(t, mismatch)
	assert.Equal(t, []*vtctldatapb.TableChecksumBucketDiff{
		{Lo: "0", Hi: "9", PrimarySum: "a2", PrimaryRows: 1, ReplicaSum: "b2", ReplicaRows: 1},
		{Lo: "20", Hi: "29", ReplicaSum: "b9", ReplicaRows: 1},
	}, mismatch.BucketDiffs)

	// A newer target can't help a replica with an errant GTID, so there was
	// no second attempt.
	assert.Equal(t, 1, tmc.calls["zone1-0000000100"])
	for _, req := range tmc.requests {
		assert.Equal(t, "checksum/t1", req.Key)
		assert.Equal(t, testChecksumPos, req.Position)
	}

	_, err = vtctld.CompareTableChecksums(ctx, &vtctldatapb.CompareTableChecksumsRequest{Keyspace: "ks", Shard: "-"})
	assert.ErrorContains(t, err, "a table is required")
}

func TestCompareTableChecksumIncomparable(t *testing.T) {
	target, err := replication.DecodePosition(testChecksumPos)
	require.NoError(t, err)
	p := &tableChecksumCapture{pos: target, value: tableChecksumValue{Sum: "aa", Rows: 1, Coverage: "full"}}
	for _, tc := range []struct {
		name  string
		value tableChecksumValue
		want  string
	}{
		{"hash version", tableChecksumValue{HashVersion: 2, Sum: "aa", Rows: 1, Coverage: "full"}, "hashes rows with version 2, the primary with version 0"},
		{"coverage", tableChecksumValue{Sum: "aa", Rows: 1, Coverage: "partial", ExcludedColumns: []string{"b"}}, "coverage"},
		{"buckets", tableChecksumValue{Sum: "aa", Rows: 1, Coverage: "full", BucketColumn: "id", BucketWidth: 10}, "buckets (id, width 10) differ from the primary's (none)"},
		{"hash buckets", tableChecksumValue{Sum: "aa", Rows: 1, Coverage: "full", BucketColumn: "hash(id) mod 64", HashBuckets: 64}, "buckets (hash(id) mod 64) differ"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := compareTableChecksum(target, p, &tableChecksumCapture{pos: target, value: tc.value})
			assert.Equal(t, vtctldatapb.TableChecksumComparison_INCOMPARABLE, c.Result)
			assert.Contains(t, c.Reason, tc.want)
		})
	}
	c := compareTableChecksum(target, p, &tableChecksumCapture{pos: target, value: tableChecksumValue{Sum: "aa", Rows: 2, Coverage: "full"}})
	assert.Equal(t, vtctldatapb.TableChecksumComparison_MISMATCH, c.Result, "equal sums with different row counts")
}

func TestCompareIntStrings(t *testing.T) {
	sorted := []string{"-9223372036854775808", "-100", "-20", "-3", "0", "3", "20", "100", "18446744073709551615"}
	for i, a := range sorted {
		for j, b := range sorted {
			want := 0
			if i < j {
				want = -1
			} else if i > j {
				want = 1
			}
			assert.Equal(t, want, compareIntStrings(a, b), "%s vs %s", a, b)
		}
	}
}

// checksumSeqPos is the position of the test primary after its first n
// transactions.
func checksumSeqPos(n int64) string {
	return fmt.Sprintf("MySQL56/%s:1-%d", testChecksumUUID, n)
}

// TestCompareTableChecksumsBusyPrimary checks a comparison while the primary
// commits: its checksum and a replica's get past the primary's executed
// GTIDs before their captures are set up, so the first target can't be
// captured, and the second includes enough of the primary's next
// transactions to stay ahead of them.
func TestCompareTableChecksumsBusyPrimary(t *testing.T) {
	ctx := t.Context()
	ts := memorytopo.NewServer(ctx, "zone1")
	tablet := func(uid uint32, typ topodatapb.TabletType) *topodatapb.Tablet {
		return &topodatapb.Tablet{Alias: &topodatapb.TabletAlias{Cell: "zone1", Uid: uid}, Keyspace: "ks", Shard: "-", Type: typ}
	}
	testutil.AddTablets(ctx, t, ts, &testutil.AddTabletOptions{AlsoSetShardPrimary: true},
		tablet(100, topodatapb.TabletType_PRIMARY),
		tablet(101, topodatapb.TabletType_REPLICA),
		tablet(102, topodatapb.TabletType_REPLICA),
	)
	snap := checksum.Snapshot{Sum: "aa", Rows: 3, Coverage: checksum.CoverageFull}
	// The primary has executed 100 transactions at its first status, and
	// 10 more by each later one.
	executed := func(attempt int) int64 { return 100 + 10*int64(attempt) }
	// ahead is how far past the executed GTIDs each tablet's checksum is
	// when its capture request arrives.
	ahead := map[string]int64{"zone1-0000000100": 2, "zone1-0000000101": 0, "zone1-0000000102": 3}
	tmc := &checksumTMC{calls: make(map[string]int), status: func(n int) string { return checksumSeqPos(executed(n)) }}
	tmc.captures = func(alias string, n int, req *tabletmanagerdatapb.MaintainedCaptureRequest) (*tabletmanagerdatapb.MaintainedCaptureResponse, error) {
		target, err := replication.DecodePosition(req.Position)
		require.NoError(t, err)
		now, err := replication.DecodePosition(checksumSeqPos(executed(n) + ahead[alias]))
		require.NoError(t, err)
		pos := req.Position
		if !now.Equal(target) && now.AtLeast(target) {
			// Already past the target: the capture is at the
			// tablet's current position.
			pos = replication.EncodePosition(now)
		}
		return &tabletmanagerdatapb.MaintainedCaptureResponse{Key: req.Key, Position: pos, Value: checksumJSON(t, snap)}, nil
	}
	vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, tmc, func(ts *topo.Server) vtctlservicepb.VtctldServer {
		return NewVtctldServer(vtenv.NewTestEnv(), ts)
	})

	resp, err := vtctld.CompareTableChecksums(ctx, &vtctldatapb.CompareTableChecksumsRequest{Keyspace: "ks", Shard: "-", Table: "t1"})
	require.NoError(t, err)
	for _, r := range resp.Replicas {
		assert.Equal(t, vtctldatapb.TableChecksumComparison_MATCH, r.Result, "%s: %s", topoproto.TabletAliasString(r.TabletAlias), r.Reason)
		assert.Equal(t, resp.Primary.Position, r.Checksum.Position)
	}
	// The first attempt's furthest tablet was 3 past the target, so the
	// second target leads the primary's executed GTIDs by 6.
	assert.Equal(t, 2, tmc.statusCalls)
	assert.Equal(t, checksumSeqPos(executed(1)+6), resp.Primary.Position)
}

// TestCompareTableChecksumsTabletDown: a tablet that is in the topo but
// doesn't answer gets an ERROR result once the wait timeout and margin pass;
// the others are still compared.
func TestCompareTableChecksumsTabletDown(t *testing.T) {
	ctx := t.Context()
	defer func(m time.Duration) { checksumRPCMargin = m }(checksumRPCMargin)
	checksumRPCMargin = 50 * time.Millisecond
	ts := memorytopo.NewServer(ctx, "zone1")
	tablet := func(uid uint32, typ topodatapb.TabletType) *topodatapb.Tablet {
		return &topodatapb.Tablet{Alias: &topodatapb.TabletAlias{Cell: "zone1", Uid: uid}, Keyspace: "ks", Shard: "-", Type: typ}
	}
	testutil.AddTablets(ctx, t, ts, &testutil.AddTabletOptions{AlsoSetShardPrimary: true},
		tablet(100, topodatapb.TabletType_PRIMARY),
		tablet(101, topodatapb.TabletType_REPLICA),
		tablet(102, topodatapb.TabletType_REPLICA),
	)
	snap := checksum.Snapshot{Sum: "aa", Rows: 3, Coverage: checksum.CoverageFull}
	down := make(chan struct{})
	t.Cleanup(func() { close(down) })
	tmc := &checksumTMC{calls: make(map[string]int)}
	tmc.captures = func(alias string, _ int, req *tabletmanagerdatapb.MaintainedCaptureRequest) (*tabletmanagerdatapb.MaintainedCaptureResponse, error) {
		if alias == "zone1-0000000102" {
			// Down: the call hangs, as a dial to a dead tablet can.
			<-down
			return nil, context.Canceled
		}
		return &tabletmanagerdatapb.MaintainedCaptureResponse{Key: req.Key, Position: req.Position, Value: checksumJSON(t, snap)}, nil
	}
	tmc2 := &blockingTMC{checksumTMC: tmc}
	vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, tmc2, func(ts *topo.Server) vtctlservicepb.VtctldServer {
		return NewVtctldServer(vtenv.NewTestEnv(), ts)
	})

	start := time.Now()
	resp, err := vtctld.CompareTableChecksums(ctx, &vtctldatapb.CompareTableChecksumsRequest{
		Keyspace: "ks", Shard: "-", Table: "t1", WaitTimeout: protoutil.DurationToProto(50 * time.Millisecond),
	})
	require.NoError(t, err)
	assert.Less(t, time.Since(start), 5*time.Second)
	require.Len(t, resp.Replicas, 2)
	assert.Equal(t, vtctldatapb.TableChecksumComparison_MATCH, resp.Replicas[0].Result)
	assert.Equal(t, vtctldatapb.TableChecksumComparison_ERROR, resp.Replicas[1].Result)
	assert.Contains(t, resp.Replicas[1].Reason, "deadline exceeded")
}

// TestCompareTableChecksumsLaggingReplica: a replica whose capture timed
// out is not waited for again when the comparison tries another position.
func TestCompareTableChecksumsLaggingReplica(t *testing.T) {
	ctx := t.Context()
	defer func(m time.Duration) { checksumRPCMargin = m }(checksumRPCMargin)
	checksumRPCMargin = 50 * time.Millisecond
	ts := memorytopo.NewServer(ctx, "zone1")
	tablet := func(uid uint32, typ topodatapb.TabletType) *topodatapb.Tablet {
		return &topodatapb.Tablet{Alias: &topodatapb.TabletAlias{Cell: "zone1", Uid: uid}, Keyspace: "ks", Shard: "-", Type: typ}
	}
	testutil.AddTablets(ctx, t, ts, &testutil.AddTabletOptions{AlsoSetShardPrimary: true},
		tablet(100, topodatapb.TabletType_PRIMARY),
		tablet(101, topodatapb.TabletType_REPLICA),
		tablet(102, topodatapb.TabletType_REPLICA),
	)
	snap := checksum.Snapshot{Sum: "aa", Rows: 3, Coverage: checksum.CoverageFull}
	lagging := make(chan struct{})
	t.Cleanup(func() { close(lagging) })
	tmc := &checksumTMC{calls: make(map[string]int)}
	tmc.captures = func(alias string, n int, req *tabletmanagerdatapb.MaintainedCaptureRequest) (*tabletmanagerdatapb.MaintainedCaptureResponse, error) {
		switch {
		case alias == "zone1-0000000101":
			// Lagging: it never reaches the target in time.
			<-lagging
			return nil, context.Canceled
		case alias == "zone1-0000000102" && n == 0:
			// Already past the first target, so the comparison tries
			// again.
			return &tabletmanagerdatapb.MaintainedCaptureResponse{Key: req.Key, Position: testChecksumPast, Value: checksumJSON(t, snap)}, nil
		}
		return &tabletmanagerdatapb.MaintainedCaptureResponse{Key: req.Key, Position: req.Position, Value: checksumJSON(t, snap)}, nil
	}
	vtctld := testutil.NewVtctldServerWithTabletManagerClient(t, ts, &blockingTMC{checksumTMC: tmc}, func(ts *topo.Server) vtctlservicepb.VtctldServer {
		return NewVtctldServer(vtenv.NewTestEnv(), ts)
	})

	resp, err := vtctld.CompareTableChecksums(ctx, &vtctldatapb.CompareTableChecksumsRequest{
		Keyspace: "ks", Shard: "-", Table: "t1", WaitTimeout: protoutil.DurationToProto(50 * time.Millisecond),
	})
	require.NoError(t, err)
	require.Len(t, resp.Replicas, 2)
	assert.Equal(t, vtctldatapb.TableChecksumComparison_ERROR, resp.Replicas[0].Result)
	assert.Contains(t, resp.Replicas[0].Reason, "deadline exceeded")
	assert.Equal(t, vtctldatapb.TableChecksumComparison_MATCH, resp.Replicas[1].Result, resp.Replicas[1].Reason)
	tmc.mu.Lock()
	defer tmc.mu.Unlock()
	assert.Equal(t, 1, tmc.calls["zone1-0000000101"], "the lagging replica was waited for again")
	assert.Equal(t, 2, tmc.calls["zone1-0000000102"])
}

// blockingTMC turns a checksumTMC capture that never returns into one that
// returns when its context ends, as a real client does.
type blockingTMC struct{ *checksumTMC }

func (c *blockingTMC) MaintainedCapture(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.MaintainedCaptureRequest) (*tabletmanagerdatapb.MaintainedCaptureResponse, error) {
	type result struct {
		r   *tabletmanagerdatapb.MaintainedCaptureResponse
		err error
	}
	ch := make(chan result, 1)
	go func() {
		r, err := c.checksumTMC.MaintainedCapture(ctx, tablet, req)
		ch <- result{r, err}
	}()
	select {
	case r := <-ch:
		return r.r, r.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestChecksumTargetAndPastTarget(t *testing.T) {
	sid, err := replication.ParseSID(testChecksumUUID)
	require.NoError(t, err)
	other := "8e2b9a2e-71ca-11e1-9e33-c80aa9429562"
	target, err := checksumTarget(checksumSeqPos(10), sid, 0)
	require.NoError(t, err)
	assert.Equal(t, checksumSeqPos(10), replication.EncodePosition(target))
	ahead, err := checksumTarget(checksumSeqPos(10), sid, 5)
	require.NoError(t, err)
	assert.Equal(t, checksumSeqPos(15), replication.EncodePosition(ahead))

	pos := func(s string) replication.Position {
		p, err := replication.DecodePosition(s)
		require.NoError(t, err)
		return p
	}
	assert.EqualValues(t, 0, pastTarget(target, pos(checksumSeqPos(10)), sid), "at the target")
	assert.EqualValues(t, 0, pastTarget(target, pos(checksumSeqPos(9)), sid), "behind the target")
	assert.EqualValues(t, 3, pastTarget(target, pos(checksumSeqPos(13)), sid))
	assert.EqualValues(t, 0, pastTarget(target, pos(checksumSeqPos(13)+","+other+":1"), sid), "an errant GTID")
}
