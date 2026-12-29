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
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/protoutil"
	"vitess.io/vitess/go/trace"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/vterrors"

	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

const (
	// defaultChecksumWaitTimeout bounds how long each tablet may take to
	// reach the compared position.
	defaultChecksumWaitTimeout = 10 * time.Second
	// checksumCompareAttempts is how many positions CompareTableChecksums
	// tries before it reports the tablets it couldn't capture at one.
	checksumCompareAttempts = 3
)

// tableChecksumValue is a table checksum as a tablet's MaintainedCapture
// returns it: the JSON form of the checksum maintainer's Snapshot.
type tableChecksumValue struct {
	HashVersion     int      `json:"hash_version"`
	Sum             string   `json:"sum"`
	Rows            int64    `json:"rows"`
	Coverage        string   `json:"coverage"`
	ExcludedColumns []string `json:"excluded_columns"`
	BucketColumn    string   `json:"bucket_column"`
	BucketWidth     uint64   `json:"bucket_width"`
	HashBuckets     uint64   `json:"hash_buckets"`
	Buckets         []struct {
		Lo   string `json:"lo"`
		Hi   string `json:"hi"`
		Sum  string `json:"sum"`
		Rows int64  `json:"rows"`
	} `json:"buckets"`
}

// buckets describes how v splits rows into buckets.
func (v tableChecksumValue) buckets() string {
	switch {
	case v.HashBuckets > 0:
		return v.BucketColumn
	case v.BucketWidth > 0:
		return fmt.Sprintf("%s, width %d", v.BucketColumn, v.BucketWidth)
	}
	return "none"
}

// tableChecksumCapture is one tablet's checksum at a position.
type tableChecksumCapture struct {
	alias *topodatapb.TabletAlias
	pos   replication.Position
	value tableChecksumValue
	err   error
}

func (c *tableChecksumCapture) proto() *vtctldatapb.TableChecksum {
	if c.err != nil {
		return &vtctldatapb.TableChecksum{TabletAlias: c.alias}
	}
	return &vtctldatapb.TableChecksum{
		TabletAlias:     c.alias,
		Position:        replication.EncodePosition(c.pos),
		Sum:             c.value.Sum,
		Rows:            c.value.Rows,
		Coverage:        c.value.Coverage,
		ExcludedColumns: c.value.ExcludedColumns,
		BucketColumn:    c.value.BucketColumn,
		BucketWidth:     c.value.BucketWidth,
	}
}

func decodeTableChecksum(alias *topodatapb.TabletAlias, resp *tabletmanagerdatapb.MaintainedCaptureResponse) *tableChecksumCapture {
	c := &tableChecksumCapture{alias: alias}
	if c.pos, c.err = replication.DecodePosition(resp.Position); c.err != nil {
		return c
	}
	c.err = json.Unmarshal(resp.Value, &c.value)
	return c
}

// checksumRPCMargin is how much longer than the wait timeout a call to a
// tablet may take before the comparison gives up on that tablet. A variable
// for tests.
var checksumRPCMargin = 5 * time.Second

// compareTableChecksum compares a replica's checksum with the primary's,
// both captured for the position target.
func compareTableChecksum(target replication.Position, primary, replica *tableChecksumCapture) *vtctldatapb.TableChecksumComparison {
	cmp := &vtctldatapb.TableChecksumComparison{TabletAlias: replica.alias, Checksum: replica.proto()}
	incomparable := func(format string, args ...any) *vtctldatapb.TableChecksumComparison {
		cmp.Result = vtctldatapb.TableChecksumComparison_INCOMPARABLE
		cmp.Reason = fmt.Sprintf(format, args...)
		return cmp
	}
	switch {
	case replica.err != nil:
		cmp.Result = vtctldatapb.TableChecksumComparison_ERROR
		cmp.Reason = replica.err.Error()
		return cmp
	case !replica.pos.Equal(target):
		return incomparable("the replica's checksum is at %s, not at the primary's position %s: the replica has transactions the primary lacks, or was already past the position",
			replication.EncodePosition(replica.pos), replication.EncodePosition(target))
	case replica.value.HashVersion != primary.value.HashVersion:
		return incomparable("the replica hashes rows with version %d, the primary with version %d: upgrade them to the same release",
			replica.value.HashVersion, primary.value.HashVersion)
	case replica.value.Coverage != primary.value.Coverage || !slices.Equal(replica.value.ExcludedColumns, primary.value.ExcludedColumns):
		return incomparable("the replica's coverage (%s, excluding %v) differs from the primary's (%s, excluding %v)",
			replica.value.Coverage, replica.value.ExcludedColumns, primary.value.Coverage, primary.value.ExcludedColumns)
	case replica.value.BucketColumn != primary.value.BucketColumn || replica.value.BucketWidth != primary.value.BucketWidth || replica.value.HashBuckets != primary.value.HashBuckets:
		return incomparable("the replica's buckets (%s) differ from the primary's (%s)", replica.value.buckets(), primary.value.buckets())
	case replica.value.Sum == primary.value.Sum && replica.value.Rows == primary.value.Rows:
		cmp.Result = vtctldatapb.TableChecksumComparison_MATCH
		return cmp
	}
	cmp.Result = vtctldatapb.TableChecksumComparison_MISMATCH
	cmp.BucketDiffs = diffBuckets(primary.value, replica.value)
	return cmp
}

// diffBuckets lists the buckets whose checksums differ, in range order. A
// bucket only one side has is empty on the other.
func diffBuckets(primary, replica tableChecksumValue) []*vtctldatapb.TableChecksumBucketDiff {
	byLo := make(map[string]*vtctldatapb.TableChecksumBucketDiff)
	var order []string
	get := func(lo, hi string) *vtctldatapb.TableChecksumBucketDiff {
		d := byLo[lo]
		if d == nil {
			d = &vtctldatapb.TableChecksumBucketDiff{Lo: lo, Hi: hi}
			byLo[lo] = d
			order = append(order, lo)
		}
		return d
	}
	for _, b := range primary.Buckets {
		d := get(b.Lo, b.Hi)
		d.PrimarySum, d.PrimaryRows = b.Sum, b.Rows
	}
	for _, b := range replica.Buckets {
		d := get(b.Lo, b.Hi)
		d.ReplicaSum, d.ReplicaRows = b.Sum, b.Rows
	}
	// Both lists are in range order; merge them by it.
	slices.SortStableFunc(order, func(a, b string) int { return compareIntStrings(a, b) })
	var diffs []*vtctldatapb.TableChecksumBucketDiff
	for _, lo := range order {
		if d := byLo[lo]; d.PrimarySum != d.ReplicaSum || d.PrimaryRows != d.ReplicaRows {
			diffs = append(diffs, d)
		}
	}
	return diffs
}

// compareIntStrings orders decimal integers written as strings.
func compareIntStrings(a, b string) int {
	an, bn := len(a) > 0 && a[0] == '-', len(b) > 0 && b[0] == '-'
	switch {
	case an != bn:
		if an {
			return -1
		}
		return 1
	case len(a) != len(b):
		if (len(a) < len(b)) != an {
			return -1
		}
		return 1
	case a == b:
		return 0
	case (a < b) != an:
		return -1
	}
	return 1
}

// CompareTableChecksums is part of the vtctlservicepb.VtctldServer interface.
func (s *VtctldServer) CompareTableChecksums(ctx context.Context, req *vtctldatapb.CompareTableChecksumsRequest) (resp *vtctldatapb.CompareTableChecksumsResponse, err error) {
	span, ctx := trace.NewSpan(ctx, "VtctldServer.CompareTableChecksums")
	defer span.Finish()

	defer panicHandler(&err)

	span.Annotate("keyspace", req.Keyspace)
	span.Annotate("shard", req.Shard)
	span.Annotate("table", req.Table)

	if req.Table == "" {
		return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "a table is required")
	}
	timeout, _, err := protoutil.DurationFromProto(req.WaitTimeout)
	if err != nil {
		return nil, err
	}
	if timeout <= 0 {
		timeout = defaultChecksumWaitTimeout
	}

	si, err := s.ts.GetShard(ctx, req.Keyspace, req.Shard)
	if err != nil {
		return nil, err
	}
	if si.PrimaryAlias == nil {
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "shard %s/%s has no primary", req.Keyspace, req.Shard)
	}
	tablets, err := s.ts.GetTabletMapForShard(ctx, req.Keyspace, req.Shard)
	if err != nil {
		return nil, err
	}
	primary, ok := tablets[topoproto.TabletAliasString(si.PrimaryAlias)]
	if !ok {
		return nil, vterrors.Errorf(vtrpcpb.Code_NOT_FOUND, "primary %s of shard %s/%s is not in the topo", topoproto.TabletAliasString(si.PrimaryAlias), req.Keyspace, req.Shard)
	}
	var replicas []*topo.TabletInfo
	for _, ti := range tablets {
		if ti.Type == topodatapb.TabletType_REPLICA || ti.Type == topodatapb.TabletType_RDONLY {
			replicas = append(replicas, ti)
		}
	}
	slices.SortFunc(replicas, func(a, b *topo.TabletInfo) int {
		return strings.Compare(topoproto.TabletAliasString(a.Alias), topoproto.TabletAliasString(b.Alias))
	})

	key := "checksum/" + req.Table
	// rpcTimeout bounds each call to a tablet: a tablet that is down, but
	// still in the topo, must not hold up the others' results.
	rpcTimeout := timeout + checksumRPCMargin
	capture := func(ti *topo.TabletInfo, pos string) *tableChecksumCapture {
		ctx, cancel := context.WithTimeout(ctx, rpcTimeout)
		defer cancel()
		r, err := s.tmc.MaintainedCapture(ctx, ti.Tablet, &tabletmanagerdatapb.MaintainedCaptureRequest{
			Key: key, Position: pos, Timeout: protoutil.DurationToProto(timeout),
		})
		if err != nil {
			return &tableChecksumCapture{alias: ti.Alias, err: err}
		}
		return decodeTableChecksum(ti.Alias, r)
	}
	// lead is how many of the primary's next transactions the target
	// includes beyond its executed GTIDs.
	var lead int64
	// timedOut holds, by index into the tablets, the replicas whose capture
	// timed out. A later attempt reports the same error rather than wait
	// for them again: a replica that lags by more than the wait timeout,
	// or is down, rarely catches up in the seconds between attempts.
	timedOut := make(map[int]*tableChecksumCapture)
	for attempt := 1; ; attempt++ {
		// No tablet's checksum is past the primary's executed GTIDs. But
		// the primary's own checksum, and a fast replica's, can get there
		// in the moment before a capture request arrives. After an
		// attempt where one did, the target includes the primary's next
		// transactions, enough to stay ahead of them, and every tablet
		// waits for those to commit.
		statusCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
		status, err := s.tmc.PrimaryStatus(statusCtx, primary.Tablet)
		cancel()
		if err != nil {
			return nil, vterrors.Wrapf(err, "primary status of %s", topoproto.TabletAliasString(primary.Alias))
		}
		sid, err := replication.ParseSID(status.ServerUuid)
		if err != nil {
			return nil, vterrors.Wrapf(err, "server UUID of the primary %s", topoproto.TabletAliasString(primary.Alias))
		}
		target, err := checksumTarget(status.Position, sid, lead)
		if err != nil {
			return nil, vterrors.Wrapf(err, "position of the primary %s", topoproto.TabletAliasString(primary.Alias))
		}
		pos := replication.EncodePosition(target)

		captures := make([]*tableChecksumCapture, len(replicas)+1)
		var wg sync.WaitGroup
		for i, ti := range append([]*topo.TabletInfo{primary}, replicas...) {
			if c := timedOut[i]; c != nil {
				captures[i] = c
				continue
			}
			wg.Go(func() { captures[i] = capture(ti, pos) })
		}
		wg.Wait()
		for i, c := range captures[1:] {
			if vterrors.Code(c.err) == vtrpcpb.Code_DEADLINE_EXCEEDED {
				timedOut[i+1] = c
			}
		}

		p := captures[0]
		if p.err != nil {
			return nil, vterrors.Wrapf(p.err, "checksum of %s on the primary %s", req.Table, topoproto.TabletAliasString(primary.Alias))
		}
		// overshoot is how many transactions past the target the furthest
		// tablet was.
		overshoot := pastTarget(target, p.pos, sid)
		resp = &vtctldatapb.CompareTableChecksumsResponse{Primary: p.proto()}
		for _, r := range captures[1:] {
			c := compareTableChecksum(target, p, r)
			if c.Result == vtctldatapb.TableChecksumComparison_INCOMPARABLE {
				overshoot = max(overshoot, pastTarget(target, r.pos, sid))
			}
			resp.Replicas = append(resp.Replicas, c)
		}
		if overshoot == 0 || attempt == checksumCompareAttempts {
			if !p.pos.Equal(target) {
				return nil, vterrors.Errorf(vtrpcpb.Code_UNAVAILABLE, "the primary's checksum moved past each of %d positions before it could be captured", attempt)
			}
			return resp, nil
		}
		lead = 2 * (lead + overshoot)
	}
}

// checksumTarget returns the position a comparison captures every tablet at:
// the primary's executed GTIDs, plus the next lead transactions the primary,
// whose server UUID is sid, will commit.
func checksumTarget(position string, sid replication.SID, lead int64) (replication.Position, error) {
	pos, err := replication.DecodePosition(position)
	if err != nil || lead == 0 {
		return pos, err
	}
	set, ok := pos.GTIDSet.(replication.Mysql56GTIDSet)
	if !ok {
		return replication.Position{}, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "position %s is not a MySQL 5.6 GTID set", position)
	}
	return replication.Position{GTIDSet: set.AddNextGTIDs(sid, lead)}, nil
}

// pastTarget returns how many of the primary's transactions (those of its
// server UUID, sid) a capture at pos has beyond target: the ones it committed
// after the target was read. It returns 0 if pos lacks some of target, or has
// a transaction of another server, as a replica with an errant GTID does: a
// newer target can't help those.
func pastTarget(target, pos replication.Position, sid replication.SID) int64 {
	t, ok1 := target.GTIDSet.(replication.Mysql56GTIDSet)
	p, ok2 := pos.GTIDSet.(replication.Mysql56GTIDSet)
	if !ok1 || !ok2 || !p.Contains(t) {
		return 0
	}
	extra := p.Difference(t)
	for s := range extra {
		if s != sid {
			return 0
		}
	}
	return extra.Count()
}
