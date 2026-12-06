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

package clustermigratesim

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"

	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"

	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/key"
	"vitess.io/vitess/go/vt/mysqlctl/tmutils"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	vttimepb "vitess.io/vitess/go/vt/proto/vttime"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/vindexes"
	"vitess.io/vitess/go/vt/vttablet/tmclient"
)

// RowOp describes a DML mutation recorded in a tablet's simulated binlog.
type RowOp string

const (
	RowOpInsert RowOp = "INSERT"
	RowOpUpdate RowOp = "UPDATE"
	RowOpDelete RowOp = "DELETE"
)

// gtidEntry represents one committed write in a simulated tablet's binlog.
type gtidEntry struct {
	// Pos is the 1-based monotonic GTID sequence on this shard.
	Pos int64

	// Op is INSERT, UPDATE, or DELETE.
	Op RowOp

	// Table is the target table name.
	Table string

	// WriteID is the primary key / globally unique row identifier tracked by the oracle.
	WriteID int64

	// Payload is the row value (empty for DELETE).
	Payload string
}

// simTable stores schema and rows for one table on a SimTablet.
type simTable struct {
	// Name is the table name.
	Name string

	// DDL is the CREATE TABLE statement returned by GetSchema.
	DDL string

	// Rows maps globally unique write ID -> payload.
	Rows map[int64]string

	// DuplicateCount increments if the same write ID is ever written twice directly.
	DuplicateCount int
}

// SimOpenTx models an in-flight write transaction that already passed the
// tabletDenied check before RefreshState ran and has not yet committed.
type SimOpenTx struct {
	// ID is the unique transaction identifier.
	ID int64

	// Cluster is "source" or "target".
	Cluster string

	// Shard is the shard name.
	Shard string

	// Table is the table being written.
	Table string

	// WriteID is the write ID that will be committed when the tx finishes.
	WriteID int64

	// Pinned simulates an idle open transaction that blocks LOCK TABLES READ
	// until unpinned or timed out.
	Pinned bool

	// Committed is true once the transaction has committed into the tablet.
	Committed bool
}

// SimStream models one row in _vt.vreplication on a SimTablet.
type SimStream struct {
	// ID is the stream primary key in _vt.vreplication.
	ID int32

	// Workflow is the VReplication workflow name.
	Workflow string

	// State is "Stopped", "Running", "Copying", or "Error".
	State string

	// Message holds status notes such as "Frozen".
	Message string

	// Pos is the last replicated GTID sequence number from the source shard.
	Pos int64

	// Bls describes the source cluster, keyspace, shard, and table filter.
	Bls *binlogdatapb.BinlogSource

	// Cells is the configured source cell list.
	Cells string

	// TabletTypes is the configured tablet types CSV.
	TabletTypes string

	// TimeUpdated is the virtual Unix timestamp of the last heartbeat/event.
	TimeUpdated int64

	// TimeHeartbeat is the virtual Unix timestamp of the last idle-at-tip heartbeat.
	TimeHeartbeat int64

	// TransactionTimestamp is the virtual Unix timestamp of the last replicated tx.
	TransactionTimestamp int64

	// CopyingTables lists tables still in copy phase (causes _vt.copy_state > 0).
	CopyingTables []string

	// Copying is true while the stream is executing chunked initial copy phase.
	Copying bool

	// ManualCopyStall is set by Nemesis to simulate stalled _vt.copy_state rows
	// without interfering with a real chunked copy phase's CopyingTables state.
	ManualCopyStall bool

	// CopyCursors tracks the last copied primary key ID per table during chunked copy.
	CopyCursors map[string]int64

	// CopiedTables tracks tables whose copy phase has finished on this stream.
	CopiedTables map[string]bool
}

// SimTablet is an in-memory simulation of a Vitess primary vttablet + MySQL.
type SimTablet struct {
	mu sync.Mutex

	// Cluster is "source" or "target".
	Cluster string

	// Keyspace is the Vitess keyspace name.
	Keyspace string

	// Shard is the Vitess shard name.
	Shard string

	// Tablet is the topo Tablet proto for this tablet.
	Tablet *topodatapb.Tablet

	// ts points to this cluster's topo server so RefreshState reads live topo.
	ts *topo.Server

	// tables stores schema and committed rows by table name.
	tables map[string]*simTable

	// gtidLog is the ordered binlog of committed writes on this shard.
	gtidLog []gtidEntry

	// tabletDenied is the in-memory DeniedTables set enforced on writes,
	// updated ONLY when RefreshState succeeds (modeling non-atomic topo vs tablet state).
	tabletDenied map[string]bool

	// openTxs stores in-flight write transactions that passed tabletDenied before RefreshState.
	openTxs map[int64]*SimOpenTx

	// nextStreamID allocates deterministic stream IDs.
	nextStreamID int32

	// streams maps stream ID -> SimStream.
	streams map[int32]*SimStream

	// demoted is true once a newer PRIMARY has been promoted for this shard,
	// causing subsequent writes and VReplication mutations on this stale primary
	// to fail with FAILED_PRECONDITION.
	demoted bool

	// fencingEpochs mirrors TabletManager.fencingEpochs, tracking the highest
	// monotonic fencing epoch observed per scope.
	fencingEpochs map[string]uint64
}

func newSimTablet(cluster, keyspace, shard string, tablet *topodatapb.Tablet, ts *topo.Server) *SimTablet {
	return &SimTablet{
		Cluster:       cluster,
		Keyspace:      keyspace,
		Shard:         shard,
		Tablet:        tablet,
		ts:            ts,
		tables:        make(map[string]*simTable),
		tabletDenied:  make(map[string]bool),
		openTxs:       make(map[int64]*SimOpenTx),
		streams:       make(map[int32]*SimStream),
		fencingEpochs: make(map[string]uint64),
	}
}

// checkFencingToken enforces server-side monotonic fencing tokens identically
// to real TabletManager.checkFencingToken, including authoritative topo lookup
// so freshly reparented primaries also reject delayed zombie packets.
func (t *SimTablet) checkFencingToken(ctx context.Context) error {
	tok, ok := tmclient.FencingTokenFromContext(ctx)
	if !ok {
		return nil
	}
	t.mu.Lock()
	cached := t.fencingEpochs[tok.Scope]
	t.mu.Unlock()
	if tok.Epoch < cached {
		return vterrors.Errorf(vtrpcpb.Code_ABORTED,
			"sim: fencing token stale on %s/%s for %q: epoch %d < high-water %d",
			t.Cluster, t.Shard, tok.Scope, tok.Epoch, cached)
	}
	highWater := cached
	if t.ts != nil {
		raw, _, err := t.ts.GetMetadataWithVersion(ctx, tok.Scope)
		switch {
		case err == nil:
			topoEpoch, parseErr := strconv.ParseUint(strings.TrimSpace(raw), 10, 64)
			if parseErr != nil {
				return vterrors.Wrapf(parseErr, "sim: invalid fencing epoch %q in topo for %q", raw, tok.Scope)
			}
			if topoEpoch > highWater {
				highWater = topoEpoch
			}
		case topo.IsErrType(err, topo.NoNode):
		default:
			return vterrors.Wrapf(err, "sim: failed to verify fencing epoch for %q", tok.Scope)
		}
	}
	t.mu.Lock()
	if existing := t.fencingEpochs[tok.Scope]; existing > highWater {
		highWater = existing
	}
	if tok.Epoch < highWater {
		t.fencingEpochs[tok.Scope] = highWater
		t.mu.Unlock()
		return vterrors.Errorf(vtrpcpb.Code_ABORTED,
			"sim: fencing token stale on %s/%s for %q: epoch %d < high-water %d",
			t.Cluster, t.Shard, tok.Scope, tok.Epoch, highWater)
	}
	if tok.Epoch > highWater {
		highWater = tok.Epoch
	}
	t.fencingEpochs[tok.Scope] = highWater
	t.mu.Unlock()
	return nil
}

func (t *SimTablet) cloneForReparent(newTablet *topodatapb.Tablet) *SimTablet {
	t.mu.Lock()
	defer t.mu.Unlock()
	cp := newSimTablet(t.Cluster, t.Keyspace, t.Shard, newTablet, t.ts)
	cp.nextStreamID = t.nextStreamID
	cp.gtidLog = append(cp.gtidLog, t.gtidLog...)
	for name, tbl := range t.tables {
		rows := make(map[int64]string, len(tbl.Rows))
		maps.Copy(rows, tbl.Rows)
		cp.tables[name] = &simTable{
			Name:           tbl.Name,
			DDL:            tbl.DDL,
			Rows:           rows,
			DuplicateCount: tbl.DuplicateCount,
		}
	}
	// Do NOT copy uncommitted openTxs onto the promoted primary: in real MySQL
	// an unplanned/planned reparent rolls back uncommitted transactions on the
	// demoted primary rather than transferring open connections to the new primary.
	for id, st := range t.streams {
		stCopy := *st
		if st.Bls != nil {
			stCopy.Bls = proto.Clone(st.Bls).(*binlogdatapb.BinlogSource)
		}
		if len(st.CopyingTables) > 0 {
			stCopy.CopyingTables = append([]string(nil), st.CopyingTables...)
		}
		if len(st.CopyCursors) > 0 {
			stCopy.CopyCursors = make(map[string]int64, len(st.CopyCursors))
			maps.Copy(stCopy.CopyCursors, st.CopyCursors)
		}
		if len(st.CopiedTables) > 0 {
			stCopy.CopiedTables = make(map[string]bool, len(st.CopiedTables))
			maps.Copy(stCopy.CopiedTables, st.CopiedTables)
		}
		cp.streams[id] = &stCopy
	}
	return cp
}

// CreateTable creates a table if it does not already exist.
func (t *SimTablet) CreateTable(name, ddl string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, exists := t.tables[name]; exists {
		return
	}
	if ddl == "" {
		ddl = fmt.Sprintf("CREATE TABLE `%s` (`id` bigint NOT NULL, `payload` varchar(255), PRIMARY KEY (`id`))", name)
	}
	t.tables[name] = &simTable{
		Name: name,
		DDL:  ddl,
		Rows: make(map[int64]string),
	}
}

// DropTable removes a table if it exists.
func (t *SimTablet) DropTable(name string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.tables, name)
}

// HasTable reports whether the table exists on this tablet.
func (t *SimTablet) HasTable(name string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	_, ok := t.tables[name]
	return ok
}

// TableNames returns a sorted slice of existing user table names.
func (t *SimTablet) TableNames() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	names := make([]string, 0, len(t.tables))
	for name := range t.tables {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// IsDenied reports whether table is currently denied in memory on this tablet.
func (t *SimTablet) IsDenied(table string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.tabletDenied[table]
}

// SetManualDeniedForTest toggles in-memory DeniedTables on this tablet for
// tests exercising real vtgate buffering right across a SwitchTraffic cutover.
func (t *SimTablet) SetManualDeniedForTest(table string, denied bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if denied {
		t.tabletDenied[table] = true
	} else {
		delete(t.tabletDenied, table)
	}
}

// Write attempts a direct client INSERT to table. It fails with the exact
// Vitess DeniedTables error string when tabletDenied blocks the table.
func (t *SimTablet) Write(table string, writeID int64, payload string) error {
	return t.Mutate(RowOpInsert, table, writeID, payload)
}

// MarkDemoted marks this tablet as a demoted former primary so subsequent
// mutating RPCs and direct writes fail like a real read-only demoted tablet.
func (t *SimTablet) MarkDemoted() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.demoted = true
}

// IsDemoted reports whether this tablet has been demoted by a reparent.
func (t *SimTablet) IsDemoted() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.demoted
}

func (t *SimTablet) checkNotDemoted() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.demoted {
		return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"sim: tablet %s on %s/%s is demoted (not primary)", t.Tablet.Hostname, t.Cluster, t.Shard)
	}
	return nil
}

// ReadRow reads the current committed value for rowID in table.
// When enforcePrimary is true, it rejects reads against demoted or DeniedTables
// primaries just like a real Vitess vttablet.
func (t *SimTablet) ReadRow(table string, rowID int64, enforcePrimary bool) (val string, exists bool, err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if enforcePrimary {
		if t.demoted {
			return "", false, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
				"sim: tablet %s on %s/%s is demoted (not primary)", t.Tablet.Hostname, t.Cluster, t.Shard)
		}
		if t.tabletDenied[table] {
			return "", false, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
				"disallowed due to rule: enforce denied tables (table=%s)", table)
		}
	}
	tbl, ok := t.tables[table]
	if !ok {
		return "", false, vterrors.Errorf(vtrpcpb.Code_NOT_FOUND, "table %s does not exist on %s/%s", table, t.Cluster, t.Shard)
	}
	v, present := tbl.Rows[rowID]
	return v, present, nil
}

// SetStreamError forces matching workflow streams into State="Error" to model
// transient VReplication failures (e.g., network reset or source reparent).
func (t *SimTablet) SetStreamError(workflow, msg string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	changed := false
	for _, st := range t.streams {
		if st.Workflow == workflow && st.State == "Running" {
			st.State = "Error"
			st.Message = msg
			changed = true
		}
	}
	return changed
}

// ClearStreamError recovers any Error streams back to Running.
func (t *SimTablet) ClearStreamError(workflow string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	changed := false
	for _, st := range t.streams {
		if (workflow == "" || st.Workflow == workflow) && st.State == "Error" {
			st.State = "Running"
			st.Message = ""
			changed = true
		}
	}
	return changed
}

// Mutate attempts a direct client INSERT, UPDATE, or DELETE on table.
func (t *SimTablet) Mutate(op RowOp, table string, rowID int64, payload string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.demoted {
		return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"sim: tablet %s on %s/%s is demoted (not primary)", t.Tablet.Hostname, t.Cluster, t.Shard)
	}
	if t.tabletDenied[table] {
		return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"disallowed due to rule: enforce denied tables (table=%s)", table)
	}
	return t.commitLocked(op, table, rowID, payload, false)
}

// BeginOpenTx starts an in-flight write tx if table is NOT currently denied.
// Once started, this tx can still commit even if RefreshState later sets tabletDenied
// (until LOCK TABLES READ drains it), modeling real pooled-connection races.
func (t *SimTablet) BeginOpenTx(txID int64, table string, writeID int64, pinned bool) (*SimOpenTx, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.demoted {
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"sim: tablet %s on %s/%s is demoted (not primary)", t.Tablet.Hostname, t.Cluster, t.Shard)
	}
	if t.tabletDenied[table] {
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"disallowed due to rule: enforce denied tables (table=%s)", table)
	}
	if _, ok := t.tables[table]; !ok {
		return nil, vterrors.Errorf(vtrpcpb.Code_NOT_FOUND, "table %s does not exist", table)
	}
	tx := &SimOpenTx{
		ID:      txID,
		Cluster: t.Cluster,
		Shard:   t.Shard,
		Table:   table,
		WriteID: writeID,
		Pinned:  pinned,
	}
	t.openTxs[txID] = tx
	return tx, nil
}

// CommitOpenTx commits an open transaction into the tablet's binlog and table.
func (t *SimTablet) CommitOpenTx(txID int64) (bool, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	tx, ok := t.openTxs[txID]
	if !ok {
		return false, nil
	}
	delete(t.openTxs, txID)
	if tx.Committed {
		return false, nil
	}
	if err := t.commitLocked(RowOpInsert, tx.Table, tx.WriteID, fmt.Sprintf("tx-%d", tx.WriteID), false); err != nil {
		return false, err
	}
	tx.Committed = true
	return true, nil
}

// AbortOpenTx drops an open transaction without committing.
func (t *SimTablet) AbortOpenTx(txID int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.openTxs, txID)
}

func (t *SimTablet) commitLocked(op RowOp, table string, writeID int64, payload string, fromVRepl bool) error {
	tbl, ok := t.tables[table]
	if !ok {
		return vterrors.Errorf(vtrpcpb.Code_NOT_FOUND, "table %s does not exist on %s/%s", table, t.Cluster, t.Shard)
	}
	if op == "" {
		op = RowOpInsert
	}
	switch op {
	case RowOpInsert:
		if _, exists := tbl.Rows[writeID]; exists {
			if fromVRepl {
				// Model real MySQL Error 1062 on duplicate PK replay so
				// wrong-GTID reverse/forward stream bugs are never masked.
				return vterrors.Errorf(vtrpcpb.Code_ALREADY_EXISTS,
					"Duplicate entry '%d' for key '%s.PRIMARY' during VReplication replay", writeID, table)
			}
			tbl.DuplicateCount++
		}
		tbl.Rows[writeID] = payload
	case RowOpUpdate:
		tbl.Rows[writeID] = payload
	case RowOpDelete:
		delete(tbl.Rows, writeID)
	}
	pos := int64(len(t.gtidLog) + 1)
	t.gtidLog = append(t.gtidLog, gtidEntry{
		Pos:     pos,
		Op:      op,
		Table:   table,
		WriteID: writeID,
		Payload: payload,
	})
	return nil
}

// PrimaryPositionString returns the current simulated GTID string.
func (t *SimTablet) PrimaryPositionString() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return formatSimGTID(int64(len(t.gtidLog)))
}

// SnapshotRows returns a copy of committed write IDs across all tables (or one table if non-empty).
func (t *SimTablet) SnapshotRows(table string) map[int64]string {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make(map[int64]string)
	for name, tbl := range t.tables {
		if table != "" && name != table {
			continue
		}
		maps.Copy(out, tbl.Rows)
	}
	return out
}

// DuplicateWrites returns the total direct duplicate-write count across tables.
func (t *SimTablet) DuplicateWrites() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	total := 0
	for _, tbl := range t.tables {
		total += tbl.DuplicateCount
	}
	return total
}

// HasRunningStream reports whether any VReplication stream is currently Running.
func (t *SimTablet) HasRunningStream() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, st := range t.streams {
		if st.State == "Running" {
			return true
		}
	}
	return false
}

// StreamsSnapshot returns a copy of all VReplication streams on this tablet.
func (t *SimTablet) StreamsSnapshot() []SimStream {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]SimStream, 0, len(t.streams))
	for _, st := range t.streams {
		cp := *st
		out = append(out, cp)
	}
	slices.SortFunc(out, func(a, b SimStream) int {
		return int(a.ID - b.ID)
	})
	return out
}

func formatSimGTID(pos int64) string {
	return fmt.Sprintf("SimGTID/1-%d", pos)
}

func parseSimGTID(pos string) (int64, error) {
	pos = strings.TrimSpace(pos)
	if pos == "" {
		return 0, nil
	}
	after, ok := strings.CutPrefix(pos, "SimGTID/1-")
	if !ok {
		return 0, fmt.Errorf("sim: invalid GTID %q", pos)
	}
	return strconv.ParseInt(after, 10, 64)
}

// DelayedPacket models a destructive tablet RPC that already passed
// client-side checkLocks() and entered the network, then was delayed in flight
// until after the caller's lock lease expired and another operator took over.
type DelayedPacket struct {
	// Op is the intercepted RPC operation name (e.g. DropTable, VReplicationExec).
	Op string

	// Cluster is the target tablet cluster ("source" or "target").
	Cluster string

	// Shard is the target shard name.
	Shard string

	// Token carries the original wire FencingToken (zero if unfenced/Buggify).
	Token tmclient.FencingToken

	// Deliver executes the intercepted RPC directly on the target tablet.
	Deliver func(ctx context.Context) error
}

// SimTMClient implements tmclient.TabletManagerClient over in-memory SimTablets
// with deterministic fault injection, virtual out-of-order packet delay queue,
// and real VReplication replay.
type SimTMClient struct {
	tmclient.TabletManagerClient

	mu              sync.RWMutex
	tablets         map[string]*SimTablet // hostname -> SimTablet
	byKey           map[string]*SimTablet // "cluster/keyspace/shard" -> SimTablet
	faults          *FaultController
	clock           *SimClock
	onDrain         func(tx *SimOpenTx) // optional callback when LOCK TABLES drains an open tx
	delayArmCount   int
	delayFilterOp   string
	delayed         []*DelayedPacket
	chunkedCopySize int
}

// ArmDelayNextDestructiveRPC arms the virtual out-of-order network delay queue
// so the Nth matching destructive tablet RPC (1-based) is intercepted AFTER
// client-side checkLocks(), queued for late out-of-order delivery, and returns
// a simulated network timeout to the caller.
func (c *SimTMClient) ArmDelayNextDestructiveRPC(countdown int, opFilter string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.delayArmCount = countdown
	c.delayFilterOp = opFilter
}

// DisarmDelay disarms future packet interceptions without dropping already
// queued in-flight packets.
func (c *SimTMClient) DisarmDelay() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.delayArmCount = 0
	c.delayFilterOp = ""
}

// PendingDelayedCount returns the number of in-flight zombie packets currently
// held in the virtual out-of-order network queue.
func (c *SimTMClient) PendingDelayedCount() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.delayed)
}

// DeliverDelayedPackets delivers all queued in-flight packets directly to their
// destination tablets with their original wire fencing token (bypassing client
// checkLocks because the packets were already on the wire).
func (c *SimTMClient) DeliverDelayedPackets(ctx context.Context) (delivered int, rejectedByFence int, errs []error) {
	c.mu.Lock()
	pkts := c.delayed
	c.delayed = nil
	c.mu.Unlock()

	for _, pkt := range pkts {
		deliverCtx := ctx
		if pkt.Token.Scope != "" && pkt.Token.Epoch > 0 {
			deliverCtx = tmclient.WithFencingToken(ctx, pkt.Token.Scope, pkt.Token.Epoch)
		}
		err := pkt.Deliver(deliverCtx)
		delivered++
		if err != nil {
			if vterrors.Code(err) == vtrpcpb.Code_ABORTED {
				rejectedByFence++
			}
			errs = append(errs, err)
		}
	}
	return delivered, rejectedByFence, errs
}

func (c *SimTMClient) maybeEnqueueDelayedPacket(ctx context.Context, op, cluster, shard string, deliver func(ctx context.Context) error) error {
	c.mu.Lock()
	if c.delayArmCount <= 0 || (c.delayFilterOp != "" && c.delayFilterOp != op) {
		c.mu.Unlock()
		return nil
	}
	c.delayArmCount--
	if c.delayArmCount > 0 {
		c.mu.Unlock()
		return nil
	}
	tok, _ := tmclient.FencingTokenFromContext(ctx)
	c.delayed = append(c.delayed, &DelayedPacket{
		Op:      op,
		Cluster: cluster,
		Shard:   shard,
		Token:   tok,
		Deliver: deliver,
	})
	c.mu.Unlock()
	return fmt.Errorf("%w: delayed in-flight %s packet on %s/%s queued for out-of-order delivery", ErrInjectedFault, op, cluster, shard)
}

func newSimTMClient(faults *FaultController, clock *SimClock) *SimTMClient {
	return &SimTMClient{
		tablets: make(map[string]*SimTablet),
		byKey:   make(map[string]*SimTablet),
		faults:  faults,
		clock:   clock,
	}
}

func (c *SimTMClient) registerTablet(t *SimTablet) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.tablets[t.Tablet.Hostname] = t
	if t.Tablet.Type == topodatapb.TabletType_PRIMARY {
		c.byKey[t.Cluster+"/"+t.Keyspace+"/"+t.Shard] = t
	}
}

func (c *SimTMClient) resolveTablet(tablet *topodatapb.Tablet) (*SimTablet, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if tablet == nil {
		return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "sim: nil tablet")
	}
	t := c.tablets[tablet.Hostname]
	if t == nil {
		return nil, vterrors.Errorf(vtrpcpb.Code_NOT_FOUND, "sim: unknown tablet %s", tablet.Hostname)
	}
	return t, nil
}

func (c *SimTMClient) peerTabletFor(dst *SimTablet, sourceKeyspace, sourceShard string) *SimTablet {
	c.mu.RLock()
	defer c.mu.RUnlock()
	peerCluster := "source"
	if dst.Cluster == "source" {
		peerCluster = "target"
	}
	if sourceKeyspace == "" {
		sourceKeyspace = dst.Keyspace
	}
	return c.byKey[peerCluster+"/"+sourceKeyspace+"/"+sourceShard]
}

// StepStream replays up to maxEvents (<=0 means all available) from the source
// shard's binlog into dst's stream, executing chunked copy-phase (_vt.copy_state)
// and in_keyrange filtering when configured. Returns number of rows/events applied.
func (c *SimTMClient) StepStream(dst *SimTablet, streamID int32, maxEvents int) (int, error) {
	totalApplied := 0
	remaining := maxEvents
	for {
		dst.mu.Lock()
		st := dst.streams[streamID]
		if st == nil {
			dst.mu.Unlock()
			return totalApplied, fmt.Errorf("sim: stream %d not found on %s/%s", streamID, dst.Cluster, dst.Shard)
		}
		if st.State != "Running" {
			dst.mu.Unlock()
			return totalApplied, nil
		}
		sourceKeyspace := dst.Keyspace
		sourceShard := dst.Shard
		if st.Bls != nil {
			if st.Bls.Keyspace != "" {
				sourceKeyspace = st.Bls.Keyspace
			}
			if st.Bls.Shard != "" {
				sourceShard = st.Bls.Shard
			}
		}
		isCopying := st.Copying && len(st.CopyingTables) > 0
		dst.mu.Unlock()

		src := c.peerTabletFor(dst, sourceKeyspace, sourceShard)
		if src == nil {
			return totalApplied, fmt.Errorf("sim: peer tablet %s not found for %s/%s", sourceShard, dst.Cluster, dst.Shard)
		}

		if isCopying {
			n, moreCopy, err := c.stepCopyChunk(src, dst, streamID)
			totalApplied += n
			if err != nil {
				return totalApplied, err
			}
			if maxEvents > 0 {
				remaining--
				if remaining <= 0 {
					return totalApplied, nil
				}
			}
			if moreCopy {
				continue
			}
			// Copy phase finished; continue to stream any remaining binlog events if maxEvents <= 0 or remaining > 0.
		}

		n, err := c.stepBinlogEvents(src, dst, streamID, remaining)
		totalApplied += n
		return totalApplied, err
	}
}

// stepCopyChunk faithfully models Vitess vcopier + vplayer catch-up-between-chunks:
//  1. Snapshot source rows > lastPK for the active copying table at sourceTip.
//  2. Replay any concurrent binlog events in (st.Pos, sourceTip] ONLY for already-copied
//     tables and already-copied PKs (<= lastPK) on the active table.
//  3. Copy up to chunkedCopySize rows > lastPK matching in_keyrange into dst.
//  4. Advance st.Pos = sourceTip and pop the table when exhausted.
func (c *SimTMClient) stepCopyChunk(src, dst *SimTablet, streamID int32) (applied int, moreCopy bool, err error) {
	dst.mu.Lock()
	st := dst.streams[streamID]
	if st == nil || st.State != "Running" || !st.Copying || len(st.CopyingTables) == 0 {
		dst.mu.Unlock()
		return 0, false, nil
	}
	tbl := st.CopyingTables[0]
	lastPK, hasCursor := st.CopyCursors[tbl]
	if !hasCursor {
		lastPK = -1
	}
	startPos := st.Pos
	filter := st.Bls.GetFilter()
	copiedSet := make(map[string]bool, len(st.CopiedTables))
	maps.Copy(copiedSet, st.CopiedTables)
	dst.mu.Unlock()

	chunkSize := c.chunkedCopySize
	if chunkSize <= 0 {
		chunkSize = 2
	}

	type kvRow struct {
		id  int64
		val string
	}
	src.mu.Lock()
	snapPos := int64(len(src.gtidLog))
	var catchup []gtidEntry
	if startPos > 0 && startPos < snapPos {
		catchup = append(catchup, src.gtidLog[startPos:snapPos]...)
	}
	var pendingRows []kvRow
	if srcTbl := src.tables[tbl]; srcTbl != nil {
		for id, val := range srcTbl.Rows {
			if id > lastPK && filterMatchesRow(filter, tbl, id) {
				pendingRows = append(pendingRows, kvRow{id: id, val: val})
			}
		}
	}
	src.mu.Unlock()

	slices.SortFunc(pendingRows, func(a, b kvRow) int {
		if a.id < b.id {
			return -1
		}
		if a.id > b.id {
			return 1
		}
		return 0
	})

	moreRowsInTable := len(pendingRows) > chunkSize
	if moreRowsInTable {
		pendingRows = pendingRows[:chunkSize]
	}

	now := c.clock.Now().Unix()
	dst.mu.Lock()
	defer dst.mu.Unlock()
	st = dst.streams[streamID]
	if st == nil || st.State != "Running" || !st.Copying || len(st.CopyingTables) == 0 {
		return 0, false, nil
	}
	if startPos > snapPos {
		st.State = "Error"
		st.Message = fmt.Sprintf("error: stream pos %d ahead of source tip %d during copy", startPos, snapPos)
		st.TimeUpdated = now
		return 0, false, nil
	}

	// Between-chunk catch-up: apply concurrent binlog events ONLY for already-copied
	// tables and PKs <= lastPK on the current table (exact vcopier/vplayer semantics).
	for _, entry := range catchup {
		if !filterMatchesRow(filter, entry.Table, entry.WriteID) {
			continue
		}
		if !copiedSet[entry.Table] && (entry.Table != tbl || entry.WriteID > lastPK) {
			continue
		}
		if err := dst.commitLocked(entry.Op, entry.Table, entry.WriteID, entry.Payload, true); err != nil {
			st.State = "Error"
			st.Message = fmt.Sprintf("error: copy catchup %v", err)
			st.TimeUpdated = now
			return applied, false, nil
		}
		applied++
	}

	// Copy the next PK chunk from snapshot.
	for _, row := range pendingRows {
		if err := dst.commitLocked(RowOpInsert, tbl, row.id, row.val, true); err != nil {
			st.State = "Error"
			st.Message = fmt.Sprintf("error: copy chunk %v", err)
			st.TimeUpdated = now
			return applied, false, nil
		}
		lastPK = row.id
		applied++
	}

	if st.CopyCursors == nil {
		st.CopyCursors = make(map[string]int64)
	}
	if st.CopiedTables == nil {
		st.CopiedTables = make(map[string]bool)
	}
	st.Pos = snapPos
	st.TimeUpdated = now
	if applied > 0 {
		st.TransactionTimestamp = now
	}
	if moreRowsInTable {
		st.CopyCursors[tbl] = lastPK
		return applied, true, nil
	}
	// Finished this table!
	delete(st.CopyCursors, tbl)
	st.CopiedTables[tbl] = true
	st.CopyingTables = st.CopyingTables[1:]
	if len(st.CopyingTables) == 0 {
		st.Copying = false
		if st.Pos >= snapPos {
			st.TimeHeartbeat = now
		}
		return applied, false, nil
	}
	return applied, true, nil
}

func (c *SimTMClient) stepBinlogEvents(src, dst *SimTablet, streamID int32, maxEvents int) (int, error) {
	dst.mu.Lock()
	st := dst.streams[streamID]
	if st == nil || st.State != "Running" {
		dst.mu.Unlock()
		return 0, nil
	}
	startPos := st.Pos
	filter := st.Bls.GetFilter()
	dst.mu.Unlock()

	src.mu.Lock()
	sourceTip := int64(len(src.gtidLog))
	var entries []gtidEntry
	if startPos < sourceTip {
		avail := src.gtidLog[startPos:]
		if maxEvents > 0 && len(avail) > maxEvents {
			avail = avail[:maxEvents]
		}
		entries = append(entries, avail...)
	}
	src.mu.Unlock()

	now := c.clock.Now().Unix()
	dst.mu.Lock()
	defer dst.mu.Unlock()
	st = dst.streams[streamID]
	if st == nil || st.State != "Running" {
		return 0, nil
	}
	if startPos > sourceTip {
		st.State = "Error"
		st.Message = fmt.Sprintf("error: stream pos %d ahead of source tip %d", startPos, sourceTip)
		st.TimeUpdated = now
		return 0, nil
	}
	applied := 0
	for _, entry := range entries {
		if filterMatchesRow(filter, entry.Table, entry.WriteID) {
			if err := dst.commitLocked(entry.Op, entry.Table, entry.WriteID, entry.Payload, true); err != nil {
				st.State = "Error"
				st.Message = fmt.Sprintf("error: %v", err)
				st.TimeUpdated = now
				return applied, nil
			}
		}
		st.Pos = entry.Pos
		st.TransactionTimestamp = now
		applied++
	}
	st.TimeUpdated = now
	if st.Pos >= sourceTip {
		st.TimeHeartbeat = now
	}
	if !st.Copying && len(st.CopyingTables) > 0 {
		st.CopyingTables = nil
	}
	return applied, nil
}

var (
	simHashOnce  sync.Once
	simHashVdx   vindexes.SingleColumn
	reInKeyRange = regexp.MustCompile(`(?i)in_keyrange\((?:[^)]*,\s*)?'([^']*)'\)`)
)

// SimKeyspaceID computes the exact Vitess hash vindex keyspace ID for rowID,
// matching vtgate's planner and vstreamer's in_keyrange(id, 'hash', ...) filter.
func SimKeyspaceID(rowID int64) []byte {
	simHashOnce.Do(func() {
		v, err := vindexes.CreateVindex("hash", "hash", nil)
		if err != nil {
			panic(err)
		}
		simHashVdx = v.(vindexes.SingleColumn)
	})
	dests, err := simHashVdx.Map(context.Background(), nil, []sqltypes.Value{sqltypes.NewInt64(rowID)})
	if err != nil || len(dests) == 0 {
		return key.Uint64Key(uint64(rowID)).Bytes()
	}
	if ksid, ok := dests[0].(key.DestinationKeyspaceID); ok {
		return []byte(ksid)
	}
	return key.Uint64Key(uint64(rowID)).Bytes()
}

// SimShardForRowID returns the shard name in shards that owns rowID under the
// standard Vitess hash vindex.
func SimShardForRowID(shards []string, rowID int64) string {
	if len(shards) <= 1 {
		if len(shards) == 1 {
			return shards[0]
		}
		return "0"
	}
	ksid := SimKeyspaceID(rowID)
	for _, s := range shards {
		if s == "0" || s == "-" {
			return s
		}
		krs, err := key.ParseShardingSpec(s)
		if err == nil && len(krs) == 1 && key.KeyRangeContains(krs[0], ksid) {
			return s
		}
	}
	return shards[0]
}

func filterMatchesRow(filter *binlogdatapb.Filter, table string, rowID int64) bool {
	if filter == nil || len(filter.Rules) == 0 {
		return true
	}
	for _, r := range filter.Rules {
		if r.Match != table && r.Match != "/.*" {
			continue
		}
		if r.Filter == "" {
			return true
		}
		if m := reInKeyRange.FindStringSubmatch(r.Filter); m != nil {
			krStr := strings.TrimSpace(m[1])
			if krStr == "" || krStr == "-" || krStr == "0" {
				return true
			}
			krs, err := key.ParseShardingSpec(krStr)
			if err != nil || len(krs) != 1 {
				return false
			}
			return key.KeyRangeContains(krs[0], SimKeyspaceID(rowID))
		}
		return true
	}
	return false
}

// RefreshState reloads DeniedTables from this tablet's cluster topo.
func (c *SimTMClient) RefreshState(ctx context.Context, tablet *topodatapb.Tablet) error {
	t, err := c.resolveTablet(tablet)
	if err != nil {
		return err
	}
	if t.Tablet.Type == topodatapb.TabletType_REPLICA || t.Tablet.Type == topodatapb.TabletType_RDONLY {
		if err := c.faults.CheckReplica(t.Cluster, t.Shard, "RefreshState"); err != nil {
			return err
		}
	}
	// Treat REPLICA RefreshState as non-mutating for stepHook/countdowns so
	// RefreshTabletsByShard's parallel PRIMARY+REPLICA fan-out is 100%
	// deterministic (replica failures are still exercised by CheckReplica and
	// random read faults).
	isPrimary := t.Tablet.Type == topodatapb.TabletType_PRIMARY
	if err := c.faults.Check("tmc", t.Cluster, "RefreshState", t.Shard, isPrimary); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	doRefresh := func(dctx context.Context) error {
		if isPrimary {
			if err := t.checkFencingToken(dctx); err != nil {
				return err
			}
		}
		si, err := t.ts.GetShard(dctx, t.Keyspace, t.Shard)
		if err != nil {
			return err
		}
		newDenied := make(map[string]bool)
		for _, tc := range si.TabletControls {
			if tc.TabletType == t.Tablet.Type {
				for _, tbl := range tc.DeniedTables {
					newDenied[tbl] = true
				}
			}
		}
		t.mu.Lock()
		t.tabletDenied = newDenied
		t.mu.Unlock()
		return nil
	}
	if isPrimary {
		if err := c.maybeEnqueueDelayedPacket(ctx, "RefreshState", t.Cluster, t.Shard, doRefresh); err != nil {
			return err
		}
	}
	if err := doRefresh(ctx); err != nil {
		return err
	}
	if isPrimary {
		return c.faults.CheckAfter("tmc", t.Cluster, "RefreshState", t.Shard)
	}
	return nil
}

// GetSchema returns the simulated tablet's current table definitions.
func (c *SimTMClient) GetSchema(ctx context.Context, tablet *topodatapb.Tablet, request *tabletmanagerdatapb.GetSchemaRequest) (*tabletmanagerdatapb.SchemaDefinition, error) {
	t, err := c.resolveTablet(tablet)
	if err != nil {
		return nil, err
	}
	if err := c.faults.Check("tmc", t.Cluster, "GetSchema", t.Shard, false); err != nil {
		return nil, err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	sd := &tabletmanagerdatapb.SchemaDefinition{
		DatabaseSchema: fmt.Sprintf("CREATE DATABASE `vt_%s`", t.Keyspace),
	}
	names := make([]string, 0, len(t.tables))
	for name := range t.tables {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		if len(request.GetTables()) > 0 && !matchesTablePatterns(name, request.GetTables()) {
			continue
		}
		if matchesTablePatterns(name, request.GetExcludeTables()) {
			continue
		}
		tbl := t.tables[name]
		sd.TableDefinitions = append(sd.TableDefinitions, &tabletmanagerdatapb.TableDefinition{
			Name:   tbl.Name,
			Schema: tbl.DDL,
			Type:   tmutils.TableBaseTable,
		})
	}
	return sd, nil
}

func matchesTablePatterns(name string, patterns []string) bool {
	for _, pat := range patterns {
		if pat == name {
			return true
		}
		if len(pat) >= 2 && strings.HasPrefix(pat, "/") && strings.HasSuffix(pat, "/") {
			if re, err := regexp.Compile(pat[1 : len(pat)-1]); err == nil && re.MatchString(name) {
				return true
			}
		}
	}
	return false
}

// ApplySchema applies CREATE TABLE or DROP TABLE statements on the simulated tablet.
func (c *SimTMClient) ApplySchema(ctx context.Context, tablet *topodatapb.Tablet, change *tmutils.SchemaChange) (*tabletmanagerdatapb.SchemaChangeResult, error) {
	t, err := c.resolveTablet(tablet)
	if err != nil {
		return nil, err
	}
	if err := c.faults.Check("tmc", t.Cluster, "ApplySchema", t.Shard, true); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	sqlCopy := change.SQL
	doApply := func(dctx context.Context) error {
		if err := t.checkFencingToken(dctx); err != nil {
			return err
		}
		if err := t.checkNotDemoted(); err != nil {
			return err
		}
		for stmt := range strings.SplitSeq(sqlCopy, ";") {
			sqlStr := strings.TrimSpace(stmt)
			if sqlStr == "" {
				continue
			}
			if name := extractCreateTableName(sqlStr); name != "" {
				t.CreateTable(name, sqlStr)
			} else if name := extractDropTableName(sqlStr); name != "" {
				t.DropTable(name)
			}
		}
		return nil
	}
	if err := c.maybeEnqueueDelayedPacket(ctx, "ApplySchema", t.Cluster, t.Shard, doApply); err != nil {
		return nil, err
	}
	if err := doApply(ctx); err != nil {
		return nil, err
	}
	if aErr := c.faults.CheckAfter("tmc", t.Cluster, "ApplySchema", t.Shard); aErr != nil {
		return nil, aErr
	}
	return &tabletmanagerdatapb.SchemaChangeResult{}, nil
}

// PrimaryPosition returns the tablet's current simulated GTID position.
func (c *SimTMClient) PrimaryPosition(ctx context.Context, tablet *topodatapb.Tablet) (string, error) {
	t, err := c.resolveTablet(tablet)
	if err != nil {
		return "", err
	}
	if err := c.faults.Check("tmc", t.Cluster, "PrimaryPosition", t.Shard, false); err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	return t.PrimaryPositionString(), nil
}

// CreateVReplicationWorkflow creates VReplication streams for a new workflow.
func (c *SimTMClient) CreateVReplicationWorkflow(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.CreateVReplicationWorkflowRequest) (*tabletmanagerdatapb.CreateVReplicationWorkflowResponse, error) {
	t, err := c.resolveTablet(tablet)
	if err != nil {
		return nil, err
	}
	if err := c.faults.Check("tmc", t.Cluster, "CreateVReplicationWorkflow", t.Shard, true); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	reqClone := proto.Clone(req).(*tabletmanagerdatapb.CreateVReplicationWorkflowRequest)
	doCreate := func(dctx context.Context) error {
		if err := t.checkFencingToken(dctx); err != nil {
			return err
		}
		if err := t.checkNotDemoted(); err != nil {
			return err
		}
		now := c.clock.Now().Unix()
		state := "Stopped"
		if reqClone.AutoStart {
			state = "Running"
		}
		t.mu.Lock()
		for _, bls := range reqClone.BinlogSource {
			t.nextStreamID++
			id := t.nextStreamID
			st := &SimStream{
				ID:                   id,
				Workflow:             reqClone.Workflow,
				State:                state,
				Pos:                  0,
				Bls:                  proto.Clone(bls).(*binlogdatapb.BinlogSource),
				Cells:                strings.Join(reqClone.Cells, ","),
				TabletTypes:          strings.Join(tabletTypesStrings(reqClone.TabletTypes), ","),
				TimeUpdated:          now,
				TimeHeartbeat:        now,
				TransactionTimestamp: now,
			}
			if c.chunkedCopySize > 0 {
				var copyTbls []string
				for _, r := range bls.GetFilter().GetRules() {
					if r.Match != "" && r.Match != "/.*" {
						copyTbls = append(copyTbls, r.Match)
					}
				}
				if len(copyTbls) > 0 {
					slices.Sort(copyTbls)
					st.Copying = true
					st.CopyingTables = copyTbls
					st.CopyCursors = make(map[string]int64, len(copyTbls))
					for _, tbl := range copyTbls {
						st.CopyCursors[tbl] = -1
					}
					st.CopiedTables = make(map[string]bool, len(copyTbls))
				}
			}
			t.streams[id] = st
		}
		t.mu.Unlock()
		return nil
	}
	if err := c.maybeEnqueueDelayedPacket(ctx, "CreateVReplicationWorkflow", t.Cluster, t.Shard, doCreate); err != nil {
		return nil, err
	}
	if err := doCreate(ctx); err != nil {
		return nil, err
	}
	if aErr := c.faults.CheckAfter("tmc", t.Cluster, "CreateVReplicationWorkflow", t.Shard); aErr != nil {
		return nil, aErr
	}
	return &tabletmanagerdatapb.CreateVReplicationWorkflowResponse{}, nil
}

// UpdateVReplicationWorkflow updates stream state on the tablet.
func (c *SimTMClient) UpdateVReplicationWorkflow(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.UpdateVReplicationWorkflowRequest) (*tabletmanagerdatapb.UpdateVReplicationWorkflowResponse, error) {
	t, err := c.resolveTablet(tablet)
	if err != nil {
		return nil, err
	}
	if err := c.faults.Check("tmc", t.Cluster, "UpdateVReplicationWorkflow", t.Shard, true); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := t.checkFencingToken(ctx); err != nil {
		return nil, err
	}
	if err := t.checkNotDemoted(); err != nil {
		return nil, err
	}
	now := c.clock.Now().Unix()
	t.mu.Lock()
	for _, st := range t.streams {
		if st.Workflow != req.Workflow {
			continue
		}
		if req.State != nil {
			st.State = req.State.String()
		}
		if req.Message != nil {
			st.Message = *req.Message
		}
		st.TimeUpdated = now
	}
	t.mu.Unlock()
	if aErr := c.faults.CheckAfter("tmc", t.Cluster, "UpdateVReplicationWorkflow", t.Shard); aErr != nil {
		return nil, aErr
	}
	return &tabletmanagerdatapb.UpdateVReplicationWorkflowResponse{}, nil
}

// ReadVReplicationWorkflow returns all streams for req.Workflow on this tablet.
func (c *SimTMClient) ReadVReplicationWorkflow(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.ReadVReplicationWorkflowRequest) (*tabletmanagerdatapb.ReadVReplicationWorkflowResponse, error) {
	t, err := c.resolveTablet(tablet)
	if err != nil {
		return nil, err
	}
	if err := c.faults.Check("tmc", t.Cluster, "ReadVReplicationWorkflow", t.Shard, false); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	resp := &tabletmanagerdatapb.ReadVReplicationWorkflowResponse{
		Workflow: req.Workflow,
	}
	ids := make([]int32, 0, len(t.streams))
	for id, st := range t.streams {
		if st.Workflow == req.Workflow {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	for _, id := range ids {
		st := t.streams[id]
		stateVal := parseVReplState(st.State)
		if st.State == "Running" && st.Copying && len(st.CopyingTables) > 0 {
			stateVal = binlogdatapb.VReplicationWorkflowState_Copying
		}
		resp.Streams = append(resp.Streams, &tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream{
			Id:                   st.ID,
			Bls:                  proto.Clone(st.Bls).(*binlogdatapb.BinlogSource),
			Pos:                  formatSimGTID(st.Pos),
			State:                stateVal,
			Message:              st.Message,
			TimeUpdated:          &vttimepb.Time{Seconds: st.TimeUpdated},
			TimeHeartbeat:        &vttimepb.Time{Seconds: st.TimeHeartbeat},
			TransactionTimestamp: &vttimepb.Time{Seconds: st.TransactionTimestamp},
		})
	}
	return resp, nil
}

// ReadVReplicationWorkflows returns all workflows matching req on this tablet.
func (c *SimTMClient) ReadVReplicationWorkflows(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.ReadVReplicationWorkflowsRequest) (*tabletmanagerdatapb.ReadVReplicationWorkflowsResponse, error) {
	t, err := c.resolveTablet(tablet)
	if err != nil {
		return nil, err
	}
	if err := c.faults.Check("tmc", t.Cluster, "ReadVReplicationWorkflows", t.Shard, false); err != nil {
		return nil, err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	byWf := make(map[string]*tabletmanagerdatapb.ReadVReplicationWorkflowResponse)
	ids := make([]int32, 0, len(t.streams))
	for id := range t.streams {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		st := t.streams[id]
		if len(req.GetIncludeWorkflows()) > 0 && !slices.Contains(req.GetIncludeWorkflows(), st.Workflow) {
			continue
		}
		if slices.Contains(req.GetExcludeWorkflows(), st.Workflow) {
			continue
		}
		wfResp, ok := byWf[st.Workflow]
		if !ok {
			wfResp = &tabletmanagerdatapb.ReadVReplicationWorkflowResponse{Workflow: st.Workflow}
			byWf[st.Workflow] = wfResp
		}
		wfResp.Streams = append(wfResp.Streams, &tabletmanagerdatapb.ReadVReplicationWorkflowResponse_Stream{
			Id:                   st.ID,
			Bls:                  proto.Clone(st.Bls).(*binlogdatapb.BinlogSource),
			Pos:                  formatSimGTID(st.Pos),
			State:                parseVReplState(st.State),
			Message:              st.Message,
			TimeUpdated:          &vttimepb.Time{Seconds: st.TimeUpdated},
			TimeHeartbeat:        &vttimepb.Time{Seconds: st.TimeHeartbeat},
			TransactionTimestamp: &vttimepb.Time{Seconds: st.TransactionTimestamp},
		})
	}
	names := make([]string, 0, len(byWf))
	for name := range byWf {
		names = append(names, name)
	}
	slices.Sort(names)
	out := &tabletmanagerdatapb.ReadVReplicationWorkflowsResponse{}
	for _, name := range names {
		out.Workflows = append(out.Workflows, byWf[name])
	}
	return out, nil
}

// VReplicationWaitForPos catches up the stream to targetPos (unless faulted/stopped).
func (c *SimTMClient) VReplicationWaitForPos(ctx context.Context, tablet *topodatapb.Tablet, id int32, pos string) error {
	t, err := c.resolveTablet(tablet)
	if err != nil {
		return err
	}
	if err := c.faults.Check("tmc", t.Cluster, "VReplicationWaitForPos", t.Shard, true); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := t.checkNotDemoted(); err != nil {
		return err
	}
	targetSeq, err := parseSimGTID(pos)
	if err != nil {
		return err
	}
	t.mu.Lock()
	st := t.streams[id]
	if st == nil {
		t.mu.Unlock()
		return vterrors.Errorf(vtrpcpb.Code_NOT_FOUND, "sim: stream %d missing", id)
	}
	curPos := st.Pos
	t.mu.Unlock()

	// Advance the stream ONLY up to targetSeq (matching real Vitess
	// VReplicationWaitForPos, which returns the instant Pos >= targetSeq and
	// never drains events past targetSeq).
	if curPos < targetSeq {
		if _, err := c.StepStream(t, id, int(targetSeq-curPos)); err != nil {
			return err
		}
	}
	t.mu.Lock()
	st = t.streams[id]
	if st == nil {
		t.mu.Unlock()
		return vterrors.Errorf(vtrpcpb.Code_NOT_FOUND, "sim: stream %d missing", id)
	}
	if st.Pos < targetSeq {
		stPos := st.Pos
		stState := st.State
		t.mu.Unlock()
		return vterrors.Errorf(vtrpcpb.Code_DEADLINE_EXCEEDED,
			"sim: stream %d on %s/%s at pos %d < target %d (state=%s)", id, t.Cluster, t.Shard, stPos, targetSeq, stState)
	}
	t.mu.Unlock()
	return c.faults.CheckAfter("tmc", t.Cluster, "VReplicationWaitForPos", t.Shard)
}

// VReplicationExec executes _vt.vreplication INSERT/UPDATE/DELETE statements.
func (c *SimTMClient) VReplicationExec(ctx context.Context, tablet *topodatapb.Tablet, query string) (*querypb.QueryResult, error) {
	t, err := c.resolveTablet(tablet)
	if err != nil {
		return nil, err
	}
	if err := c.faults.Check("tmc", t.Cluster, "VReplicationExec", t.Shard, true); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var qr *querypb.QueryResult
	doExec := func(dctx context.Context) error {
		if err := t.checkFencingToken(dctx); err != nil {
			return err
		}
		if err := t.checkNotDemoted(); err != nil {
			return err
		}
		var execErr error
		qr, execErr = c.execVReplSQL(t, query)
		return execErr
	}
	if err := c.maybeEnqueueDelayedPacket(ctx, "VReplicationExec", t.Cluster, t.Shard, doExec); err != nil {
		return nil, err
	}
	if err := doExec(ctx); err != nil {
		return nil, err
	}
	if aErr := c.faults.CheckAfter("tmc", t.Cluster, "VReplicationExec", t.Shard); aErr != nil {
		return nil, aErr
	}
	return qr, nil
}

var (
	reUpdateByID       = regexp.MustCompile(`(?i)update\s+_vt\.vreplication\s+set\s+state\s*=\s*'([^']+)'(?:,\s*message\s*=\s*'([^']*)')?\s+where\s+id\s*=\s*(\d+)`)
	reUpdateByWorkflow = regexp.MustCompile(`(?i)update\s+_vt\.vreplication\s+set\s+state\s*=\s*'([^']+)'(?:,\s*message\s*=\s*'([^']*)')?\s+where\s+(?:db_name\s*=\s*'[^']*'\s+and\s+)?workflow\s*=\s*'([^']+)'`)
	reUpdateCell       = regexp.MustCompile(`(?i)update\s+_vt\.vreplication\s+set\s+cell\s*=\s*'([^']*)'(?:,\s*tablet_types\s*=\s*'([^']*)')?\s+where\s+workflow\s*=\s*'([^']+)'(?:\s+and\s+db_name\s*=\s*'[^']*')?`)
	reDeleteWorkflow   = regexp.MustCompile(`(?i)delete\s+from\s+_vt\.vreplication\s+where\s+(?:db_name\s*=\s*'[^']*'\s+and\s+)?workflow\s*=\s*'([^']+)'`)
	reCreateTable      = regexp.MustCompile("(?i)create\\s+table\\s+(?:if\\s+not\\s+exists\\s+)?(?:`?[^`\\s.]+`?\\.)?`?([a-zA-Z0-9_]+)`?")
	reDropTable        = regexp.MustCompile("(?i)drop\\s+table\\s+(?:if\\s+exists\\s+)?(?:`?[^`\\s.]+`?\\.)?`?([a-zA-Z0-9_]+)`?")
)

func (c *SimTMClient) execVReplSQL(t *SimTablet, query string) (*querypb.QueryResult, error) {
	q := strings.TrimSpace(query)
	lower := strings.ToLower(q)
	now := c.clock.Now().Unix()

	if m := reUpdateByID.FindStringSubmatch(q); m != nil {
		id64, _ := strconv.ParseInt(m[3], 10, 32)
		t.mu.Lock()
		var affected uint64
		if st := t.streams[int32(id64)]; st != nil {
			st.State = m[1]
			st.Message = m[2]
			st.TimeUpdated = now
			affected = 1
		}
		t.mu.Unlock()
		return &querypb.QueryResult{RowsAffected: affected}, nil
	}

	if m := reUpdateByWorkflow.FindStringSubmatch(q); m != nil {
		t.mu.Lock()
		var affected uint64
		for _, st := range t.streams {
			if st.Workflow == m[3] {
				st.State = m[1]
				st.Message = m[2]
				st.TimeUpdated = now
				affected++
			}
		}
		t.mu.Unlock()
		return &querypb.QueryResult{RowsAffected: affected}, nil
	}

	if m := reUpdateCell.FindStringSubmatch(q); m != nil {
		t.mu.Lock()
		var affected uint64
		for _, st := range t.streams {
			if st.Workflow == m[3] {
				st.Cells = m[1]
				st.TabletTypes = m[2]
				affected++
			}
		}
		t.mu.Unlock()
		return &querypb.QueryResult{RowsAffected: affected}, nil
	}

	if m := reDeleteWorkflow.FindStringSubmatch(q); m != nil {
		t.mu.Lock()
		var affected uint64
		for id, st := range t.streams {
			if st.Workflow == m[1] {
				delete(t.streams, id)
				affected++
			}
		}
		t.mu.Unlock()
		return &querypb.QueryResult{RowsAffected: affected}, nil
	}

	if strings.HasPrefix(lower, "insert into _vt.vreplication") {
		return c.execInsertVRepl(t, q, now)
	}

	if strings.HasPrefix(lower, "delete from _vt.copy_state") {
		return &querypb.QueryResult{}, nil
	}

	return nil, fmt.Errorf("sim: unrecognized VReplicationExec SQL: %q", query)
}

func (c *SimTMClient) execInsertVRepl(t *SimTablet, query string, now int64) (*querypb.QueryResult, error) {
	stmt, err := sqlparser.NewTestParser().Parse(query)
	if err != nil {
		return nil, fmt.Errorf("sim: failed to parse vreplication insert %q: %w", query, err)
	}
	ins, ok := stmt.(*sqlparser.Insert)
	if !ok {
		return nil, fmt.Errorf("sim: expected Insert, got %T", stmt)
	}
	rows, ok := ins.Rows.(sqlparser.Values)
	if !ok || len(rows) == 0 {
		return nil, errors.New("sim: expected Values in insert")
	}

	colIdx := make(map[string]int, len(ins.Columns))
	for i, col := range ins.Columns {
		colIdx[strings.ToLower(col.String())] = i
	}
	getStr := func(row sqlparser.ValTuple, col string) string {
		idx, ok := colIdx[col]
		if !ok || idx >= len(row) {
			return ""
		}
		if lit, ok := row[idx].(*sqlparser.Literal); ok {
			return lit.Val
		}
		return sqlparser.String(row[idx])
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	for _, row := range rows {
		wf := getStr(row, "workflow")
		srcText := getStr(row, "source")
		posStr := getStr(row, "pos")
		state := getStr(row, "state")
		if state == "" {
			state = "Stopped"
		}
		cells := getStr(row, "cell")
		tt := getStr(row, "tablet_types")

		bls := &binlogdatapb.BinlogSource{}
		if srcText != "" {
			if err := prototext.Unmarshal([]byte(srcText), bls); err != nil {
				return nil, fmt.Errorf("sim: failed to unmarshal BinlogSource %q: %w", srcText, err)
			}
		}
		posSeq, err := parseSimGTID(posStr)
		if err != nil {
			return nil, err
		}

		t.nextStreamID++
		id := t.nextStreamID
		t.streams[id] = &SimStream{
			ID:                   id,
			Workflow:             wf,
			State:                state,
			Pos:                  posSeq,
			Bls:                  bls,
			Cells:                cells,
			TabletTypes:          tt,
			TimeUpdated:          now,
			TransactionTimestamp: now,
		}
	}
	return &querypb.QueryResult{RowsAffected: uint64(len(rows))}, nil
}

// ExecuteFetchAsDba handles copy_state checks, LOCK TABLES READ drain, and DROP TABLE.
func (c *SimTMClient) ExecuteFetchAsDba(ctx context.Context, tablet *topodatapb.Tablet, usePool bool, req *tabletmanagerdatapb.ExecuteFetchAsDbaRequest) (*querypb.QueryResult, error) {
	t, err := c.resolveTablet(tablet)
	if err != nil {
		return nil, err
	}
	q := strings.TrimSpace(string(req.GetQuery()))
	lower := strings.ToLower(q)

	// Background optimizeCopyStateTable runs in an untracked goroutine; keep it
	// out of FaultController so simulation traces stay 100% deterministic.
	if strings.Contains(lower, "alter table _vt.copy_state") {
		return &querypb.QueryResult{}, nil
	}

	opName := "ExecuteFetchAsDba"
	mutating := true
	switch {
	case strings.HasPrefix(lower, "select count(*) from _vt.copy_state"):
		opName = "CheckCopyState"
		mutating = false
	case strings.HasPrefix(lower, "optimize table _vt.copy_state"),
		strings.HasPrefix(lower, "delete from _vt.vdiff"):
		// Auxiliary background housekeeping (optimizeCopyStateTable runs in a
		// detached goroutine); keep it out of deterministic stepHook/countdowns.
		return &querypb.QueryResult{}, nil
	case strings.HasPrefix(lower, "lock tables"):
		opName = "LockTables"
	case strings.HasPrefix(lower, "drop table"):
		opName = "DropTable"
	}
	if err := c.faults.Check("tmc", t.Cluster, opName, t.Shard, mutating); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if strings.HasPrefix(lower, "select count(*) from _vt.copy_state") {
		t.mu.Lock()
		var copyCount int64
		for _, st := range t.streams {
			copyCount += int64(len(st.CopyingTables))
			if st.ManualCopyStall {
				copyCount++
			}
		}
		t.mu.Unlock()
		res := sqltypes.MakeTestResult(
			sqltypes.MakeTestFields("count(*)", "int64"),
			strconv.FormatInt(copyCount, 10),
		)
		return sqltypes.ResultToProto3(res), nil
	}

	if strings.HasPrefix(lower, "lock tables") {
		// Real Vitess ExecuteFetchAsDba does NOT enforce PRIMARY role; omit
		// checkNotDemoted here so fresh-primary verification in clustermigrate
		// is genuinely tested against mid-switch reparents.
		qr, err := c.drainOpenTxsOnLockTables(t)
		if err != nil {
			return nil, err
		}
		if aErr := c.faults.CheckAfter("tmc", t.Cluster, "LockTables", t.Shard); aErr != nil {
			return nil, aErr
		}
		return qr, nil
	}

	if name := extractDropTableName(q); name != "" {
		doDrop := func(dctx context.Context) error {
			if err := t.checkFencingToken(dctx); err != nil {
				return err
			}
			if err := t.checkNotDemoted(); err != nil {
				return err
			}
			t.DropTable(name)
			return nil
		}
		if err := c.maybeEnqueueDelayedPacket(ctx, "DropTable", t.Cluster, t.Shard, doDrop); err != nil {
			return nil, err
		}
		if err := doDrop(ctx); err != nil {
			return nil, err
		}
		if aErr := c.faults.CheckAfter("tmc", t.Cluster, "DropTable", t.Shard); aErr != nil {
			return nil, aErr
		}
		return &querypb.QueryResult{}, nil
	}

	return &querypb.QueryResult{}, nil
}

// ExecuteMultiFetchAsDba executes multi-statement DBA batches (such as
// SET SESSION lock_wait_timeout = N; LOCK TABLES ... READ; UNLOCK TABLES).
func (c *SimTMClient) ExecuteMultiFetchAsDba(ctx context.Context, tablet *topodatapb.Tablet, usePool bool, req *tabletmanagerdatapb.ExecuteMultiFetchAsDbaRequest) ([]*querypb.QueryResult, error) {
	t, err := c.resolveTablet(tablet)
	if err != nil {
		return nil, err
	}
	rawSQL := strings.TrimSpace(string(req.GetSql()))
	lower := strings.ToLower(rawSQL)
	op := "ExecuteMultiFetchAsDba"
	if strings.Contains(lower, "lock tables") {
		op = "LockTables"
	}
	if err := c.faults.Check("tmc", t.Cluster, op, t.Shard, true); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := t.checkFencingToken(ctx); err != nil {
		return nil, err
	}
	if strings.Contains(lower, "lock tables") {
		// Intentionally do NOT call checkNotDemoted: real vttablet executes
		// LOCK TABLES READ on a demoted replica without error, so CP-1
		// protection must come from clustermigrate's topo primary verification.
		qr, err := c.drainOpenTxsOnLockTables(t)
		if err != nil {
			return nil, err
		}
		if aErr := c.faults.CheckAfter("tmc", t.Cluster, "LockTables", t.Shard); aErr != nil {
			return nil, aErr
		}
		return []*querypb.QueryResult{qr}, nil
	}
	return []*querypb.QueryResult{{}}, nil
}

func (c *SimTMClient) drainOpenTxsOnLockTables(t *SimTablet) (*querypb.QueryResult, error) {
	var drained []*SimOpenTx
	t.mu.Lock()
	if t.demoted {
		// On a demoted read-only tablet, uncommitted open transactions roll back
		// and can never commit into the read-only server.
		clear(t.openTxs)
		t.mu.Unlock()
		return &querypb.QueryResult{}, nil
	}
	// Check if any pinned transaction blocks LOCK TABLES READ.
	for _, tx := range t.openTxs {
		if tx.Pinned {
			t.mu.Unlock()
			return nil, vterrors.Errorf(vtrpcpb.Code_DEADLINE_EXCEEDED,
				"sim: LOCK TABLES READ timed out due to pinned tx %d on %s/%s", tx.ID, t.Cluster, t.Shard)
		}
	}
	// Deterministic drain of all unpinned open transactions.
	txIDs := make([]int64, 0, len(t.openTxs))
	for id := range t.openTxs {
		txIDs = append(txIDs, id)
	}
	slices.Sort(txIDs)
	for _, id := range txIDs {
		tx := t.openTxs[id]
		delete(t.openTxs, id)
		if tx.Committed {
			continue
		}
		if err := t.commitLocked(RowOpInsert, tx.Table, tx.WriteID, fmt.Sprintf("tx-%d", tx.WriteID), false); err != nil {
			t.mu.Unlock()
			return nil, err
		}
		tx.Committed = true
		drained = append(drained, tx)
	}
	t.mu.Unlock()

	if c.onDrain != nil {
		for _, tx := range drained {
			c.onDrain(tx)
		}
	}
	return &querypb.QueryResult{}, nil
}

// ExecuteFetchAsAllPrivs handles table creation or auxiliary queries from materializer.
func (c *SimTMClient) ExecuteFetchAsAllPrivs(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.ExecuteFetchAsAllPrivsRequest) (*querypb.QueryResult, error) {
	lower := strings.ToLower(strings.TrimSpace(string(req.GetQuery())))
	if strings.HasPrefix(lower, "optimize table _vt.copy_state") || strings.Contains(lower, "alter table _vt.copy_state") {
		// Background optimizeCopyStateTable runs in an untracked goroutine; keep it
		// out of FaultController so simulation traces stay 100% deterministic.
		return &querypb.QueryResult{}, nil
	}
	t, err := c.resolveTablet(tablet)
	if err != nil {
		return nil, err
	}
	mutating := !strings.HasPrefix(lower, "select ")
	if err := c.faults.Check("tmc", t.Cluster, "ExecuteFetchAsAllPrivs", t.Shard, mutating); err != nil {
		return nil, err
	}
	return &querypb.QueryResult{}, nil
}

// ExecuteFetchAsApp returns an empty result for auxiliary app queries.
func (c *SimTMClient) ExecuteFetchAsApp(ctx context.Context, tablet *topodatapb.Tablet, usePool bool, req *tabletmanagerdatapb.ExecuteFetchAsAppRequest) (*querypb.QueryResult, error) {
	t, err := c.resolveTablet(tablet)
	if err != nil {
		return nil, err
	}
	if err := c.faults.Check("tmc", t.Cluster, "ExecuteFetchAsApp", t.Shard, false); err != nil {
		return nil, err
	}
	return &querypb.QueryResult{}, nil
}

// VDiff is a no-op success during Complete/Cancel cleanup.
func (c *SimTMClient) VDiff(ctx context.Context, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.VDiffRequest) (*tabletmanagerdatapb.VDiffResponse, error) {
	t, err := c.resolveTablet(tablet)
	if err != nil {
		return nil, err
	}
	if err := c.faults.Check("tmc", t.Cluster, "VDiff", t.Shard, false); err != nil {
		return nil, err
	}
	return &tabletmanagerdatapb.VDiffResponse{}, nil
}

func extractCreateTableName(sql string) string {
	if m := reCreateTable.FindStringSubmatch(sql); m != nil {
		return m[1]
	}
	return ""
}

func extractDropTableName(sql string) string {
	if m := reDropTable.FindStringSubmatch(sql); m != nil {
		return m[1]
	}
	return ""
}

func tabletTypesStrings(types []topodatapb.TabletType) []string {
	out := make([]string, 0, len(types))
	for _, tt := range types {
		out = append(out, strings.ToLower(tt.String()))
	}
	return out
}

func parseVReplState(state string) binlogdatapb.VReplicationWorkflowState {
	switch strings.ToLower(state) {
	case "running":
		return binlogdatapb.VReplicationWorkflowState_Running
	case "copying":
		return binlogdatapb.VReplicationWorkflowState_Copying
	case "error":
		return binlogdatapb.VReplicationWorkflowState_Error
	case "init":
		return binlogdatapb.VReplicationWorkflowState_Init
	default:
		return binlogdatapb.VReplicationWorkflowState_Stopped
	}
}
