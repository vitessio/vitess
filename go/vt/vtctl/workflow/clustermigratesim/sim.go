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
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"

	"vitess.io/vitess/go/vt/key"
	"vitess.io/vitess/go/vt/logutil"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topotools"
	"vitess.io/vitess/go/vt/vtctl/workflow"
	"vitess.io/vitess/go/vt/vtctl/workflow/clustermigrate"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vtgate/buffer"
	"vitess.io/vitess/go/vt/vtgate/vindexes"
)

const (
	// DefaultSimCell is the cell name shared identically by both clusters.
	DefaultSimCell = "zone1"

	// DefaultSourceClusterName is the peer name target topo uses for source.
	DefaultSourceClusterName = "cluster_a"

	// DefaultTargetClusterName is the peer name source topo uses for target.
	DefaultTargetClusterName = "cluster_b"

	// DefaultWorkflowName is the default ClusterMigrate workflow name.
	DefaultWorkflowName = "to_fed"
)

// SimConfig configures a two-cluster deterministic ClusterMigrate simulation.
type SimConfig struct {
	// Shards lists default shard names used for both clusters when SourceShards
	// or TargetShards are omitted (e.g. ["0"] or ["-80", "80-"]).
	Shards []string

	// SourceShards optionally overrides the shard list on Cluster A to test
	// mismatched shard topologies (e.g. ["0"] -> ["-80", "80-"] or 2 -> 4 shards).
	SourceShards []string

	// TargetShards optionally overrides the shard list on Cluster B.
	TargetShards []string

	// ChunkedCopySize enables realistic multi-chunk _vt.copy_state initial copy
	// simulation (rows copied per StepStream call) when > 0.
	ChunkedCopySize int

	// EnableRealVTGate wires two full in-process production vtgate stacks
	// (Executor + TabletGateway + peerGateway + srvtopo.ResilientServer +
	// buffer.Buffer + KeyspaceEventWatcher) directly onto SimEnv's clusters.
	EnableRealVTGate bool

	// Cells lists topology cells on both clusters (defaults to ["zone1"];
	// multi-cell configs like ["zone1", "zone2"] test partial SrvVSchema rebuilds).
	Cells []string

	// SourceKeyspace is the keyspace name on Cluster A.
	SourceKeyspace string

	// TargetKeyspace is the keyspace name on Cluster B.
	TargetKeyspace string

	// Tables lists user tables created on Cluster A before migration.
	Tables []string

	// PreExistingTargetTables lists tables already present on Cluster B before Create.
	PreExistingTargetTables []string

	// InitialRowsPerShard seeds deterministic initial rows on Cluster A.
	InitialRowsPerShard int

	// Buggify optionally injects deliberate production regressions for DST mutation tests.
	Buggify *clustermigrate.BuggifyConfig
}

// DefaultSimConfig returns a 2-shard same-keyspace simulation config.
func DefaultSimConfig() SimConfig {
	return SimConfig{
		Shards:              []string{"-80", "80-"},
		SourceKeyspace:      "commerce",
		TargetKeyspace:      "commerce",
		Tables:              []string{"orders", "line_items"},
		InitialRowsPerShard: 2,
	}
}

// SimCluster holds one simulated independent Vitess cluster (topo + primary tablets).
type SimCluster struct {
	// Role is "source" or "target".
	Role string

	// Cell is the primary cell name (Cells[0]).
	Cell string

	// Cells lists all cells configured in this cluster.
	Cells []string

	// Keyspace is the keyspace name in this cluster.
	Keyspace string

	// Shards lists shard names configured on this cluster in deterministic order.
	Shards []string

	// TopoAddr is the registered simtopo backend address.
	TopoAddr string

	// Topo is the real Vitess topo.Server backed by faultTopoConn + memorytopo.
	Topo *topo.Server

	// Locks manages SimClock-driven lease-TTL locks on this cluster's topo.
	Locks *simLockManager

	// Tablets maps shard name -> simulated primary tablet.
	Tablets map[string]*SimTablet

	// nextUID allocates monotonic tablet UIDs on reparents.
	nextUID uint32

	// cleanup releases the simtopo backend registration.
	cleanup func()
}

// SimVTGate models a vtgate attached to one cluster and cell with its own cached
// SrvVSchema (which can intentionally lag behind topo to test stale-routing windows).
type SimVTGate struct {
	// Cluster is "source" or "target".
	Cluster string

	// Cell is the cell this vtgate watches SrvVSchema in.
	Cell string

	// LocalKeyspace is the local keyspace name queried by clients on this vtgate.
	LocalKeyspace string

	// PeerClusterName is the ExternalCluster name this vtgate uses to reach the peer.
	PeerClusterName string

	// CachedSrvVSchema is the last SrvVSchema snapshot observed by this vtgate.
	CachedSrvVSchema *vschemapb.SrvVSchema

	// VSchema is the compiled real vindexes.VSchema from CachedSrvVSchema.
	VSchema *vindexes.VSchema
}

// WriteOutcome records the result of a simulated client write through a SimVTGate.
type WriteOutcome struct {
	// WriteID is the unique ID attempted.
	WriteID int64

	// Op is the actual RowOp executed (INSERT, UPDATE, or DELETE).
	Op RowOp

	// Payload is the written payload (empty on DELETE).
	Payload string

	// RoutedCluster is the cluster ("source" or "target") the vtgate resolved to.
	RoutedCluster string

	// Accepted is true if the tablet committed and acknowledged the write.
	Accepted bool

	// DeniedByRule is true if rejected by tabletDenied (triggering vtgate buffering).
	DeniedByRule bool

	// Err is any error returned by routing or the tablet.
	Err error
}

// ReadOutcome records the result of a simulated client read through a SimVTGate.
type ReadOutcome struct {
	// RowID is the primary key read.
	RowID int64

	// TabletType is PRIMARY, REPLICA, or RDONLY.
	TabletType topodatapb.TabletType

	// RoutedCluster is the cluster ("source" or "target") the vtgate resolved to.
	RoutedCluster string

	// Found is true if the row existed on the routed tablet.
	Found bool

	// Value is the row payload when Found is true.
	Value string

	// Err is any routing or tablet error (such as missing table).
	Err error
}

// MigrationLifecycle tracks high-level workflow phases for oracle assertions.
type MigrationLifecycle int

const (
	LifecycleNotCreated MigrationLifecycle = iota
	LifecycleActive
	LifecycleCompleted
	LifecycleCancelled
)

// SimEnv owns two independent Vitess clusters, a real workflow.Server, two
// simulated vtgates, a deterministic clock, a fault controller, and the oracle.
type SimEnv struct {
	// Cfg is the immutable configuration for this run.
	Cfg SimConfig

	// Clock is the virtual clock shared by workflow.Server and SimTMClient.
	Clock *SimClock

	// Faults injects deterministic topo and tablet faults.
	Faults *FaultController

	// Source is Cluster A (original owner of writes).
	Source *SimCluster

	// Target is Cluster B (migration destination).
	Target *SimCluster

	// TMC is the simulated TabletManagerClient.
	TMC *SimTMClient

	// Server is the real production workflow.Server running against Target.Topo.
	Server *workflow.Server

	// VTGateA is connected to Source (Cluster A) in primary cell.
	VTGateA *SimVTGate

	// VTGateB is connected to Target (Cluster B) in primary cell.
	VTGateB *SimVTGate

	// VTGatesA maps cell -> SimVTGate on Cluster A (for multi-cell skew testing).
	VTGatesA map[string]*SimVTGate

	// VTGatesB maps cell -> SimVTGate on Cluster B (for multi-cell skew testing).
	VTGatesB map[string]*SimVTGate

	// RealVTGateA is an optional full production vtgate stack on Cluster A.
	RealVTGateA *RealVTGateStack

	// RealVTGateB is an optional full production vtgate stack on Cluster B.
	RealVTGateB *RealVTGateStack

	// Lifecycle records whether Create/Complete/Cancel has succeeded.
	Lifecycle MigrationLifecycle

	// CleanupSourceCompleted is true if Complete succeeded with CleanupSource=true.
	CleanupSourceCompleted bool

	// CancelKeepData records KeepData passed to a successful Cancel.
	CancelKeepData bool

	// SourceDestroyed is true once the source cluster has been permanently
	// partitioned/destroyed (testing Complete --ignore-source-keyspace).
	SourceDestroyed bool

	// SecondaryActive tracks whether an overlapping second workflow on the same
	// peer clusters ("billing"/"bill_wf") is currently active.
	SecondaryActive bool

	// mutateMu serializes tablet mutation + oracle updates against invariant
	// snapshots so concurrent writers never observe a half-recorded write.
	mutateMu sync.Mutex

	// mu protects oracle state.
	mu sync.Mutex

	// nextWriteID allocates monotonic globally unique write IDs.
	nextWriteID int64

	// nextTxID allocates monotonic open transaction IDs.
	nextTxID int64

	// expectedTableRows maps table -> exact expected map[rowID]payload across
	// the entire keyspace (supports mismatched shard counts between source and target).
	expectedTableRows map[string]map[int64]string

	// midOpViolation records the first safety invariant violation observed by
	// EnableMidOpInterleaving between intermediate topo/tablet RPCs.
	midOpViolation error

	// openTxs tracks currently open in-flight transactions by txID.
	openTxs map[int64]*SimOpenTx

	// bufferedDenials counts client writes rejected with buffer-triggering DeniedTables errors.
	bufferedDenials int
}

// NewSimEnv creates two independent Vitess clusters with identical cell names
// and colliding tablet aliases, ready for deterministic ClusterMigrate simulation.
func NewSimEnv(ctx context.Context, cfg SimConfig) (*SimEnv, error) {
	if len(cfg.Shards) == 0 {
		cfg.Shards = []string{"0"}
	}
	if len(cfg.SourceShards) == 0 {
		cfg.SourceShards = append([]string(nil), cfg.Shards...)
	}
	if len(cfg.TargetShards) == 0 {
		cfg.TargetShards = append([]string(nil), cfg.Shards...)
	}
	if len(cfg.Cells) == 0 {
		cfg.Cells = []string{DefaultSimCell}
	}
	if cfg.SourceKeyspace == "" {
		cfg.SourceKeyspace = "commerce"
	}
	if cfg.TargetKeyspace == "" {
		cfg.TargetKeyspace = cfg.SourceKeyspace
	}
	if len(cfg.Tables) == 0 {
		cfg.Tables = []string{"orders"}
	}

	clock := NewSimClock()
	faults := NewFaultController()
	tmc := newSimTMClient(faults, clock)
	tmc.chunkedCopySize = cfg.ChunkedCopySize

	srcCluster, err := buildSimCluster(ctx, "source", cfg.Cells, cfg.SourceKeyspace, cfg.SourceShards, faults, clock, tmc)
	if err != nil {
		return nil, err
	}
	dstCluster, err := buildSimCluster(ctx, "target", cfg.Cells, cfg.TargetKeyspace, cfg.TargetShards, faults, clock, tmc)
	if err != nil {
		srcCluster.cleanup()
		return nil, err
	}

	// Create source tables and optional pre-existing target tables.
	for _, shard := range cfg.SourceShards {
		for _, tbl := range cfg.Tables {
			srcCluster.Tablets[shard].CreateTable(tbl, "")
		}
	}
	for _, shard := range cfg.TargetShards {
		for _, tbl := range cfg.PreExistingTargetTables {
			dstCluster.Tablets[shard].CreateTable(tbl, "")
		}
	}

	// Apply initial VSchemas (sharded keyspaces have target vindexes/tables pre-configured,
	// matching MoveTables requirements).
	srcSharded := len(cfg.SourceShards) > 1
	dstSharded := len(cfg.TargetShards) > 1
	srcVS := buildInitialVSchema(srcSharded, cfg.Tables)
	dstVSTables := append([]string(nil), cfg.PreExistingTargetTables...)
	if dstSharded {
		dstVSTables = append(dstVSTables, cfg.Tables...)
	}
	dstVS := buildInitialVSchema(dstSharded, dstVSTables)
	if err := srcCluster.Topo.SaveVSchema(ctx, &topo.KeyspaceVSchemaInfo{
		Name:     cfg.SourceKeyspace,
		Keyspace: srcVS,
	}); err != nil {
		srcCluster.cleanup()
		dstCluster.cleanup()
		return nil, err
	}
	if err := dstCluster.Topo.SaveVSchema(ctx, &topo.KeyspaceVSchemaInfo{
		Name:     cfg.TargetKeyspace,
		Keyspace: dstVS,
	}); err != nil {
		srcCluster.cleanup()
		dstCluster.cleanup()
		return nil, err
	}
	if err := srcCluster.Topo.RebuildSrvVSchema(ctx, nil); err != nil {
		srcCluster.cleanup()
		dstCluster.cleanup()
		return nil, err
	}
	if err := dstCluster.Topo.RebuildSrvVSchema(ctx, nil); err != nil {
		srcCluster.cleanup()
		dstCluster.cleanup()
		return nil, err
	}

	vtEnv, err := vtenv.New(vtenv.Options{MySQLServerVersion: "8.4.0"})
	if err != nil {
		srcCluster.cleanup()
		dstCluster.cleanup()
		return nil, err
	}
	srvOpts := []workflow.ServerOption{
		workflow.WithLogger(logutil.NewMemoryLogger()),
		workflow.WithClock(clock),
		workflow.WithMaxShardConcurrency(1),
	}
	if cfg.Buggify != nil {
		srvOpts = append(srvOpts, workflow.WithClusterMigrateOptions(clustermigrate.WithBuggify(cfg.Buggify)))
	}
	srv := workflow.NewServer(vtEnv, dstCluster.Topo, tmc, srvOpts...)

	vtgatesA := make(map[string]*SimVTGate, len(cfg.Cells))
	vtgatesB := make(map[string]*SimVTGate, len(cfg.Cells))
	for _, cell := range cfg.Cells {
		vtgatesA[cell] = &SimVTGate{Cluster: "source", Cell: cell, LocalKeyspace: cfg.SourceKeyspace, PeerClusterName: DefaultTargetClusterName}
		vtgatesB[cell] = &SimVTGate{Cluster: "target", Cell: cell, LocalKeyspace: cfg.TargetKeyspace, PeerClusterName: DefaultSourceClusterName}
	}

	sim := &SimEnv{
		Cfg:               cfg,
		Clock:             clock,
		Faults:            faults,
		Source:            srcCluster,
		Target:            dstCluster,
		TMC:               tmc,
		Server:            srv,
		VTGateA:           vtgatesA[cfg.Cells[0]],
		VTGateB:           vtgatesB[cfg.Cells[0]],
		VTGatesA:          vtgatesA,
		VTGatesB:          vtgatesB,
		expectedTableRows: make(map[string]map[int64]string),
		openTxs:           make(map[int64]*SimOpenTx),
	}
	for _, tbl := range cfg.Tables {
		sim.expectedTableRows[tbl] = make(map[int64]string)
	}

	// Record any open tx drained during LOCK TABLES READ as an acknowledged write
	// so the oracle enforces that drained in-flight transactions are NEVER lost!
	tmc.onDrain = func(tx *SimOpenTx) {
		sim.mutateMu.Lock()
		defer sim.mutateMu.Unlock()
		sim.mu.Lock()
		defer sim.mu.Unlock()
		delete(sim.openTxs, tx.ID)
		sim.recordMutationLocked(RowOpInsert, tx.Table, tx.WriteID, fmt.Sprintf("tx-%d", tx.WriteID))
	}

	for _, cell := range cfg.Cells {
		if err := sim.RefreshVTGateCell(ctx, "source", cell); err != nil {
			sim.Close()
			return nil, err
		}
		if err := sim.RefreshVTGateCell(ctx, "target", cell); err != nil {
			sim.Close()
			return nil, err
		}
	}

	// Seed deterministic initial rows on Cluster A across all source shards.
	for _, shard := range cfg.SourceShards {
		for _, tbl := range cfg.Tables {
			for range cfg.InitialRowsPerShard {
				out := sim.ClientWrite(sim.VTGateA, shard, tbl)
				if !out.Accepted {
					sim.Close()
					return nil, fmt.Errorf("seed write failed on %s/%s: %v", shard, tbl, out.Err)
				}
			}
		}
	}

	if cfg.EnableRealVTGate {
		sim.RealVTGateA = sim.buildRealVTGateStack(ctx, vtEnv, srcCluster, dstCluster)
		sim.RealVTGateB = sim.buildRealVTGateStack(ctx, vtEnv, dstCluster, srcCluster)
		if err := sim.WaitRealVTGatesSynced(ctx); err != nil {
			sim.Close()
			return nil, err
		}
	}

	return sim, nil
}

// ShardsFor returns the configured shard list for cluster ("source" or "target").
func (e *SimEnv) ShardsFor(cluster string) []string {
	if cluster == "target" {
		return e.Target.Shards
	}
	return e.Source.Shards
}

// ShardForRowID returns the exact shard owning rowID on cluster using the real
// Vitess hash vindex.
func (e *SimEnv) ShardForRowID(cluster string, rowID int64) string {
	return SimShardForRowID(e.ShardsFor(cluster), rowID)
}

// ReparentShard simulates a planned primary failover on (cluster, shard):
// promotes a fresh tablet UID with the old primary's committed MySQL data and
// VReplication streams, reloads DeniedTables from topo, and updates PrimaryAlias.
func (e *SimEnv) ReparentShard(ctx context.Context, clusterName, shard string) error {
	e.Faults.SetPaused(true)
	defer e.Faults.SetPaused(false)

	cl := e.Source
	if clusterName == "target" {
		cl = e.Target
	}
	oldT := cl.Tablets[shard]
	if oldT == nil {
		return fmt.Errorf("sim: unknown shard %s/%s", clusterName, shard)
	}

	cl.nextUID++
	uid := cl.nextUID
	newAlias := &topodatapb.TabletAlias{
		Cell: cl.Cell,
		Uid:  uid,
	}
	newTabletProto := &topodatapb.Tablet{
		Alias:          newAlias,
		Hostname:       fmt.Sprintf("%s-tablet-%s-uid%d", cl.Role, shard, uid),
		Keyspace:       cl.Keyspace,
		Shard:          shard,
		Type:           topodatapb.TabletType_PRIMARY,
		DbNameOverride: "vt_" + cl.Keyspace,
		KeyRange:       oldT.Tablet.KeyRange,
		PortMap:        map[string]int32{"vt": 15100, "grpc": 16100},
	}
	if err := cl.Topo.CreateTablet(ctx, newTabletProto); err != nil {
		return err
	}
	if _, err := cl.Topo.UpdateShardFields(ctx, cl.Keyspace, shard, func(si *topo.ShardInfo) error {
		si.PrimaryAlias = newAlias
		return nil
	}); err != nil {
		return err
	}

	// Clone committed MySQL tables, GTID log, open txs, and VReplication streams
	// onto the new primary (modeling semi-sync planned reparent), demote the old
	// primary so stale tablet handles fail, then reload DeniedTables from topo.
	e.mu.Lock()
	oldT.MarkDemoted()
	newT := oldT.cloneForReparent(newTabletProto)
	cl.Tablets[shard] = newT
	e.mu.Unlock()
	e.TMC.registerTablet(newT)
	e.SyncRealVTGateTablets()
	return e.TMC.RefreshState(ctx, newTabletProto)
}

// LeaseExpiryCount returns the total number of SimClock-driven topo lock lease
// expirations observed across both clusters.
func (e *SimEnv) LeaseExpiryCount() int64 {
	var total int64
	if e.Source != nil && e.Source.Locks != nil {
		total += e.Source.Locks.leaseExpiryCount()
	}
	if e.Target != nil && e.Target.Locks != nil {
		total += e.Target.Locks.leaseExpiryCount()
	}
	return total
}

// SetStreamError forces a shard's active migration VReplication stream into Error.
func (e *SimEnv) SetStreamError(cluster, shard, msg string) bool {
	t := e.tabletFor(cluster, shard)
	if t == nil {
		return false
	}
	wf := DefaultWorkflowName
	if cluster == "source" {
		wf = clustermigrate.ReverseWorkflowName(DefaultWorkflowName)
	}
	return t.SetStreamError(wf, msg)
}

// ClearStreamErrors recovers any streams placed in State="Error" across both clusters.
func (e *SimEnv) ClearStreamErrors() {
	for _, cl := range []*SimCluster{e.Source, e.Target} {
		for _, shard := range cl.Shards {
			if t := e.tabletFor(cl.Role, shard); t != nil {
				t.ClearStreamError("")
			}
		}
	}
}

// StepSingleShardVReplication advances Running VReplication streams on a single
// (cluster, shard) by up to maxEvents to model uneven per-shard catch-up lag.
func (e *SimEnv) StepSingleShardVReplication(cluster, shard string, maxEvents int) (int, error) {
	t := e.tabletFor(cluster, shard)
	if t == nil {
		return 0, nil
	}
	total := 0
	for _, st := range t.StreamsSnapshot() {
		if st.State != "Running" {
			continue
		}
		n, err := e.TMC.StepStream(t, st.ID, maxEvents)
		if err != nil {
			return total, err
		}
		total += n
	}
	return total, nil
}

// StartSecondaryWorkflow creates a second ClusterMigrate workflow ("billing" /
// "bill_wf") sharing the EXACT same SourceCluster and TargetCluster peer names,
// exercising peer reference-counting and peer marker isolation.
func (e *SimEnv) StartSecondaryWorkflow(ctx context.Context) error {
	const ks = "billing"
	const wf = "bill_wf"
	e.Faults.SetPaused(true)
	defer e.Faults.SetPaused(false)

	for _, cl := range []*SimCluster{e.Source, e.Target} {
		if err := cl.Topo.CreateKeyspace(ctx, ks, &topodatapb.Keyspace{}); err != nil {
			return err
		}
		if err := cl.Topo.CreateShard(ctx, ks, "0"); err != nil {
			return err
		}
		cl.nextUID++
		alias := &topodatapb.TabletAlias{Cell: cl.Cell, Uid: cl.nextUID}
		tablet := &topodatapb.Tablet{
			Alias:          alias,
			Hostname:       fmt.Sprintf("%s-billing-0-uid%d", cl.Role, cl.nextUID),
			Keyspace:       ks,
			Shard:          "0",
			Type:           topodatapb.TabletType_PRIMARY,
			DbNameOverride: "vt_" + ks,
			PortMap:        map[string]int32{"vt": 15100, "grpc": 16100},
		}
		if err := cl.Topo.CreateTablet(ctx, tablet); err != nil {
			return err
		}
		if _, err := cl.Topo.UpdateShardFields(ctx, ks, "0", func(si *topo.ShardInfo) error {
			si.PrimaryAlias = alias
			si.IsPrimaryServing = true
			return nil
		}); err != nil {
			return err
		}
		st := newSimTablet(cl.Role, ks, "0", tablet, cl.Topo)
		if cl.Role == "source" {
			st.CreateTable("invoices", "")
			if err := st.Write("invoices", 900001, "inv-seed"); err != nil {
				return err
			}
		}
		e.TMC.registerTablet(st)

		var tables []string
		if cl.Role == "source" {
			tables = []string{"invoices"}
		}
		if err := cl.Topo.SaveVSchema(ctx, &topo.KeyspaceVSchemaInfo{
			Name:     ks,
			Keyspace: buildInitialVSchema(false, tables),
		}); err != nil {
			return err
		}
		if err := cl.Topo.RebuildSrvVSchema(ctx, nil); err != nil {
			return err
		}
	}

	req := e.CreateRequest()
	req.Workflow = wf
	req.SourceKeyspace = ks
	req.TargetKeyspace = ks
	if _, err := e.Server.ClusterMigrateCreate(ctx, req); err != nil {
		return err
	}
	e.SecondaryActive = true
	return nil
}

// CancelSecondaryWorkflow cancels the overlapping "billing"/"bill_wf" workflow.
func (e *SimEnv) CancelSecondaryWorkflow(ctx context.Context) error {
	if !e.SecondaryActive {
		return nil
	}
	_, err := e.Server.ClusterMigrateCancel(ctx, &vtctldatapb.ClusterMigrateCancelRequest{
		Workflow:       "bill_wf",
		TargetKeyspace: "billing",
		KeepData:       false,
	})
	if err == nil {
		e.SecondaryActive = false
	}
	return err
}

// DestroySourceCluster permanently partitions Cluster A (simulating a torn-down
// source cluster before Complete --ignore-source-keyspace).
func (e *SimEnv) DestroySourceCluster() {
	e.SourceDestroyed = true
	e.Faults.SetClusterPartition("source", true)
}

// SetCopyInProgress marks or clears simulated _vt.copy_state stall rows on
// target shard streams without disturbing real chunked copy-phase cursors.
func (e *SimEnv) SetCopyInProgress(shard string, copying bool) {
	t := e.tabletFor("target", shard)
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, st := range t.streams {
		if st.Workflow != DefaultWorkflowName {
			continue
		}
		st.ManualCopyStall = copying
	}
}

// SwitchAndCompleteSecondaryWorkflow runs SwitchTraffic + Complete on the
// overlapping "billing"/"bill_wf" workflow to test multi-workflow peer sharing
// across the full lifecycle (not just Cancel).
func (e *SimEnv) SwitchAndCompleteSecondaryWorkflow(ctx context.Context) error {
	if !e.SecondaryActive {
		return nil
	}
	// Step billing forward stream on target/billing/0 first.
	e.TMC.mu.RLock()
	bt := e.TMC.byKey["target/billing/0"]
	e.TMC.mu.RUnlock()
	if bt != nil {
		for _, st := range bt.StreamsSnapshot() {
			if st.State == "Running" {
				if _, err := e.TMC.StepStream(bt, st.ID, 0); err != nil {
					return err
				}
			}
		}
	}
	if _, err := e.Server.ClusterMigrateSwitchTraffic(ctx, &vtctldatapb.ClusterMigrateSwitchTrafficRequest{
		Workflow:       "bill_wf",
		TargetKeyspace: "billing",
		TabletTypes:    []topodatapb.TabletType{topodatapb.TabletType_PRIMARY, topodatapb.TabletType_REPLICA, topodatapb.TabletType_RDONLY},
	}); err != nil {
		return err
	}
	if _, err := e.Server.ClusterMigrateComplete(ctx, &vtctldatapb.ClusterMigrateCompleteRequest{
		Workflow:             "bill_wf",
		TargetKeyspace:       "billing",
		CleanupSource:        true,
		IgnoreSourceKeyspace: e.SourceDestroyed,
	}); err != nil {
		return err
	}
	e.SecondaryActive = false
	return nil
}

// Close tears down both simulated clusters, real vtgate stacks, and unregisters simtopo backends.
func (e *SimEnv) Close() {
	if e.RealVTGateA != nil {
		e.RealVTGateA.Close()
	}
	if e.RealVTGateB != nil {
		e.RealVTGateB.Close()
	}
	if e.Source != nil && e.Source.cleanup != nil {
		e.Source.cleanup()
	}
	if e.Target != nil && e.Target.cleanup != nil {
		e.Target.cleanup()
	}
}

func buildSimCluster(
	ctx context.Context,
	role string,
	cells []string,
	keyspace string,
	shards []string,
	faults *FaultController,
	clock *SimClock,
	tmc *SimTMClient,
) (*SimCluster, error) {
	addr, ts, locks, cleanup := registerSimTopoBackend(ctx, role, cells, faults, clock)
	if err := ts.CreateKeyspace(ctx, keyspace, &topodatapb.Keyspace{}); err != nil {
		cleanup()
		return nil, err
	}

	primaryCell := cells[0]
	tablets := make(map[string]*SimTablet, len(shards))
	for i, shard := range shards {
		if err := ts.CreateShard(ctx, keyspace, shard); err != nil {
			cleanup()
			return nil, err
		}
		// Deliberately use COLLIDING tablet UIDs (101, 102, ...) across both clusters!
		alias := &topodatapb.TabletAlias{
			Cell: primaryCell,
			Uid:  uint32(101 + i),
		}
		tablet := &topodatapb.Tablet{
			Alias:          alias,
			Hostname:       fmt.Sprintf("%s-tablet-%s", role, shard),
			Keyspace:       keyspace,
			Shard:          shard,
			Type:           topodatapb.TabletType_PRIMARY,
			DbNameOverride: "vt_" + keyspace,
			PortMap:        map[string]int32{"vt": 15100, "grpc": 16100},
		}
		if shard != "0" {
			if kr, krErr := key.ParseShardingSpec(shard); krErr == nil && len(kr) == 1 {
				tablet.KeyRange = kr[0]
			}
		}
		if err := ts.CreateTablet(ctx, tablet); err != nil {
			cleanup()
			return nil, err
		}
		if _, err := ts.UpdateShardFields(ctx, keyspace, shard, func(si *topo.ShardInfo) error {
			si.PrimaryAlias = alias
			si.IsPrimaryServing = true
			if tablet.KeyRange != nil {
				si.KeyRange = tablet.KeyRange
			}
			return nil
		}); err != nil {
			cleanup()
			return nil, err
		}

		st := newSimTablet(role, keyspace, shard, tablet, ts)
		tablets[shard] = st
		tmc.registerTablet(st)

		// Create COLLIDING REPLICA and RDONLY tablets in every cell so
		// RefreshTabletsByShard exercises multi-cell/multi-type refreshes and
		// @replica/@rdonly reads.
		for cellIdx, cell := range cells {
			repAlias := &topodatapb.TabletAlias{
				Cell: cell,
				Uid:  uint32(151 + cellIdx*20 + i),
			}
			repTablet := &topodatapb.Tablet{
				Alias:          repAlias,
				Hostname:       fmt.Sprintf("%s-replica-%s-%s", role, cell, shard),
				Keyspace:       keyspace,
				Shard:          shard,
				Type:           topodatapb.TabletType_REPLICA,
				DbNameOverride: "vt_" + keyspace,
				KeyRange:       tablet.KeyRange,
				PortMap:        map[string]int32{"vt": 15100, "grpc": 16100},
			}
			if err := ts.CreateTablet(ctx, repTablet); err != nil {
				cleanup()
				return nil, err
			}
			tmc.registerTablet(newSimTablet(role, keyspace, shard, repTablet, ts))

			rdAlias := &topodatapb.TabletAlias{
				Cell: cell,
				Uid:  uint32(171 + cellIdx*20 + i),
			}
			rdTablet := &topodatapb.Tablet{
				Alias:          rdAlias,
				Hostname:       fmt.Sprintf("%s-rdonly-%s-%s", role, cell, shard),
				Keyspace:       keyspace,
				Shard:          shard,
				Type:           topodatapb.TabletType_RDONLY,
				DbNameOverride: "vt_" + keyspace,
				KeyRange:       tablet.KeyRange,
				PortMap:        map[string]int32{"vt": 15100, "grpc": 16100},
			}
			if err := ts.CreateTablet(ctx, rdTablet); err != nil {
				cleanup()
				return nil, err
			}
			tmc.registerTablet(newSimTablet(role, keyspace, shard, rdTablet, ts))
		}
	}

	// Publish SrvKeyspace in every cell so real vtgate srvtopo.Resolver can
	// resolve all shards (including mismatched shard topologies) directly.
	shardRefs := make([]*topodatapb.ShardReference, 0, len(shards))
	for _, shard := range shards {
		ref := &topodatapb.ShardReference{Name: shard}
		if t := tablets[shard]; t != nil && t.Tablet != nil {
			ref.KeyRange = t.Tablet.KeyRange
		}
		shardRefs = append(shardRefs, ref)
	}
	srvKS := &topodatapb.SrvKeyspace{
		Partitions: []*topodatapb.SrvKeyspace_KeyspacePartition{
			{ServedType: topodatapb.TabletType_PRIMARY, ShardReferences: shardRefs},
			{ServedType: topodatapb.TabletType_REPLICA, ShardReferences: shardRefs},
			{ServedType: topodatapb.TabletType_RDONLY, ShardReferences: shardRefs},
		},
	}
	for _, cell := range cells {
		if err := ts.UpdateSrvKeyspace(ctx, cell, keyspace, srvKS); err != nil {
			cleanup()
			return nil, err
		}
	}

	return &SimCluster{
		Role:     role,
		Cell:     primaryCell,
		Cells:    append([]string(nil), cells...),
		Keyspace: keyspace,
		Shards:   append([]string(nil), shards...),
		TopoAddr: addr,
		Topo:     ts,
		Locks:    locks,
		Tablets:  tablets,
		nextUID:  uint32(250 + len(shards)),
		cleanup:  cleanup,
	}, nil
}

func buildInitialVSchema(sharded bool, tables []string) *vschemapb.Keyspace {
	ks := &vschemapb.Keyspace{
		Sharded: sharded,
		Tables:  make(map[string]*vschemapb.Table, len(tables)),
	}
	if sharded {
		ks.Vindexes = map[string]*vschemapb.Vindex{
			"hash": {Type: "hash"},
		}
	}
	for _, tbl := range tables {
		t := &vschemapb.Table{}
		if sharded {
			t.ColumnVindexes = []*vschemapb.ColumnVindex{
				{Column: "id", Name: "hash"},
			}
		}
		ks.Tables[tbl] = t
	}
	return ks
}

// RefreshVTGate updates the cached SrvVSchema and compiled real vindexes.VSchema
// on the primary-cell vtgate for the specified cluster ("source" or "target").
func (e *SimEnv) RefreshVTGate(ctx context.Context, cluster string) error {
	return e.RefreshVTGateCell(ctx, cluster, e.Cfg.Cells[0])
}

// RefreshVTGateCell updates the cached SrvVSchema on the specified (cluster, cell) vtgate.
func (e *SimEnv) RefreshVTGateCell(ctx context.Context, cluster, cell string) error {
	var gate *SimVTGate
	var ts *topo.Server
	if cluster == "source" {
		gate = e.VTGatesA[cell]
		ts = e.Source.Topo
	} else {
		gate = e.VTGatesB[cell]
		ts = e.Target.Topo
	}
	if gate == nil {
		return fmt.Errorf("sim: unknown vtgate %s/%s", cluster, cell)
	}
	svs, err := ts.GetSrvVSchema(ctx, cell)
	if err != nil {
		return err
	}
	vs := vindexes.BuildVSchema(svs, sqlparser.NewTestParser())
	e.mu.Lock()
	gate.CachedSrvVSchema = svs
	gate.VSchema = vs
	e.mu.Unlock()
	return nil
}

// resolveClusterForType uses the vtgate's compiled real vindexes.VSchema to
// resolve which cluster handles queries of tabletType (PRIMARY, REPLICA, RDONLY).
func (e *SimEnv) resolveClusterForType(gate *SimVTGate, tabletType topodatapb.TabletType) string {
	e.mu.Lock()
	vs := gate.VSchema
	e.mu.Unlock()
	if vs != nil {
		key := gate.LocalKeyspace
		switch tabletType {
		case topodatapb.TabletType_REPLICA:
			key += "@replica"
		case topodatapb.TabletType_RDONLY:
			key += "@rdonly"
		}
		if route, ok := vs.ExternalKeyspaceRoutes[key]; ok && route.ExternalCluster != "" {
			if gate.Cluster == "source" {
				return "target"
			}
			return "source"
		}
	}
	return gate.Cluster
}

// resolvePrimaryCluster uses the vtgate's compiled real vindexes.VSchema (with
// structured KeyspaceRoutingRule.ToExternalCluster!) to decide which cluster
// receives a PRIMARY write from this vtgate.
func (e *SimEnv) resolvePrimaryCluster(gate *SimVTGate) string {
	return e.resolveClusterForType(gate, topodatapb.TabletType_PRIMARY)
}

// ClientRead executes a client SELECT for rowID through gate for tabletType
// (PRIMARY, REPLICA, or RDONLY) using gate's possibly stale cached VSchema.
func (e *SimEnv) ClientRead(gate *SimVTGate, tabletType topodatapb.TabletType, shard, table string, rowID int64) ReadOutcome {
	targetCluster := e.resolveClusterForType(gate, tabletType)
	e.mu.Lock()
	destroyed := targetCluster == "source" && e.SourceDestroyed
	e.mu.Unlock()
	if destroyed {
		return ReadOutcome{RowID: rowID, TabletType: tabletType, RoutedCluster: targetCluster, Err: ErrInjectedFault}
	}
	actualShard := e.ShardForRowID(targetCluster, rowID)
	tablet := e.tabletFor(targetCluster, actualShard)
	if tablet == nil {
		return ReadOutcome{RowID: rowID, TabletType: tabletType, RoutedCluster: targetCluster, Err: fmt.Errorf("unknown shard %s", actualShard)}
	}
	val, found, err := tablet.ReadRow(table, rowID, tabletType == topodatapb.TabletType_PRIMARY)
	return ReadOutcome{
		RowID:         rowID,
		TabletType:    tabletType,
		RoutedCluster: targetCluster,
		Found:         found,
		Value:         val,
		Err:           err,
	}
}

// ExpectedRowSnapshot returns the oracle's current expected value for (table, rowID).
func (e *SimEnv) ExpectedRowSnapshot(_ string, table string, rowID int64) (val string, exists bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	v, ok := e.expectedTableRows[table][rowID]
	return v, ok
}

// SampleExistingRowID returns a deterministic existing rowID on table (preferring
// shard if non-empty and present on source) if any.
func (e *SimEnv) SampleExistingRowID(shard, table string) (int64, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	var picked int64
	found := false
	for id := range e.expectedTableRows[table] {
		if shard != "" && e.ShardForRowID("source", id) != shard {
			continue
		}
		if !found || id > picked {
			picked = id
			found = true
		}
	}
	if found || shard == "" {
		return picked, found
	}
	for id := range e.expectedTableRows[table] {
		if !found || id > picked {
			picked = id
			found = true
		}
	}
	return picked, found
}

func (e *SimEnv) tabletFor(cluster, shard string) *SimTablet {
	e.mu.Lock()
	defer e.mu.Unlock()
	if cluster == "source" {
		return e.Source.Tablets[shard]
	}
	return e.Target.Tablets[shard]
}

// EnableMidOpInterleaving installs or clears a per-RPC hook that fires live
// client writes from both vtgates and verifies SingleWriter, ExactRowParity,
// NoDuplicates, and NoVReplicationLoop BETWEEN every mutating topo/tablet RPC!
func (e *SimEnv) EnableMidOpInterleaving(on bool) {
	if !on {
		e.Faults.SetStepHook(nil)
		return
	}
	var hookMu sync.Mutex
	var stepIdx int
	e.Faults.SetStepHook(func(ev FaultEvent) {
		hookMu.Lock()
		defer hookMu.Unlock()
		e.mu.Lock()
		destroyed := e.SourceDestroyed
		alreadyFailed := e.midOpViolation != nil
		idx := stepIdx
		stepIdx++
		e.mu.Unlock()
		if alreadyFailed {
			return
		}
		// Pick shard & table deterministically from sequential mutating hook count
		// (independent of concurrent read fan-out in RefreshTabletsByShard).
		srcShard := e.Source.Shards[idx%len(e.Source.Shards)]
		dstShard := e.Target.Shards[idx%len(e.Target.Shards)]
		tbl := e.Cfg.Tables[idx%len(e.Cfg.Tables)]
		if !destroyed {
			_ = e.ClientWrite(e.VTGateA, srcShard, tbl)
		}
		_ = e.ClientWrite(e.VTGateB, dstShard, tbl)

		if err := e.checkSingleWriterAndNoLostWrites(); err != nil {
			e.mu.Lock()
			if e.midOpViolation == nil {
				e.midOpViolation = fmt.Errorf("MID-OP(%s:%s:%s(%s) seq=%d): %w", ev.Layer, ev.Cluster, ev.Op, ev.Target, ev.Seq, err)
			}
			e.mu.Unlock()
			return
		}
		if err := e.checkNoDuplicatesAndNoVReplLoop(); err != nil {
			e.mu.Lock()
			if e.midOpViolation == nil {
				e.midOpViolation = fmt.Errorf("MID-OP(%s:%s:%s(%s) seq=%d): %w", ev.Layer, ev.Cluster, ev.Op, ev.Target, ev.Seq, err)
			}
			e.mu.Unlock()
		}
	})
}

// ClientWrite executes a client INSERT through gate (using its possibly stale
// cached VSchema) onto the resolved cluster's tablet.
func (e *SimEnv) ClientWrite(gate *SimVTGate, shard, table string) WriteOutcome {
	return e.ClientMutate(gate, shard, table, RowOpInsert)
}

// ClientMutate executes a client INSERT, UPDATE, or DELETE through gate onto
// the resolved cluster's tablet (routed by real hash vindex) and updates the
// exact row-value oracle on ack.
func (e *SimEnv) ClientMutate(gate *SimVTGate, preferredShard, table string, op RowOp) WriteOutcome {
	e.mutateMu.Lock()
	defer e.mutateMu.Unlock()

	targetCluster := e.resolvePrimaryCluster(gate)
	targetShards := e.ShardsFor(targetCluster)
	hasPreferred := preferredShard != "" && e.tabletFor(targetCluster, preferredShard) != nil

	e.mu.Lock()
	if targetCluster == "source" && e.SourceDestroyed {
		e.mu.Unlock()
		return WriteOutcome{RoutedCluster: targetCluster, Err: ErrInjectedFault}
	}
	var rowID int64
	var payload string
	switch op {
	case RowOpUpdate, RowOpDelete:
		// Pick the lowest existing row ID deterministically (preferring preferredShard
		// if present on targetCluster); otherwise fall back to INSERT.
		rows := e.expectedTableRows[table]
		var found bool
		if hasPreferred {
			for id := range rows {
				if SimShardForRowID(targetShards, id) == preferredShard && (!found || id < rowID) {
					rowID = id
					found = true
				}
			}
		}
		if !found {
			for id := range rows {
				if !found || id < rowID {
					rowID = id
					found = true
				}
			}
		}
		if !found {
			op = RowOpInsert
			rowID = e.allocWriteIDForShardLocked(targetShards, preferredShard, hasPreferred)
			payload = fmt.Sprintf("w-%d", rowID)
		} else if op == RowOpUpdate {
			e.nextWriteID++
			payload = fmt.Sprintf("u-%d", e.nextWriteID)
		}
	default:
		op = RowOpInsert
		rowID = e.allocWriteIDForShardLocked(targetShards, preferredShard, hasPreferred)
		payload = fmt.Sprintf("w-%d", rowID)
	}
	e.mu.Unlock()

	actualShard := SimShardForRowID(targetShards, rowID)
	tablet := e.tabletFor(targetCluster, actualShard)
	if tablet == nil {
		return WriteOutcome{WriteID: rowID, RoutedCluster: targetCluster, Err: fmt.Errorf("unknown shard %s", actualShard)}
	}
	err := tablet.Mutate(op, table, rowID, payload)
	if err != nil {
		denied := buffer.CausedByFailover(err)
		if denied {
			e.mu.Lock()
			e.bufferedDenials++
			e.mu.Unlock()
		}
		return WriteOutcome{
			WriteID:       rowID,
			RoutedCluster: targetCluster,
			DeniedByRule:  denied,
			Err:           err,
		}
	}

	e.mu.Lock()
	e.recordMutationLocked(op, table, rowID, payload)
	e.mu.Unlock()
	return WriteOutcome{
		WriteID:       rowID,
		Op:            op,
		Payload:       payload,
		RoutedCluster: targetCluster,
		Accepted:      true,
	}
}

func (e *SimEnv) allocWriteIDForShardLocked(shards []string, preferredShard string, matchPreferred bool) int64 {
	for range 64 {
		e.nextWriteID++
		if !matchPreferred || len(shards) <= 1 || SimShardForRowID(shards, e.nextWriteID) == preferredShard {
			return e.nextWriteID
		}
	}
	return e.nextWriteID
}

// BeginInFlightTx opens a write transaction on the cluster resolved by gate.
// If accepted, it sits open on the tablet until CommitInFlightTx or LOCK TABLES drain.
func (e *SimEnv) BeginInFlightTx(gate *SimVTGate, shard, table string, pinned bool) (*SimOpenTx, error) {
	targetCluster := e.resolvePrimaryCluster(gate)
	targetShards := e.ShardsFor(targetCluster)
	hasPreferred := shard != "" && e.tabletFor(targetCluster, shard) != nil

	e.mu.Lock()
	e.nextTxID++
	txID := e.nextTxID
	writeID := e.allocWriteIDForShardLocked(targetShards, shard, hasPreferred)
	e.mu.Unlock()

	actualShard := SimShardForRowID(targetShards, writeID)
	tablet := e.tabletFor(targetCluster, actualShard)
	tx, err := tablet.BeginOpenTx(txID, table, writeID, pinned)
	if err != nil {
		return nil, err
	}
	e.mu.Lock()
	e.openTxs[txID] = tx
	e.mu.Unlock()
	return tx, nil
}

// CommitInFlightTx commits an open transaction if it hasn't already been drained.
func (e *SimEnv) CommitInFlightTx(txID int64) (bool, error) {
	e.mutateMu.Lock()
	defer e.mutateMu.Unlock()

	e.mu.Lock()
	tx := e.openTxs[txID]
	e.mu.Unlock()
	if tx == nil {
		return false, nil
	}
	tablet := e.tabletFor(tx.Cluster, tx.Shard)
	committed, err := tablet.CommitOpenTx(txID)
	if err != nil {
		return false, err
	}
	e.mu.Lock()
	delete(e.openTxs, txID)
	if committed {
		e.recordMutationLocked(RowOpInsert, tx.Table, tx.WriteID, fmt.Sprintf("tx-%d", tx.WriteID))
	}
	e.mu.Unlock()
	return committed, nil
}

// UnpinAllOpenTxs clears Pinned on all open transactions so LOCK TABLES can drain them.
func (e *SimEnv) UnpinAllOpenTxs() {
	for _, cl := range []*SimCluster{e.Source, e.Target} {
		for _, t := range cl.Tablets {
			t.mu.Lock()
			for _, tx := range t.openTxs {
				tx.Pinned = false
			}
			t.mu.Unlock()
		}
	}
}

func (e *SimEnv) recordMutationLocked(op RowOp, table string, rowID int64, payload string) {
	if _, ok := e.expectedTableRows[table]; !ok {
		e.expectedTableRows[table] = make(map[int64]string)
	}
	switch op {
	case RowOpDelete:
		delete(e.expectedTableRows[table], rowID)
	default:
		e.expectedTableRows[table][rowID] = payload
	}
}

// StepAllVReplication advances every Running VReplication stream across both
// clusters by up to maxEvents (<=0 means catch up completely).
func (e *SimEnv) StepAllVReplication(maxEvents int) (int, error) {
	total := 0
	for _, cl := range []*SimCluster{e.Target, e.Source} {
		for _, shard := range cl.Shards {
			t := e.tabletFor(cl.Role, shard)
			for _, st := range t.StreamsSnapshot() {
				if st.State != "Running" {
					continue
				}
				n, err := e.TMC.StepStream(t, st.ID, maxEvents)
				if err != nil {
					return total, err
				}
				total += n
			}
		}
	}
	return total, nil
}

// CreateRequest returns a ClusterMigrateCreateRequest wired to this SimEnv.
func (e *SimEnv) CreateRequest() *vtctldatapb.ClusterMigrateCreateRequest {
	return &vtctldatapb.ClusterMigrateCreateRequest{
		Workflow:       DefaultWorkflowName,
		SourceKeyspace: e.Cfg.SourceKeyspace,
		TargetKeyspace: e.Cfg.TargetKeyspace,
		SourceCluster:  DefaultSourceClusterName,
		TargetCluster:  DefaultTargetClusterName,
		SourceTopo: &topodatapb.TopoConfig{
			TopoType: simTopoType,
			Server:   e.Source.TopoAddr,
			Root:     "/vitess",
			Cells:    append([]string(nil), e.Cfg.Cells...),
		},
		TargetTopo: &topodatapb.TopoConfig{
			TopoType: simTopoType,
			Server:   e.Target.TopoAddr,
			Root:     "/vitess",
			Cells:    append([]string(nil), e.Cfg.Cells...),
		},
		Cells:       append([]string(nil), e.Cfg.Cells...),
		TargetCells: append([]string(nil), e.Cfg.Cells...),
		TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
		AutoStart:   true,
	}
}

// Create executes the real ClusterMigrateCreate RPC.
func (e *SimEnv) Create(ctx context.Context) error {
	_, err := e.Server.ClusterMigrateCreate(ctx, e.CreateRequest())
	if err == nil || e.HasWorkflowMeta(ctx) {
		e.mu.Lock()
		e.Lifecycle = LifecycleActive
		e.mu.Unlock()
	}
	return err
}

// ExpireSourceLock immediately revokes active topo lock leases on the source
// cluster only (modeling asymmetric single-cluster etcd lease expiry without
// advancing VReplication stream lag).
func (e *SimEnv) ExpireSourceLock() int {
	if e.Source == nil || e.Source.Locks == nil {
		return 0
	}
	return e.Source.Locks.expireAll()
}

// ExpireTargetLock immediately revokes active topo lock leases on the target
// cluster only (modeling asymmetric single-cluster etcd lease expiry without
// advancing VReplication stream lag).
func (e *SimEnv) ExpireTargetLock() int {
	if e.Target == nil || e.Target.Locks == nil {
		return 0
	}
	return e.Target.Locks.expireAll()
}

// ActiveTopoLocks returns the total number of currently held topo locks across
// source and target clusters (must be 0 when idle/quiescent).
func (e *SimEnv) ActiveTopoLocks() int {
	total := 0
	if e.Source != nil && e.Source.Locks != nil {
		total += e.Source.Locks.activeLockCount()
	}
	if e.Target != nil && e.Target.Locks != nil {
		total += e.Target.Locks.activeLockCount()
	}
	return total
}

// ReparentShardWithWrites simulates an unplanned failover where VTOrc promotes
// a new primary tablet (which may not have applied in-memory DeniedTables yet
// until RefreshState runs) AND new client writes immediately commit on the
// promoted primary while the old demoted primary stays frozen at its old GTID.
func (e *SimEnv) ReparentShardWithWrites(ctx context.Context, clusterName, shard string, extraWrites int) error {
	if err := e.ReparentShard(ctx, clusterName, shard); err != nil {
		return err
	}
	if extraWrites <= 0 {
		return nil
	}
	cluster := e.Source
	if clusterName == "target" {
		cluster = e.Target
	}
	tbl := e.Cfg.Tables[0]
	// Only commit writes on the promoted primary when this cluster is the
	// current active writer (not already fenced by DeniedTables in topo).
	t := e.tabletFor(clusterName, shard)
	if t == nil || t.IsDenied(tbl) {
		return nil
	}
	for range extraWrites {
		e.mu.Lock()
		id := e.allocWriteIDForShardLocked(cluster.Shards, shard, true)
		e.mu.Unlock()
		payload := fmt.Sprintf("reparent-w-%d", id)
		if err := t.Mutate(RowOpInsert, tbl, id, payload); err != nil {
			continue
		}
		e.mu.Lock()
		e.recordMutationLocked(RowOpInsert, tbl, id, payload)
		e.mu.Unlock()
	}
	return nil
}

// SwitchTraffic executes the real ClusterMigrateSwitchTraffic RPC.
func (e *SimEnv) SwitchTraffic(ctx context.Context, types []topodatapb.TabletType, force bool) error {
	_, err := e.Server.ClusterMigrateSwitchTraffic(ctx, &vtctldatapb.ClusterMigrateSwitchTrafficRequest{
		Workflow:       DefaultWorkflowName,
		TargetKeyspace: e.Cfg.TargetKeyspace,
		TabletTypes:    types,
		Force:          force,
	})
	return err
}

// ReverseTraffic executes the real ClusterMigrateReverseTraffic RPC.
func (e *SimEnv) ReverseTraffic(ctx context.Context, types []topodatapb.TabletType, force bool) error {
	_, err := e.Server.ClusterMigrateReverseTraffic(ctx, &vtctldatapb.ClusterMigrateSwitchTrafficRequest{
		Workflow:       DefaultWorkflowName,
		TargetKeyspace: e.Cfg.TargetKeyspace,
		TabletTypes:    types,
		Force:          force,
	})
	return err
}

func (e *SimEnv) targetPrimaryWritable() bool {
	if len(e.Target.Shards) == 0 || len(e.Cfg.Tables) == 0 {
		return false
	}
	t := e.tabletFor("target", e.Target.Shards[0])
	tbl := e.Cfg.Tables[0]
	return t != nil && t.HasTable(tbl) && !t.IsDenied(tbl)
}

// Complete executes the real ClusterMigrateComplete RPC.
func (e *SimEnv) Complete(ctx context.Context, cleanupSource, ignoreSource bool) error {
	wasActive := e.HasWorkflowMeta(ctx)
	_, err := e.Server.ClusterMigrateComplete(ctx, &vtctldatapb.ClusterMigrateCompleteRequest{
		Workflow:             DefaultWorkflowName,
		TargetKeyspace:       e.Cfg.TargetKeyspace,
		CleanupSource:        cleanupSource,
		IgnoreSourceKeyspace: ignoreSource,
	})
	// Recognize ambiguous after-commit reply drop ONLY when Complete actually
	// committed (target is live/writable and meta is gone) — never confuse a
	// failed Complete racing against a succeeding Cancel.
	if err == nil || (wasActive && errors.Is(err, ErrInjectedFault) && !e.HasWorkflowMeta(ctx) && e.targetPrimaryWritable()) {
		e.mu.Lock()
		if !e.HasWorkflowMeta(ctx) {
			e.Lifecycle = LifecycleCompleted
			e.CleanupSourceCompleted = cleanupSource
		}
		e.mu.Unlock()
	}
	return err
}

// Cancel executes the real ClusterMigrateCancel RPC.
func (e *SimEnv) Cancel(ctx context.Context, keepData bool) error {
	return e.CancelWithIgnoreSource(ctx, keepData, false)
}

// CancelWithIgnoreSource executes ClusterMigrateCancel with optional ignore_source_keyspace.
func (e *SimEnv) CancelWithIgnoreSource(ctx context.Context, keepData, ignoreSource bool) error {
	wasActive := e.HasWorkflowMeta(ctx)
	_, err := e.Server.ClusterMigrateCancel(ctx, &vtctldatapb.ClusterMigrateCancelRequest{
		Workflow:             DefaultWorkflowName,
		TargetKeyspace:       e.Cfg.TargetKeyspace,
		KeepData:             keepData,
		IgnoreSourceKeyspace: ignoreSource,
	})
	if err == nil || (wasActive && errors.Is(err, ErrInjectedFault) && !e.HasWorkflowMeta(ctx) && !e.targetPrimaryWritable()) {
		e.mu.Lock()
		if !e.HasWorkflowMeta(ctx) {
			e.Lifecycle = LifecycleCancelled
			e.CancelKeepData = keepData
		}
		e.mu.Unlock()
	}
	return err
}

// JournalSnapshot holds a read-only view of the durable ClusterMigrate journal.
type JournalSnapshot struct {
	// Exists is true if a durable journal record is present in target topo.
	Exists bool

	// Phase is the journal phase (pre_ponr, ponr_reached, switching_reads, completing, cancelling).
	Phase string

	// Direction is the journal direction (forward, backward, complete, cancel).
	Direction string

	// ReadReplica is true when a switching_reads journal includes REPLICA.
	ReadReplica bool

	// ReadRdonly is true when a switching_reads journal includes RDONLY.
	ReadRdonly bool
}

func (e *SimEnv) isSecondaryFinalizing(ctx context.Context) bool {
	e.Faults.SetPaused(true)
	defer e.Faults.SetPaused(false)
	key := "cluster_migrate_journal:billing:bill_wf"
	entries, err := e.Target.Topo.GetMetadata(ctx, key)
	if err != nil {
		return false
	}
	raw, ok := entries[key]
	if !ok {
		return false
	}
	return strings.Contains(raw, `"cancelling"`) || strings.Contains(raw, `"completing"`)
}

// InspectJournal reads the current durable journal from target topo with faults paused.
func (e *SimEnv) InspectJournal(ctx context.Context) JournalSnapshot {
	e.Faults.SetPaused(true)
	defer e.Faults.SetPaused(false)
	key := fmt.Sprintf("cluster_migrate_journal:%s:%s", e.Cfg.TargetKeyspace, DefaultWorkflowName)
	entries, err := e.Target.Topo.GetMetadata(ctx, key)
	if err == nil {
		if raw, ok := entries[key]; ok {
			var parsed struct {
				Phase       string `json:"phase"`
				Direction   string `json:"direction"`
				ReadReplica bool   `json:"read_replica"`
				ReadRdonly  bool   `json:"read_rdonly"`
			}
			if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
				return JournalSnapshot{Exists: true}
			}
			return JournalSnapshot{
				Exists:      true,
				Phase:       parsed.Phase,
				Direction:   parsed.Direction,
				ReadReplica: parsed.ReadReplica,
				ReadRdonly:  parsed.ReadRdonly,
			}
		}
	}
	// An uncommitted Create stores Creating=true atomically inside workflow metadata.
	metaKey := fmt.Sprintf("cluster_migrate:%s:%s", e.Cfg.TargetKeyspace, DefaultWorkflowName)
	if mEntries, mErr := e.Target.Topo.GetMetadata(ctx, metaKey); mErr == nil {
		if mRaw, ok := mEntries[metaKey]; ok {
			var m struct {
				Creating bool `json:"creating"`
			}
			if json.Unmarshal([]byte(mRaw), &m) == nil && m.Creating {
				return JournalSnapshot{
					Exists:    true,
					Phase:     "cancelling",
					Direction: "cancel",
				}
			}
		}
	}
	return JournalSnapshot{}
}

// HasActiveJournal reports whether a durable switch journal currently exists in target topo.
func (e *SimEnv) HasActiveJournal(ctx context.Context) bool {
	return e.InspectJournal(ctx).Exists
}

// WritesOnTarget reports whether target topo's primary keyspace routing rule
// currently points locally to TargetKeyspace.
func (e *SimEnv) WritesOnTarget(ctx context.Context) bool {
	e.Faults.SetPaused(true)
	defer e.Faults.SetPaused(false)
	rules, err := topotools.GetKeyspaceRouteTargets(ctx, e.Target.Topo)
	if err != nil {
		return false
	}
	return rules[e.Cfg.TargetKeyspace] == (topo.KeyspaceRoute{Keyspace: e.Cfg.TargetKeyspace})
}

// LifecycleState returns a thread-safe snapshot of lifecycle and cluster flags.
func (e *SimEnv) LifecycleState() (lc MigrationLifecycle, cancelKeepData, sourceDestroyed, secondaryActive bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.Lifecycle, e.CancelKeepData, e.SourceDestroyed, e.SecondaryActive
}

// HasWorkflowMeta reports whether durable ClusterMigrate metadata exists in target topo.
func (e *SimEnv) HasWorkflowMeta(ctx context.Context) bool {
	e.Faults.SetPaused(true)
	defer e.Faults.SetPaused(false)
	key := fmt.Sprintf("cluster_migrate:%s:%s", e.Cfg.TargetKeyspace, DefaultWorkflowName)
	entries, err := e.Target.Topo.GetMetadata(ctx, key)
	return err == nil && len(entries) > 0
}

// CheckInvariants verifies all ClusterMigrate safety invariants directly against
// the live topo, tablets, VReplication streams, and exact row-value oracle.
func (e *SimEnv) CheckInvariants(ctx context.Context) error {
	e.Faults.SetPaused(true)
	defer e.Faults.SetPaused(false)

	e.mu.Lock()
	midErr := e.midOpViolation
	e.mu.Unlock()
	if midErr != nil {
		return midErr
	}
	if err := e.checkSingleWriterAndNoLostWrites(); err != nil {
		return err
	}
	if err := e.checkNoDuplicatesAndNoVReplLoop(); err != nil {
		return err
	}
	if err := e.checkPreExistingTables(); err != nil {
		return err
	}
	if err := e.checkRoutingAndLifecyclePostconditions(ctx); err != nil {
		return err
	}
	return nil
}

func (e *SimEnv) checkSingleWriterAndNoLostWrites() error {
	e.mutateMu.Lock()
	defer e.mutateMu.Unlock()
	e.mu.Lock()
	defer e.mu.Unlock()

	// 1. SingleWriter & 2. Keyspace-wide ExactRowParity (works across identical
	//    AND mismatched shard counts, verifying every row sits on its exact hash shard!):
	for _, tbl := range e.Cfg.Tables {
		anySrcWritable := false
		allSrcWritable := !e.SourceDestroyed
		srcRows := make(map[int64]string)
		srcPlacementOK := !e.SourceDestroyed
		for _, shard := range e.Source.Shards {
			srcT := e.Source.Tablets[shard]
			w := !e.SourceDestroyed && srcT.HasTable(tbl) && !srcT.IsDenied(tbl)
			if w {
				anySrcWritable = true
			} else {
				allSrcWritable = false
			}
			if !e.SourceDestroyed {
				for id, val := range srcT.SnapshotRows(tbl) {
					if SimShardForRowID(e.Source.Shards, id) != shard {
						return fmt.Errorf("INVARIANT ShardPlacement VIOLATED on source/%s table=%s: row %d belongs on %s",
							shard, tbl, id, SimShardForRowID(e.Source.Shards, id))
					}
					if _, dup := srcRows[id]; dup {
						srcPlacementOK = false
					}
					srcRows[id] = val
				}
			}
		}

		anyDstWritable := false
		allDstWritable := true
		dstRows := make(map[int64]string)
		dstPlacementOK := true
		for _, shard := range e.Target.Shards {
			dstT := e.Target.Tablets[shard]
			w := dstT.HasTable(tbl) && !dstT.IsDenied(tbl)
			if w {
				anyDstWritable = true
			} else {
				allDstWritable = false
			}
			for id, val := range dstT.SnapshotRows(tbl) {
				if SimShardForRowID(e.Target.Shards, id) != shard {
					return fmt.Errorf("INVARIANT ShardPlacement VIOLATED on target/%s table=%s: row %d belongs on %s",
						shard, tbl, id, SimShardForRowID(e.Target.Shards, id))
				}
				if _, dup := dstRows[id]; dup {
					dstPlacementOK = false
				}
				dstRows[id] = val
			}
		}

		if anySrcWritable && anyDstWritable {
			return fmt.Errorf("INVARIANT SingleWriter VIOLATED on table=%s: BOTH source and target have writable shards!", tbl)
		}

		expected := e.expectedTableRows[tbl]
		srcMatches := srcPlacementOK && exactRowMatch(srcRows, expected)
		dstMatches := dstPlacementOK && exactRowMatch(dstRows, expected)

		if allSrcWritable && !srcMatches {
			return fmt.Errorf("INVARIANT ExactRowParity VIOLATED: source table=%s is writable but diverges from oracle (src=%d expected=%d)",
				tbl, len(srcRows), len(expected))
		}
		if allDstWritable && !dstMatches {
			return fmt.Errorf("INVARIANT ExactRowParity VIOLATED: target table=%s is writable but diverges from oracle (dst=%d expected=%d)",
				tbl, len(dstRows), len(expected))
		}
		if !srcMatches && !dstMatches {
			return fmt.Errorf("INVARIANT NoLostWrites VIOLATED on table=%s: NEITHER source nor target matches oracle (src=%d dst=%d expected=%d)",
				tbl, len(srcRows), len(dstRows), len(expected))
		}
		if e.Lifecycle == LifecycleCompleted && !dstMatches {
			return fmt.Errorf("INVARIANT CompletedExactParity VIOLATED on table=%s: target diverges from oracle (dst=%d expected=%d)",
				tbl, len(dstRows), len(expected))
		}
		if e.Lifecycle == LifecycleCancelled && !srcMatches {
			return fmt.Errorf("INVARIANT CancelledExactParity VIOLATED on table=%s: source diverges from oracle (src=%d expected=%d)",
				tbl, len(srcRows), len(expected))
		}
	}
	return nil
}

func (e *SimEnv) checkNoDuplicatesAndNoVReplLoop() error {
	e.mu.Lock()
	srcTablets := make([]*SimTablet, 0, len(e.Source.Shards))
	for _, shard := range e.Source.Shards {
		srcTablets = append(srcTablets, e.Source.Tablets[shard])
	}
	dstTablets := make([]*SimTablet, 0, len(e.Target.Shards))
	for _, shard := range e.Target.Shards {
		dstTablets = append(dstTablets, e.Target.Tablets[shard])
	}
	e.mu.Unlock()

	anySrcRunning := false
	for _, srcT := range srcTablets {
		if dups := srcT.DuplicateWrites(); dups > 0 {
			return fmt.Errorf("INVARIANT NoDuplicates VIOLATED on source/%s: %d duplicate direct writes", srcT.Shard, dups)
		}
		if srcT.HasRunningStream() {
			anySrcRunning = true
		}
	}
	anyDstRunning := false
	for _, dstT := range dstTablets {
		if dups := dstT.DuplicateWrites(); dups > 0 {
			return fmt.Errorf("INVARIANT NoDuplicates VIOLATED on target/%s: %d duplicate direct writes", dstT.Shard, dups)
		}
		if dstT.HasRunningStream() {
			anyDstRunning = true
		}
	}
	if anySrcRunning && anyDstRunning {
		return errors.New("INVARIANT NoVReplicationLoop VIOLATED: BOTH forward and reverse VReplication are Running simultaneously!")
	}
	return nil
}

func (e *SimEnv) checkPreExistingTables() error {
	e.mu.Lock()
	dstTablets := make([]*SimTablet, 0, len(e.Target.Shards))
	for _, shard := range e.Target.Shards {
		dstTablets = append(dstTablets, e.Target.Tablets[shard])
	}
	e.mu.Unlock()

	for _, tbl := range e.Cfg.PreExistingTargetTables {
		for _, dstT := range dstTablets {
			if !dstT.HasTable(tbl) {
				return fmt.Errorf("INVARIANT PreExistingTablesPreserved VIOLATED: pre-existing target table %s dropped on shard %s", tbl, dstT.Shard)
			}
		}
	}
	return nil
}

func (e *SimEnv) checkRoutingAndLifecyclePostconditions(ctx context.Context) error {
	// Cancel(KeepData=true) MUST retain DeniedTables on target so stale vtgate-b
	// cannot land stray writes on the cancelled target.
	if e.Lifecycle == LifecycleCancelled && e.CancelKeepData {
		for _, shard := range e.Target.Shards {
			t := e.tabletFor("target", shard)
			for _, tbl := range e.Cfg.Tables {
				if t.HasTable(tbl) && !t.IsDenied(tbl) {
					return fmt.Errorf("INVARIANT CancelKeepDataFenced VIOLATED: target shard=%s table=%s is writable after Cancel --keep-data", shard, tbl)
				}
			}
		}
	}

	// Complete MUST remove forward streams, reverse streams (when source alive),
	// external cluster registration (unless a secondary workflow still references
	// the same peer), routing rules on target, and workflow metadata.
	if e.Lifecycle == LifecycleCompleted {
		vc, err := e.Target.Topo.GetExternalVitessCluster(ctx, DefaultSourceClusterName)
		if !e.SecondaryActive && err == nil && vc != nil {
			return fmt.Errorf("INVARIANT CompleteCleanTarget VIOLATED: external cluster %s still registered on target", DefaultSourceClusterName)
		}
		rules, err := e.Target.Topo.GetKeyspaceRoutingRules(ctx)
		if err == nil {
			for _, r := range rules.GetRules() {
				if r.FromKeyspace == e.Cfg.TargetKeyspace || strings.HasPrefix(r.FromKeyspace, e.Cfg.TargetKeyspace+"@") {
					return fmt.Errorf("INVARIANT CompleteCleanTarget VIOLATED: stale routing rule %v on target", r)
				}
			}
		}
		for _, shard := range e.Target.Shards {
			for _, st := range e.tabletFor("target", shard).StreamsSnapshot() {
				if st.Workflow == DefaultWorkflowName {
					return fmt.Errorf("INVARIANT NoOrphanedResources VIOLATED: forward stream %d survived Complete on target/%s", st.ID, shard)
				}
			}
		}
	}

	// Cancel(KeepData=false) MUST drop created tables, clear DeniedTables, remove
	// forward streams, and remove target routing rules (when no newer workflow
	// has been created and no journal is pending).
	if e.Lifecycle == LifecycleCancelled && !e.CancelKeepData && !e.HasWorkflowMeta(ctx) && !e.HasActiveJournal(ctx) {
		for _, shard := range e.Target.Shards {
			t := e.tabletFor("target", shard)
			for _, st := range t.StreamsSnapshot() {
				if st.Workflow == DefaultWorkflowName {
					return fmt.Errorf("INVARIANT NoOrphanedResources VIOLATED: forward stream %d survived Cancel on target/%s", st.ID, shard)
				}
			}
			for _, tbl := range e.Cfg.Tables {
				if t.HasTable(tbl) {
					return fmt.Errorf("INVARIANT NoOrphanedResources VIOLATED: table %s survived Cancel(keepData=false) on target/%s", tbl, shard)
				}
			}
		}
		rules, err := e.Target.Topo.GetKeyspaceRoutingRules(ctx)
		if err == nil {
			for _, r := range rules.GetRules() {
				if r.FromKeyspace == e.Cfg.TargetKeyspace || strings.HasPrefix(r.FromKeyspace, e.Cfg.TargetKeyspace+"@") {
					return fmt.Errorf("INVARIANT NoOrphanedResources VIOLATED: stale routing rule %v survived Cancel on target", r)
				}
			}
		}
	}

	// Overlapping peer isolation: while SecondaryActive is true AND the secondary
	// workflow itself is not mid-finalization (cancelling/completing), BOTH peer
	// registrations (sourceCluster on target, targetCluster on source) MUST remain
	// intact even if the primary workflow cancels, completes, or rolls back!
	if e.SecondaryActive && !e.SourceDestroyed && !e.isSecondaryFinalizing(ctx) {
		if vc, err := e.Target.Topo.GetExternalVitessCluster(ctx, DefaultSourceClusterName); err != nil || vc == nil {
			return fmt.Errorf("INVARIANT PeerRefCount VIOLATED: %s deleted from target topo while secondary workflow still active (err=%v)", DefaultSourceClusterName, err)
		}
		if vc, err := e.Source.Topo.GetExternalVitessCluster(ctx, DefaultTargetClusterName); err != nil || vc == nil {
			return fmt.Errorf("INVARIANT PeerRefCount VIOLATED: %s deleted from source topo while secondary workflow still active (err=%v)", DefaultTargetClusterName, err)
		}
	}

	// When a workflow exists in topo and no crash journal is pending, EVERY cell
	// on both clusters' SrvVSchemas MUST agree on primary, @replica, and @rdonly
	// ownership, and the routed primary owner MUST NOT be write-denied.
	if e.Lifecycle == LifecycleActive && e.HasWorkflowMeta(ctx) && !e.HasActiveJournal(ctx) && !e.SourceDestroyed {
		parser := sqlparser.NewTestParser()
		var firstOwner *SimCluster
		var firstRepTarget, firstRdTarget bool
		for idx, cell := range e.Cfg.Cells {
			srcSVS, err1 := e.Source.Topo.GetSrvVSchema(ctx, cell)
			dstSVS, err2 := e.Target.Topo.GetSrvVSchema(ctx, cell)
			if err1 != nil || err2 != nil {
				return fmt.Errorf("failed to read SrvVSchema(%s) for invariant check: %v / %v", cell, err1, err2)
			}
			srcVS := vindexes.BuildVSchema(srcSVS, parser)
			dstVS := vindexes.BuildVSchema(dstSVS, parser)

			srcPointsTarget := false
			if r, ok := srcVS.ExternalKeyspaceRoutes[e.Cfg.SourceKeyspace]; ok && r.ExternalCluster != "" {
				srcPointsTarget = true
			}
			dstPointsSource := false
			if r, ok := dstVS.ExternalKeyspaceRoutes[e.Cfg.TargetKeyspace]; ok && r.ExternalCluster != "" {
				dstPointsSource = true
			}
			if srcPointsTarget == dstPointsSource {
				return fmt.Errorf("INVARIANT RoutingConsistency VIOLATED in cell=%s: sourcePointsTarget=%v targetPointsSource=%v (split or cyclic primary route!)",
					cell, srcPointsTarget, dstPointsSource)
			}
			owner := e.Source
			if srcPointsTarget {
				owner = e.Target
			}
			if idx == 0 {
				firstOwner = owner
			} else if owner != firstOwner {
				return fmt.Errorf("INVARIANT MultiCellRoutingConsistency VIOLATED: cell=%s routes primary to %s while cell=%s routes to %s",
					cell, owner.Role, e.Cfg.Cells[0], firstOwner.Role)
			}

			for _, shard := range owner.Shards {
				t := e.tabletFor(owner.Role, shard)
				for _, tbl := range e.Cfg.Tables {
					if !t.HasTable(tbl) {
						return fmt.Errorf("INVARIANT RoutingConsistency VIOLATED: routed primary owner %s/%s is MISSING migrated table %s while no journal is active",
							owner.Role, shard, tbl)
					}
					if t.IsDenied(tbl) {
						return fmt.Errorf("INVARIANT RoutingConsistency VIOLATED: routed primary owner %s/%s has table %s write-denied while no journal is active",
							owner.Role, shard, tbl)
					}
				}
			}

			srcRepTarget := false
			if r, ok := srcVS.ExternalKeyspaceRoutes[e.Cfg.SourceKeyspace+"@replica"]; ok && r.ExternalCluster != "" {
				srcRepTarget = true
			}
			dstRepSource := false
			if r, ok := dstVS.ExternalKeyspaceRoutes[e.Cfg.TargetKeyspace+"@replica"]; ok && r.ExternalCluster != "" {
				dstRepSource = true
			}
			if srcRepTarget == dstRepSource {
				return fmt.Errorf("INVARIANT ReplicaRoutingConsistency VIOLATED in cell=%s: sourceRepPointsTarget=%v targetRepPointsSource=%v",
					cell, srcRepTarget, dstRepSource)
			}

			srcRdTarget := false
			if r, ok := srcVS.ExternalKeyspaceRoutes[e.Cfg.SourceKeyspace+"@rdonly"]; ok && r.ExternalCluster != "" {
				srcRdTarget = true
			}
			dstRdSource := false
			if r, ok := dstVS.ExternalKeyspaceRoutes[e.Cfg.TargetKeyspace+"@rdonly"]; ok && r.ExternalCluster != "" {
				dstRdSource = true
			}
			if srcRdTarget == dstRdSource {
				return fmt.Errorf("INVARIANT RdonlyRoutingConsistency VIOLATED in cell=%s: sourceRdPointsTarget=%v targetRdPointsSource=%v",
					cell, srcRdTarget, dstRdSource)
			}

			if idx == 0 {
				firstRepTarget = srcRepTarget
				firstRdTarget = srcRdTarget
			} else {
				if srcRepTarget != firstRepTarget {
					return fmt.Errorf("INVARIANT MultiCellReplicaRouting VIOLATED: cell=%s repTarget=%v != cell=%s repTarget=%v",
						cell, srcRepTarget, e.Cfg.Cells[0], firstRepTarget)
				}
				if srcRdTarget != firstRdTarget {
					return fmt.Errorf("INVARIANT MultiCellRdonlyRouting VIOLATED: cell=%s rdTarget=%v != cell=%s rdTarget=%v",
						cell, srcRdTarget, e.Cfg.Cells[0], firstRdTarget)
				}
			}
		}
	}
	return nil
}

func exactRowMatch(actual, expected map[int64]string) bool {
	if len(actual) != len(expected) {
		return false
	}
	for id, wantVal := range expected {
		gotVal, ok := actual[id]
		if !ok || gotVal != wantVal {
			return false
		}
	}
	return true
}
