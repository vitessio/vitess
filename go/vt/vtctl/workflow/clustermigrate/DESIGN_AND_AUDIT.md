# ClusterMigrate: Architecture, Safety Model, Audit Ledger, and Verification

`ClusterMigrate` migrates a keyspace between two independent Vitess topologies (for example from a local cluster topology to a federated topology) with near-zero write downtime, `vtgate` write buffering, reversible primary and read traffic switches, crash recovery, and fencing against delayed or zombie operators.

This document records the architecture, safety invariants, all 37 production bugs found and fixed during simulation and audits, verification results, and the remaining open issues and deferred parity items.

---

## 1. Architecture Overview

### Package Layout

| Layer | Paths | Responsibility |
| --- | --- | --- |
| Wire & Topo | `proto/{query,topodata,vschema,vtctldata,vtctlservice}.proto`, `go/vt/topo/{external_keyspace,metadata,srv_vschema,vschema}.go`, `go/vt/topo/etcd2topo/server.go`, `go/vt/topotools/routing_rules.go` | Structured `KeyspaceRoutingRule.to_external_cluster`, `query.Target.external_cluster`, `TopoConfig.credential_name`, process-local `TopoCredentialProfile` lookup, and versioned CAS for routing rules, `SrvVSchema`, and metadata |
| Topo Federation | `go/vt/srvtopo/{peer_topo,resilient_server,resolver,keyspace_filtering_server,read_only_server}.go` | Asynchronous `peerTopoManager` connections to external cluster topos, `SrvKeyspace` and `SrvVSchema` watching, and cluster-aware shard resolution |
| VTGate Data Plane | `go/vt/vtgate/{peer_gateway,tabletgateway,vschema_manager,executor,plan_execute,scatter_conn,tx_conn,plugin_mysql_server}.go`, `go/vt/vtgate/vindexes/vschema.go`, `go/vt/vtgate/executorcontext/{safe_session,vcursor_impl}.go`, `go/vt/vtgate/buffer/{buffer,shard_buffer}.go`, `go/vt/discovery/keyspace_events.go`, `go/vt/vttablet/queryservice/wrapped.go` | Per-peer `HealthCheck` and `KeyspaceEventWatcher`, background peer hot-swap, cluster-aware `VSchema` and `SafeSession` isolation, cross-cluster split-tx abort, and cluster-scoped failover buffering |
| Server-Side Fencing | `go/vt/vttablet/tmclient/fencing.go`, `go/vt/vttablet/tabletmanager/{fencing,rpc_actions,rpc_query,rpc_schema,rpc_vreplication,tm_init}.go` | Backward-compatible monotonic `(scope, epoch)` fencing tokens carried in context and gRPC metadata (`x-vt-fencing-scope`, `x-vt-fencing-epoch`) and enforced against in-memory high-water + authoritative topo metadata |
| Control Plane | `go/vt/vtctl/workflow/clustermigrate/{service,state,routing,shards,fenced_tmc,create,switch,finalize}.go`, `go/vt/vtctl/workflow/cluster_migrate_delegate.go`, `go/cmd/vtctldclient/command/vreplication/clustermigrate/` | Dual-topo locking, persistent fencing epochs, durable CAS journals (`pre_ponr`, `ponr_reached`, `switching_reads`, `completing`, `cancelling`), reversible write/read switching, and reference-counted peer cleanup |
| Verification | `go/vt/vtctl/workflow/clustermigratesim/`, `go/vt/vtctl/workflow/clustermigrate/dst/`, `examples/cluster_migrate_poc/{dst,sim,tla,ui,verify}` | Deterministic simulator, real in-process `vtgate` SQL stack, Hegel stateful PBT, Antithesis-style multiverse DST, Buggify mutation self-tests, exhaustive `1..N` boundary sweeps, TLA+ spec, and Docker E2E demo |

### Core Protocol Lifecycle

1. **Create (`create.go`)**
   - Locks both keyspaces in canonical topology order (`canonicalTopoKey`), bumps persistent per-keyspace monotonic fencing epochs (`cluster_migrate_fence:<keyspace>`), and verifies source is writable and target has no live conflicting tables or routes.
   - Atomically records `clusterMigrateMeta{Creating: true}` with versioned CAS on target topo, registers bidirectional `ExternalVitessCluster` entries and per-workflow peer markers, sets target `DeniedTables` before creating tables or streams, creates VReplication streams from source to target, writes pre-warmed routing rules (`target -> (sourceCluster, sourceKs)`), rebuilds `SrvVSchema` on both clusters, and commits `Creating: false` with CAS.
   - Any failure rolls back partial artifacts while retaining `DeniedTables` on target shards whose tables could not be confirmed dropped.

2. **SwitchTraffic / ReverseTraffic (`switch.go`)**
   - Re-loads `clusterMigrateMeta` under dual keyspace locks and bumps fencing epochs on both clusters.
   - **Reads (`REPLICA`, `RDONLY`)**: Validates lag and copy completion, persists a `switching_reads` CAS journal recording pending tablet types, updates read routing rules on both clusters, rebuilds `SrvVSchema` on both clusters, and clears the journal.
   - **Writes (`PRIMARY`)**:
     - Persists `pre_ponr` CAS journal.
     - **Step 1a**: Sets `DeniedTables` on `from` primaries and verifies every primary refreshed (`--force` only tolerates unreachable non-primary replicas, never a failed primary).
     - **Step 1b**: Drains in-flight transactions on fresh topo `from` primaries using `ExecuteMultiFetchAsDba` with `SET SESSION lock_wait_timeout`, `LOCK TABLES ... READ`, and `UNLOCK TABLES`, then re-checks all shards for untracked tables.
     - **Step 1c**: Collects authoritative `PrimaryPosition` on fresh topo `from` primaries.
     - **Step 2**: Waits for `to` VReplication streams to reach those exact positions and freezes them.
     - **Step 3**: Creates stopped reverse VReplication streams on `from` starting at `to`'s primary positions, with vindex-qualified `in_keyrange` rules and full fan-in when primary vindexes differ.
     - **Point of No Return (PoNR)**: Persists `ponr_reached` with CAS. If that save returns an ambiguous error, re-reads topo state before deciding whether to roll back or proceed. Past PoNR, detaches from caller cancellation (`context.WithoutCancel` with a bounded timeout).
     - **Steps 4 to 6**: Unfences `to` primaries, flips write routing rules on both clusters, rebuilds `SrvVSchema` (triggering `vtgate` buffer drain), starts reverse VReplication on `from`, and deletes the journal.

3. **Complete / Cancel (`finalize.go`)**
   - Persists `completing` or `cancelling` CAS journals before mutating streams, tables, or routes.
   - `Complete` verifies `PRIMARY`, `@replica`, and `@rdonly` routes are on target and no forward stream is running (`anyRunning`), deletes forward and reverse streams, removes routing rules, keeps retired source `DeniedTables` intact, cleans up unreferenced peers, and deletes `meta` before the journal. Supports disaster recovery with `--ignore-source-keyspace`.
   - `Cancel` blocks if writes are on target (or if `--ignore-source-keyspace` is passed while reads are on target), deletes streams, removes routing rules and rebuilds `SrvVSchema` on both clusters **before** running `DROP TABLE` on target, only lifts `DeniedTables` for tables confirmed dropped, unfences source, cleans up unreferenced peers, and deletes `meta` before the journal.

---

## 2. Safety Invariants

All invariants are checked continuously on every DST tick, between mutating RPCs during mid-operation write interleaving, and after quiescence healing:

1. **SingleWriter**: At no point in time can both source and target primaries accept writes for the same migrated table (including across primary reparents, failed drops, rollbacks, and delayed zombie RPCs).
2. **ExactRowParity**: Every writable shard and table matches the keyspace-wide expected row oracle across `INSERT`, `UPDATE`, `DELETE`, in-flight transactions, and mismatched shard topologies (`0 -> 2`, `2 -> 4`, `2 -> 1`).
3. **ShardPlacement**: Every row on every sharded cluster resides in the exact shard dictated by Vitess `vindexes.Hash`.
4. **RoutingConsistency**: Every cell on both clusters agrees on `PRIMARY`, `@replica`, and `@rdonly` routing rules with no cycles, no dangling pointers to a destroyed source, and no active primary route pointing to a write-denied shard outside an active transition journal.
5. **StrictSerializability**: `PRIMARY` reads observe read-your-writes and monotonic progression with no phantoms, and stale reads on demoted or write-denied primaries are rejected.
6. **NoOrphanedResources & NoLeakedTopoLocks**: After `Complete` or `Cancel` converges, zero streams, routing rules, peer markers, workflow metadata, journals, dropped tables, or held topo locks remain (while preserving shared peers when an overlapping workflow is active).

---

## 3. Production Bugs Found and Fixed (37 Total)

### Phase 1: Hegel Stateful PBT & Exhaustive Crash Matrix (Bugs #1 to #15)

| # | Area | Bug | Fix |
| --- | --- | --- | --- |
| 1 | `create.go` | `Create` ran `ApplySchema` before setting target `DeniedTables`, and rollback did not drop `createdTables`, leaving writable target tables on partial failure (split-brain). | Set target `DeniedTables` before schema/stream creation and drop `createdTables` + streams before lifting `DeniedTables` on rollback. |
| 2 | `finalize.go` | `Complete --cleanup-source` lifted `DeniedTables` on retired source without dropping source tables, leaving both clusters writable with no replication. | Retain `DeniedTables` on the retired source keyspace during `--cleanup-source`. |
| 3 | `finalize.go` | `Complete` did not check for pending switch journals. | Reject `Complete` whenever a non-completing journal exists. |
| 4 | `finalize.go` | Crashing `Complete` mid-stream-deletion caused retry to fail permanently (`forward streams are not frozen`). | Persist durable `journalPhaseCompleting` before deleting streams or routes. |
| 5 | `routing.go`, `srv_vschema.go` | `topo.GetMetadata` uses SQL `LIKE` matching (`%`), so prefix lookups without `%` returned empty and deleted shared peer clusters used by concurrent migrations. | Namespace per-workflow peer markers (`cluster_migrate_peer:<peer>:<targetKs>:<wf>`) and append `%` wildcards. |
| 6 | `finalize.go` | `Cancel` lifted target `DeniedTables` before running `DROP TABLE`, creating split-brain if `DROP TABLE` failed. | Drop `CreatedTables` first and only clear `DeniedTables` for tables confirmed dropped. |
| 7 | `finalize.go` | Crashing `Cancel` late left orphan metadata with deleted routes and no journal. | Persist symmetric `journalPhaseCancelling` before mutating streams, tables, or routes. |
| 8 | `finalize.go`, `routing.go` | Deleting journal before `meta` broke retry after crash on `DeleteMetadata(meta)`, and `cleanupPeerIfUnreferenced` swallowed marker-delete errors and leaked peers. | Delete `meta` before journal and propagate all non-`NoNode` delete errors. |
| 9 | `create.go` | Crashing `Cancel` on final journal delete left an orphan `cancelling` journal that blocked `SwitchTraffic` after recreating the same workflow name. | Clear stale journals during `Create`. |
| 10 | `switch.go`, `finalize.go` | TOCTOU race: operations loaded `meta` before acquiring dual keyspace locks, letting a waiting `ReverseTraffic` write stale routes after `Complete`. | Re-load `meta` under the keyspace locks in `SwitchTraffic`, `Cancel`, and `Complete`. |
| 11 | `switch.go`, `finalize.go` | `ReverseTraffic` over an opposite-direction PoNR journal overwrote the journal and its `rollbackPrePoNR` deleted target's frozen forward workflow. | Reject opposite-direction switches while a journal is pending, never delete target's forward workflow during reverse pre-PoNR rollback, and verify `!anyRunning` in `Complete`. |
| 12 | `switch.go` | Read switches had no durable journal, leaving `@replica`/`@rdonly` split across clusters on crash without blocking `Complete`. | Add `journalPhaseSwitchingReads` persisted before updating read routes and cleared after both `SrvVSchema` rebuilds succeed. |
| 13 | `finalize.go` | After `DeleteMetadata(meta)` succeeded in `Complete`/`Cancel`, returning an error on trailing journal delete told callers to retry into `NOT_FOUND`. | Treat post-`meta`-delete journal cleanup errors as non-fatal warnings. |
| 14 | `finalize.go` | `Complete`/`Cancel` removed target's source peer before cleaning up `sourceTs`, breaking retries after a crash mid-cleanup. | Clean up `sourceTs` (including `sourceTs.RebuildSrvVSchema`) before removing target's peer, and allow journaled retries to converge if source peer was already removed. |
| 15 | `switch.go`, `state.go` | After a `SwitchTraffic([REPLICA])` crash, `SwitchTraffic([RDONLY])` cleared `switching_reads` without finishing the interrupted `@replica` switch. | Record `ReadReplica` and `ReadRdonly` on the journal and require retries to cover all pending read tablet types. |

### Phase 2: Antithesis-Style DST & Multi-Fault Rollback Storms (Bugs #16 to #20)

| # | Area | Bug | Fix |
| --- | --- | --- | --- |
| 16 | `create.go` | During `Create` rollback under flaky faults, a failed `DROP TABLE` on a shard was ignored and `DeniedTables` was still lifted (`SingleWriter` split-brain). | Track per-shard dropped tables and only lift `DeniedTables` for tables actually dropped on that shard. |
| 17 | `switch.go` | `rollbackPrePoNR` unconditionally deleted `pre_ponr` even when clearing `DeniedTables` or restarting streams failed, leaving a shard write-denied with no journal. | Delete `pre_ponr` only when every rollback step succeeds, and clear leftover `DeniedTables` on `shouldRecoverPrePoNR` retry. |
| 18 | `switch.go`, `finalize.go` | `rollbackPrePoNR` and `Cancel` passed hardcoded `force=true` when clearing `DeniedTables`, swallowing failed primary `RefreshState` (`isPartial=true`). | Propagate `force` in `rollbackPrePoNR`/`shouldRecoverPrePoNR` and enforce `force=false` on source primaries in `Cancel`. |
| 19 | `shards.go` | `--force` allowed `setDeniedTables` to ignore a failed `RefreshState` on a PRIMARY tablet (not just unreachable replicas), risking split-brain or outages. | Explicitly call `RefreshState` on every shard's fresh topo primary when `isPartial` is true under `--force`, failing if any primary cannot refresh. |
| 20 | `create.go` | `Create` did not check whether source primaries already had `DeniedTables` set, letting a stale `Create` after `Complete --cleanup-source` migrate a retired source. | Reject `Create` if any source primary has `DeniedTables` set for the tables being migrated. |

### Phase 3: Lease-Expiry Zombie Chaos & Storage CAS Hardening (Bugs #21 to #26)

| # | Area | Bug | Fix |
| --- | --- | --- | --- |
| 21 | `topo/vschema.go`, `topotools/routing_rules.go`, `clustermigrate/` | Unconditional `SaveKeyspaceRoutingRules` (`version=nil`) let a lease-expired zombie overwrite newer routes, creating a cyclic `@rdonly` route. | Added `GetKeyspaceRoutingRulesWithVersion` and `SaveKeyspaceRoutingRulesWithVersion`, wired CAS into `UpdateKeyspaceRouteTargets`, and added `checkClusterLocks` across `clustermigrate`. |
| 22 | `clustermigrate/fenced_tmc.go` | Tablet RPCs inside `materializer.createWorkflowStreams` were unfenced, letting a zombie `Create` run `ApplySchema` on an unfenced target after rollback. | Added `fencedTMClient` and threaded it into `StreamCreator`, `Create`, `SwitchTraffic`, `Complete`, and `Cancel`. |
| 23 | `create.go` | A delayed in-flight `ApplySchema` from a zombie `Create` could land after a competing `Create` rollback cleared `DeniedTables`. | Retain `DeniedTables` on target during `Create` rollback once `streamsAttempted` is true, and include already-fenced overlapping tables in `createdTables` on retry. |
| 24 | `create.go` | An ambiguous after-commit drop on `topo:source:Update(Shard)` cleared topo `DeniedTables` without refreshing the source primary, leaving stale in-memory `tabletDenied` across `Cancel --ignore-source-keyspace` and a fresh `Create`. | Refresh all source primaries during `Create` to reconcile in-memory state with topo. |
| 25 | `topo/srv_vschema.go` | Upstream `RebuildSrvVSchema` wrote cell `SrvVSchema` with `version=nil`, letting a slow rebuild revert a cell to older routing rules. | Snapshot per-cell `SrvVSchema` versions before reading global state and retry from fresh state on `BadVersion` or `NodeExists`. |
| 26 | `topo/metadata.go`, `clustermigrate/state.go` | Non-CAS `UpsertMetadata` let a zombie `SwitchReverse([RDONLY])` overwrite a `completing` journal after streams were deleted (permanent deadlock). | Added `GetMetadataWithVersion`, `SaveMetadataWithVersion`, and `DeleteMetadataWithVersion`, and converted all journal/metadata writes to CAS. |

### Phase 4: Hostile Audits, Exhaustive `1..N` Sweeps, & Depth-4 Multiverse (Bugs #27 to #36)

| # | Area | Bug | Fix |
| --- | --- | --- | --- |
| 27 | `create.go` | `Create` set `routesSet = true` only after both clusters' routes succeeded, leaking source routes if target route update failed. | Track source and target route updates independently in rollback. |
| 28 | `create.go` | `Create` rollback ignored `saveJournalCAS(cancelling)` errors after saving `meta`, leaving `meta` without a guard journal or routes on double-fault rollback. | Replaced two-key guard pattern with atomic `Creating: true` embedded in `meta` (see Bug #35). |
| 29 | `create.go` | Ambiguous after-commit drop on `saveMetaCAS` left `metaVer == nil`, causing rollback to skip deleting `meta` while deleting the guard journal. | Re-read `meta` version on ambiguous error and enforce CAS delete. |
| 30 | `switch.go` | Retrying default all-tablet-types `SwitchTraffic` after a crash mid-`switchReads` failed because `switchWrites` rejected `switching_reads` even though writes were already switched. | Allow `switchWrites` to pass through to `switchReads` when writes are already on destination and a `switching_reads` journal is pending. |
| 31 | `finalize.go`, `switch.go` | A delayed in-flight `Create(journal=cancelling)` from a zombie `Cancel` landing after a competing `SwitchTraffic` succeeded deadlocked `Cancel`, `ReverseTraffic`, and `Complete`. | Added `clearPhantomCancellingJournal` when writes are durably on target. |
| 32 | `switch.go` | `shouldRecoverPrePoNR` left `pre_ponr` alive while validating freshly restarted streams whose heartbeat had not refreshed yet. | Clear the recovered `pre_ponr` journal immediately after restoring pre-switch state. |
| 33 | `switch.go`, `finalize.go` | Depth-4 multiverse (shrunk to 7 ticks): a delayed zombie `Create(journal=pre_ponr)` landing after a competing `SwitchForward` caused retry `shouldRecoverPrePoNR` to unfence source while target was already writable (`SingleWriter` split-brain). | Guarded `pre_ponr` recovery with `allPrimariesDenied(to)` and cleared phantom `pre_ponr` journals using CAS. |
| 34 | `finalize.go` | Disaster-recovery `Complete --ignore-source-keyspace=true` deadlocked if source died while a `switching_reads` journal was pending and writes were already on target. | Allow transitioning from `switching_reads` into `completing` under `--ignore-source-keyspace` when writes are on target. |
| 35 | `create.go`, `state.go` | Depth-4 multiverse (timeline #3,634): non-atomic two-key `Create` (`journalKey` + `metaKey`) let a delayed zombie `Create(meta)` land after a competing `Create` deleted both keys. | Embedded `Creating: true` atomically inside `clusterMigrateMeta` (single etcd key, CAS commit to `Creating: false`). |
| 36 | `finalize.go` | Depth-4 multiverse (shrunk to 94 ticks): `openSourceForFinalize` did not recognize `meta.Creating == true` when target's source peer registration was already removed, blocking `Cancel` cleanup. | Treat `meta.Creating == true` identically to an active `cancelling` journal when source peer is already absent. |

### Phase 5: Real `vtgate` Integration (Bug #37)

| # | Area | Bug | Fix |
| --- | --- | --- | --- |
| 37 | `vtgate/executorcontext/vcursor_impl.go` | Running real `vtgate.Executor` against renamed cross-cluster keyspaces (`commerce` -> `commerce_fed`) failed DML with `VT14004: cannot find keyspace for: commerce` in `ForeignKeyMode`, `AllowCrossKeyspaceReads`, and `KeyspaceError`, which only checked local `vschema.Keyspaces`. | Added `VCursorImpl.findKeyspaceSchema` falling back to `ExternalKeyspaceRoutes` and `ResolveClusterForKeyspace`. |

### Additional Hardening From the Three Hostile Audits (Commits `ccffc30428`, `1dac6be07a`, `ab9a95ae4d`, `eac8472953`)

- **Topo & `etcd2topo`**: Preserved `ToExternalCluster` with CAS inside normal `MoveTables` `topotools.UpdateKeyspaceRoutingRules`, skipped concurrent `NoNode` deletions in `topo.GetMetadata`, separated CAS conflict errors from cell partition errors and eliminated SQL `LIKE` wildcard collisions in `RebuildSrvVSchema`, fixed `etcd2topo.Server.Close()` nil-pointer race (`sync.Once` + `atomic.Bool`), isolated peer credential profiles from local global TLS flags, and added CA-only TLS support.
- **`vtgate` & `srvtopo`**: Scoped `SafeSession` lookups and `FindAndChangeSessionForTarget` by `ExternalCluster`, aborted cross-cluster split transactions (`Code_ABORTED`, `mustRollback=true`), rejected external-cluster 2PC (`Code_UNIMPLEMENTED`), removed the fake unsharded placeholder in `FindExternalKeyspaceSchema` (returns `Code_UNAVAILABLE` until peer VSchema loads), stopped `@replica`/`@rdonly` rules from hijacking `PRIMARY` resolution in `ResolveClusterForKeyspace`, built peer VSchemas with `BuildVSchema`, hot-swapped peer gateways/topos in the background with post-VSchema pruning and `kev.Unsubscribe`, locked `VSchemaManager.Rebuild` across publication, kept `PeerVSchemaUpdate` from poisoning `waitForNewerVSchema`, tightened MoveTables buffering to `"enforce denied tables"`, allowed replanning buffered unopened transactions (`IsTxOpen()`), cleared `ExternalCluster` on `VStream*`/`BinlogDumpGTID` wire requests, enforced `--keyspaces_to_watch` in `keyspaceFilteringServer`, and scoped `tempTableRouteKey` and `statsAggregatorKey` by cluster.
- **Control plane & server fencing**: Re-verified fresh topo `PrimaryAlias` around `setDeniedTables`, `drainInFlightTransactions` (`ExecuteMultiFetchAsDba` with `SET SESSION lock_wait_timeout`), and `collectPrimaryPositions`, disambiguated PoNR after-commit drops before rolling back, implemented real `TransactionTimestamp`/`TimeHeartbeat`/`Pos != ""` lag checks, checked all shards for untracked tables before and after Step 1b, rejected conflicting routes and invalid workflow/`OnDdl`/same-topo requests on `Create`, ensured `EnsureVSchema` on fresh unsharded targets, fixed reverse `in_keyrange` vindex qualification + `primaryVindexesDifferForTables` + `OnDdl` propagation, closed the leaked `externalTopo` client in `materializer.go`, fenced `DeleteVDiff`/`OptimizeCopyState`, and enforced server-side monotonic fencing epochs in `vttablet` `TabletManager` so delayed post-`checkLocks()` zombie packets are rejected with `Code_ABORTED` even on freshly reparented primaries.

---

## 4. Verification Matrix & Commands

All results below were verified on branch `cross-cluster-migrate-poc` (commit `3a8a0c50b6`) with `0` `golangci-lint` issues, `0` `logcheck` issues, `0` `-race` data races, and `0` safety violations.

| Suite | Scope | Measured Result |
| --- | --- | --- |
| **5,000-timeline depth-4 multiverse DST** | All 6 shard topologies (`0 -> 0`, `2 -> 2`, `3 -> 3`, `0 -> 2`, `2 -> 4`, `2 -> 1`), chunked copy, delayed zombie packets, asymmetric/symmetric lease expiry, concurrent operators, multi-cell partitions, reparents, after-commit drops | **750,000 ticks**, **2,679 unique fingerprints**, **44/44 `SOMETIMES` reached (100%)**, **5,000/5,000 `EVENTUALLY`**, **0 violations** (1m35s) |
| **120-timeline depth-3 `--real-vtgate` SQL multiverse** | Two full production `vtgate` stacks (`Executor`, `VSchemaManager`, `TabletGateway`, `peerGateway`, `srvtopo.ResilientServer`, `KeyspaceEventWatcher`, `buffer.Buffer`) running real SQL DML and multi-statement transactions under chaos | **9,600 ticks**, **629 unique fingerprints**, **2,849 real SQL writes**, **764 real multi-stmt txs**, **120/120 `EVENTUALLY`**, **0 violations** (21.4s) |
| **9/9 Buggify mutation tests** | `SkipDrainInFlightTx`, `LiftDeniedOnFailedDrop` (#16), `AlwaysDeletePrePoNRJournal` (#17), `SkipForcePrimaryRefresh` (#19), `SkipCreateSourceDeniedGuard` (#20), `SkipLeaseFencingCheck` (#21), `SkipFreshPrimaryVerify`, `SkipPoNRReRead`, `DisableServerFencing` | **9/9 planted bugs caught** under `go test -race` |
| **5/5 Exhaustive `1..N` boundary sweeps** | `AfterCommitDrop`, `CallerDisconnect`, `MidOpReparentWithWrites`, `AsymmetricLeaseExpiry`, `DelayedZombiePackets` (48/48 delayed post-`checkLocks` packets rejected with `Code_ABORTED`) | **5/5 passed** under `go test -race` |
| **Real `vtgate` E2E SQL + buffering test** | `TestRealVTGateFullSQLCutoverAndBuffering`: renamed (`commerce` -> `commerce_fed`), mismatched shards (`0 -> -80/80-`), chunked copy, real SQL DML, RYOW multi-stmt tx, cross-cluster split-tx `Code_ABORTED`, zero-error `buffer.Buffer` drain (148µs) | **Passed** under `go test -race` |
| **Mismatched topologies + chunked copy** | `TestMismatchedShardTopologiesAndChunkedCopy`: `0 -> -80/80-`, `-80/80- -> -40/40-80/80-c0/c0-`, `-80/80- -> 0` across forward, reverse, forward, complete with mid-copy DML | **Passed** under `go test -race` |
| **Determinism & Hegel PBT** | `TestClusterMigrateDSTDeterminism` (20/20 bit-for-bit identical under `-race`), `TestClusterMigrateDSTShrinker`, `clustermigratesim` Hegel stateful + concurrent races + buffer sim + 10,000-case soak (400,000 rounds) | **Passed** under `go test -race` |

### Reproducible Commands

```bash
# Full DST suite (9/9 Buggify, 5/5 exhaustive sweeps, real vtgate SQL + chaos,
# mismatched shards, determinism, shrinker, multiverse) under -race
go test -race ./go/vt/vtctl/workflow/clustermigrate/dst

# 5,000-timeline depth-4 mega-multiverse across all 6 shard topologies
go run ./examples/cluster_migrate_poc/dst \
  --multiverse --base-seed=980000 --seeds=120 --max-timelines=5000 \
  --branch-factor=4 --max-depth=4 --ticks=150 --workers=8 \
  --flaky-read=0.06 --flaky-write=0.18 --flaky-after=0.14 \
  --concurrent-rate=0.08 --lease-expiry-rate=0.15

# 120-timeline depth-3 full production vtgate SQL multiverse
go run ./examples/cluster_migrate_poc/dst \
  --multiverse --real-vtgate --base-seed=990000 --seeds=24 --max-timelines=120 \
  --branch-factor=2 --max-depth=3 --ticks=80 --workers=4 \
  --flaky-read=0.03 --flaky-write=0.12 --flaky-after=0.08 --lease-expiry-rate=0.10

# Unit & -race tests across all touched packages
go test -race \
  ./go/vt/vttablet/tmclient \
  ./go/vt/vtgate/executorcontext \
  ./go/vt/vtctl/workflow/clustermigrate \
  ./go/vt/vtctl/workflow/clustermigratesim
go test -race ./go/vt/vttablet/tabletmanager -run TestCheckFencingToken
go test -race ./go/vt/vtgate -run 'TestPeer|TestVSchema|TestBuffer|TestRouting|TestExternal|TestPlan|TestSafeSession'
```

---

## 5. Known Remaining Issues & Deferred Items

The following items were identified during audits and are intentionally tracked here as open work before shipping to production.

### Control Plane (`clustermigrate`)

1. **Vitess sequences / `AutoIncrement`**: `ClusterMigrate` does not yet call `initializeTargetSequences` or `ResetSequences` during `SwitchTraffic`, and `materializer.go` skips `removeAutoInc` when `workflowType == Migrate`. Tables using Vitess sequences on sharded keyspaces can collide on generated IDs after switching.
2. **Cross-keyspace peer cleanup TOCTOU**: While `GetMetadata` concurrent `NoNode` is fixed and per-workflow peer markers exist, a concurrent `Complete` or `Cancel` on `ks1` can still delete a shared `ExternalVitessCluster` while `ks2`'s `Create` is mid-`createStreams` (before writing its peer marker).
3. **`Cancel --ignore-source-keyspace` over `pre_ponr`**: `Cancel` blocks `ponr_reached`, `completing`, and active reads with `--ignore-source-keyspace`, but still permits overwriting a `pre_ponr` journal with `--ignore-source-keyspace`, which skips clearing `DeniedTables` if the source cluster is actually still alive.
4. **`SwitchReads` retry lockout on lag spike**: If `SwitchReads` crashes after rebuilding target `SrvVSchema` and before rebuilding source `SrvVSchema`, retrying `SwitchReads` still runs `validateWorkflowReadyToSwitch`, blocking convergence or rollback if lag spiked in the meantime.
5. **Unused `EnableReverseReplication` flag**: `ClusterMigrateSwitchTrafficRequest.EnableReverseReplication=false` is currently ignored (reverse VReplication streams are always created).
6. **Empty `TargetCells` across distinct cluster cell names**: If both `req.TargetCells` and `req.TargetTopo.Cells` are omitted, `meta.TargetCells` stays empty and real `vttablet` reverse streams default to the source tablet's local cell name, which fails if the two clusters use distinct cell names.
7. **Mid-migration `DROP TABLE` of a tracked table**: Untracked `CREATE TABLE` is detected across all shards before and after Step 1b, but dropping a tracked table after `Create` makes `LOCK TABLES` fail with `Table doesn't exist`.

### Data Plane (`vtgate`, `srvtopo`, `etcd2topo`)

1. **Binary CLI wiring for `RegisterTopoCredentialProvider`**: `topo.RegisterTopoCredentialProvider` and isolated CA-only/mTLS `etcd2topo` profiles work in library code and tests, but `go/cmd/vtgate` and `go/cmd/vtctld` do not yet expose a startup flag (such as `--topo_credential_file`) to load and register credentials at process startup.
2. **Peer `SchemaTracker` / views / UDFs / FK cascades**: `SchemaTracker` only watches local tablets, so authoritative column lists (`SELECT *`), views (`FindRoutedView`), UDFs, and cross-cluster FK cycle checks are not populated for `ExternalKeyspaces` when `source_keyspace != target_keyspace`.
3. **Peer cell failover & `peer.kev` warmup**: `peerTopoManager` always watches `SrvVSchema` on `cells[0]` rather than preferring `localCell` or failing over across peer cells, and `connectPeerLoop` does not wait for `peer.kev` to observe initial serving shards before accepting routed queries.
4. **External-cluster 2PC**: Rejected with `Code_UNIMPLEMENTED` because `_vt.dt_participant` does not store `external_cluster`.
5. **Minor `VCursorImpl` / `TabletGateway` helpers**: `AnyKeyspace()`, `SetTarget` (`USE <ks>` after source cleanup), `KeyspaceExists`, `TabletSeemsServing`, and `GetServingKeyspaces` do not yet handle external-only keyspaces uniformly.

### Deferred `MoveTables` Feature Parity

- `MirrorTraffic`, `DeferSecondaryKeys`, `DropForeignKeys`, `AtomicCopy`, `SourceTimeZone`, `CopyProgress` reporting for `TypeMigrate`, `WorkflowUpdate`/`show`/`start`/`stop`, `DryRun`, and cross-cluster `VDiff`.

### Verification & Demo Drift

- `examples/cluster_migrate_poc/tla/ClusterMigrate.tla` and the Docker E2E demo (`examples/cluster_migrate_poc/up.sh`) have not been updated or re-run since server-side fencing epochs, atomic `Creating` metadata, and Phase 4 hardening landed.
- `SimEnv` sets `WithMaxShardConcurrency(1)` for bit-for-bit deterministic replay (production runs unbounded per-shard `errgroup`s).
- `buffer.Buffer` drain behavior during a pre-PoNR rollback (when `DeniedTables` is lifted without a routing rule flip) has not yet been tested in `real_vtgate_test.go`.
- `SimTablet` models `REPLICA`/`RDONLY` reads with lag over the primary row map rather than separate async replica tablet instances, and does not yet simulate per-tablet `AUTO_INCREMENT` counters, multi-UUID GTID divergence, or `ALTER TABLE` `OnDdl` modes.
