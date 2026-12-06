--------------------------- MODULE ClusterMigrate ---------------------------
(*
  High-fidelity multi-shard TLA+ specification of Vitess ClusterMigrate.

  Closes the Go-vs-TLA+ fidelity gaps identified in adversarial review:
    1. Non-atomic tablet fencing: topoDenied[c][s] and tabletDenied[c][s] are
       separate; VTGateExecDML enforces tabletDenied (requiring RefreshState!).
    2. Explicit durable switch journal (journalPhase / journalDir) persisted in
       topo; post-PoNR resume NEVER infers PoNR from stream existence alone.
    3. Two-phase in-flight transactions (VTGateExecDML -> TxCommit) + per-shard
       LOCK TABLES READ drain.
    4. Partial per-shard execution, double faults (MaxCrashes = 2), and
       pre-PoNR / post-PoNR coordinator crash + idempotent retry at EVERY step.
    5. Safe Cancel under dual-topo keyspace locks (refuses cancel once switched
       or once journalPhase = "PoNR").
    6. Per-cluster KeyspaceEventWatcher + peer buffering on both clusters.
*)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
  NumShards,       \* Number of shards per keyspace (e.g. 2)
  MaxWrites,       \* Number of distinct client writes distributed across shards
  MaxSwitches,     \* Bound on total traffic switches (forward + reverse)
  MaxCrashes,      \* Bound on coordinator crashes (set >= 2 to test double faults!)
  AllowRollback,   \* TRUE to model pre-PoNR failures + rollback
  AllowCrashRetry  \* TRUE to model crash + idempotent retry at EVERY step

Clusters == {"A", "B"}
Other(c) == IF c = "A" THEN "B" ELSE "A"
Shards   == 1..NumShards
Writes   == 1..MaxWrites

WriteShard(w) == ((w - 1) % NumShards) + 1

VARIABLES
  db,            \* db[c][s]: committed write log on cluster c, shard s
  topoDenied,    \* topoDenied[c][s]: Shard.TabletControls DeniedTables in topo
  tabletDenied,  \* tabletDenied[c][s]: QueryRules loaded on primary tablet (after RefreshState)
  topoRoute,     \* topoRoute[c]: cluster c's global topo primary KeyspaceRoutingRule
  vrepl,         \* vrepl[c][s]: [status |-> "None"|"Running"|"Stopped"|"Frozen", pos |-> 0..MaxWrites]
  vgRoute,       \* vgRoute[g]: vtgate g's async cached primary route
  vgBuf,         \* vgBuf[g][s]: buffered writes on vtgate g, shard s
  wState,        \* wState[w]: "Idle"|"InFlightA"|"InFlightB"|"BufferedA"|"BufferedB"|"TxOpenA"|"TxOpenB"|"Acked"

  \* Coordinator & durable journal state
  phase,         \* "Ready"|"FreezingFrom"|"DrainingTx"|"WaitingCatchup"|"SettingUpReverse"
                 \* |"WritingPoNR"|"AllowingTo"|"FlippingToRoute"|"FlippingFromRoute"
                 \* |"StartingReverse"|"Completed"|"Cancelled"
  journalPhase,  \* "None" | "PrePoNR" | "PoNR"
  journalDir,    \* "None" | "A" (A->B) | "B" (B->A)
  fromC,
  toC,
  drainedShards,
  revCreated,
  frozenPos,
  toStartPos,
  switchCount,
  crashCount,
  crashed

vars == <<db, topoDenied, tabletDenied, topoRoute, vrepl, vgRoute, vgBuf, wState,
          phase, journalPhase, journalDir, fromC, toC, drainedShards, revCreated,
          frozenPos, toStartPos, switchCount, crashCount, crashed>>

-----------------------------------------------------------------------------
\* Pure helpers

InSeq(x, s) == \E i \in 1..Len(s) : s[i] = x

NoDups(s) == \A i, j \in 1..Len(s) : i /= j => s[i] /= s[j]

IsPrefix(s1, s2) ==
  /\ Len(s1) <= Len(s2)
  /\ \A i \in 1..Len(s1) : s1[i] = s2[i]

AckedWritesOn(s) == {w \in Writes : WriteShard(w) = s /\ wState[w] = "Acked"}

OpenTxOn(c, s) ==
  LET st == IF c = "A" THEN "TxOpenA" ELSE "TxOpenB"
  IN {w \in Writes : WriteShard(w) = s /\ wState[w] = st}

AllBufsEmpty(g) == \A s \in Shards : vgBuf[g][s] = {}

\* Mirrors shouldResumePostPoNR(journal, direction, allFromDenied) in cluster_migrate.go
ShouldResumePostPoNR ==
  /\ journalPhase = "PoNR"
  /\ journalDir = fromC
  /\ \A s \in Shards : topoDenied[fromC][s] /\ tabletDenied[fromC][s]

-----------------------------------------------------------------------------
\* Initial state: right after ClusterMigrateCreate

Init ==
  /\ db            = [c \in Clusters |-> [s \in Shards |-> <<>>]]
  /\ topoDenied    = [A |-> [s \in Shards |-> FALSE], B |-> [s \in Shards |-> TRUE]]
  /\ tabletDenied  = [A |-> [s \in Shards |-> FALSE], B |-> [s \in Shards |-> TRUE]]
  /\ topoRoute     = [A |-> "A", B |-> "A"]
  /\ vrepl         = [A |-> [s \in Shards |-> [status |-> "None", pos |-> 0]],
                      B |-> [s \in Shards |-> [status |-> "Running", pos |-> 0]]]
  /\ vgRoute       = [A |-> "A", B |-> "A"]
  /\ vgBuf         = [g \in Clusters |-> [s \in Shards |-> {}]]
  /\ wState        = [w \in Writes |-> "Idle"]
  /\ phase         = "Ready"
  /\ journalPhase  = "None"
  /\ journalDir    = "None"
  /\ fromC         = "A"
  /\ toC           = "B"
  /\ drainedShards = {}
  /\ revCreated    = {}
  /\ frozenPos     = [s \in Shards |-> 0]
  /\ toStartPos    = [s \in Shards |-> 0]
  /\ switchCount   = 0
  /\ crashCount    = 0
  /\ crashed       = FALSE

-----------------------------------------------------------------------------
\* Client & VTGate actions (enforcing tabletDenied, NOT topoDenied!)

ClientSubmit(w, g) ==
  /\ wState[w] = "Idle"
  /\ phase \notin {"Completed", "Cancelled"}
  /\ wState' = [wState EXCEPT ![w] = IF g = "A" THEN "InFlightA" ELSE "InFlightB"]
  /\ UNCHANGED <<db, topoDenied, tabletDenied, topoRoute, vrepl, vgRoute, vgBuf,
                 phase, journalPhase, journalDir, fromC, toC, drainedShards, revCreated,
                 frozenPos, toStartPos, switchCount, crashCount, crashed>>

VTGateExecDML(w, g) ==
  LET inflight == IF g = "A" THEN "InFlightA" ELSE "InFlightB"
      buffered == IF g = "A" THEN "BufferedA" ELSE "BufferedB"
      target   == vgRoute[g]
      s        == WriteShard(w)
      txOpen   == IF target = "A" THEN "TxOpenA" ELSE "TxOpenB"
  IN
  /\ wState[w] = inflight
  /\ IF ~tabletDenied[target][s]
     THEN /\ wState' = [wState EXCEPT ![w] = txOpen]
          /\ UNCHANGED vgBuf
     ELSE /\ vgBuf'  = [vgBuf EXCEPT ![g][s] = @ \cup {w}]
          /\ wState' = [wState EXCEPT ![w] = buffered]
  /\ UNCHANGED <<db, topoDenied, tabletDenied, topoRoute, vrepl, vgRoute,
                 phase, journalPhase, journalDir, fromC, toC, drainedShards, revCreated,
                 frozenPos, toStartPos, switchCount, crashCount, crashed>>

TxCommit(w, c) ==
  LET txOpen == IF c = "A" THEN "TxOpenA" ELSE "TxOpenB"
      s      == WriteShard(w)
  IN
  /\ wState[w] = txOpen
  /\ db'     = [db EXCEPT ![c][s] = Append(@, w)]
  /\ wState' = [wState EXCEPT ![w] = "Acked"]
  /\ UNCHANGED <<topoDenied, tabletDenied, topoRoute, vrepl, vgRoute, vgBuf,
                 phase, journalPhase, journalDir, fromC, toC, drainedShards, revCreated,
                 frozenPos, toStartPos, switchCount, crashCount, crashed>>

VTGateSyncVSchema(g) ==
  LET inflight == IF g = "A" THEN "InFlightA" ELSE "InFlightB"
      allBuf   == UNION {vgBuf[g][s] : s \in Shards}
  IN
  /\ vgRoute[g] /= topoRoute[g]
  /\ vgRoute' = [vgRoute EXCEPT ![g] = topoRoute[g]]
  /\ vgBuf'   = [vgBuf EXCEPT ![g] = [s \in Shards |-> {}]]
  /\ wState'  = [w \in Writes |-> IF w \in allBuf THEN inflight ELSE wState[w]]
  /\ UNCHANGED <<db, topoDenied, tabletDenied, topoRoute, vrepl,
                 phase, journalPhase, journalDir, fromC, toC, drainedShards, revCreated,
                 frozenPos, toStartPos, switchCount, crashCount, crashed>>

VTGateBufferTimeoutDrain(g, s) ==
  LET inflight == IF g = "A" THEN "InFlightA" ELSE "InFlightB"
  IN
  /\ vgBuf[g][s] /= {}
  /\ vgRoute[g] = topoRoute[g]
  /\ ~tabletDenied[vgRoute[g]][s]
  /\ vgBuf'  = [vgBuf EXCEPT ![g][s] = {}]
  /\ wState' = [w \in Writes |-> IF w \in vgBuf[g][s] THEN inflight ELSE wState[w]]
  /\ UNCHANGED <<db, topoDenied, tabletDenied, topoRoute, vrepl, vgRoute,
                 phase, journalPhase, journalDir, fromC, toC, drainedShards, revCreated,
                 frozenPos, toStartPos, switchCount, crashCount, crashed>>

-----------------------------------------------------------------------------
\* Per-shard VReplication

VReplicateStep(c, s) ==
  LET src     == Other(c)
      nextIdx == vrepl[c][s].pos + 1
  IN
  /\ vrepl[c][s].status = "Running"
  /\ nextIdx <= Len(db[src][s])
  /\ db'    = [db EXCEPT ![c][s] = Append(@, db[src][s][nextIdx])]
  /\ vrepl' = [vrepl EXCEPT ![c][s].pos = nextIdx]
  /\ UNCHANGED <<topoDenied, tabletDenied, topoRoute, vgRoute, vgBuf, wState,
                 phase, journalPhase, journalDir, fromC, toC, drainedShards, revCreated,
                 frozenPos, toStartPos, switchCount, crashCount, crashed>>

-----------------------------------------------------------------------------
\* Multi-shard ClusterMigrate Coordinator with Durable Journal & Strict Refresh

StartSwitch(dirFrom) ==
  LET dirTo == Other(dirFrom)
  IN
  /\ phase = "Ready"
  /\ ~crashed
  /\ switchCount < MaxSwitches
  /\ topoRoute[dirFrom] = dirFrom
  /\ topoRoute[dirTo] = dirFrom
  /\ \A s \in Shards : vrepl[dirTo][s].status = "Running"
  /\ phase'         = "FreezingFrom"
  /\ journalPhase'  = "PrePoNR"
  /\ journalDir'    = dirFrom
  /\ fromC'         = dirFrom
  /\ toC'           = dirTo
  /\ drainedShards' = {}
  /\ revCreated'    = {}
  /\ switchCount'   = switchCount + 1
  /\ UNCHANGED <<db, topoDenied, tabletDenied, topoRoute, vrepl, vgRoute, vgBuf, wState,
                 frozenPos, toStartPos, crashCount, crashed>>

\* Step 1a part 1: update topo DeniedTables on shard s of fromC.
Step1aWriteTopoDenied(s) ==
  /\ phase = "FreezingFrom"
  /\ ~crashed
  /\ ~topoDenied[fromC][s]
  /\ topoDenied' = [topoDenied EXCEPT ![fromC][s] = TRUE]
  /\ UNCHANGED <<db, tabletDenied, topoRoute, vrepl, vgRoute, vgBuf, wState,
                 phase, journalPhase, journalDir, fromC, toC, drainedShards, revCreated,
                 frozenPos, toStartPos, switchCount, crashCount, crashed>>

\* Step 1a part 2: RefreshState loads DeniedTables onto primary tablet s of fromC.
\* Only advances to DrainingTx once EVERY fromC shard has BOTH topoDenied AND tabletDenied!
Step1aRefreshTablet(s) ==
  /\ phase = "FreezingFrom"
  /\ ~crashed
  /\ topoDenied[fromC][s]
  /\ ~tabletDenied[fromC][s]
  /\ LET nextTD == [tabletDenied EXCEPT ![fromC][s] = TRUE]
     IN /\ tabletDenied' = nextTD
        /\ phase'        = IF \A k \in Shards : nextTD[fromC][k] THEN "DrainingTx" ELSE "FreezingFrom"
  /\ UNCHANGED <<db, topoDenied, topoRoute, vrepl, vgRoute, vgBuf, wState,
                 journalPhase, journalDir, fromC, toC, drainedShards, revCreated,
                 frozenPos, toStartPos, switchCount, crashCount, crashed>>

\* Step 1b: 2-cycle LOCK TABLES READ on shard s waits for OpenTxOn(fromC, s) = {}
\* and records frozenPos[s].
Step1bDrainShard(s) ==
  /\ phase = "DrainingTx"
  /\ ~crashed
  /\ s \notin drainedShards
  /\ OpenTxOn(fromC, s) = {}
  /\ LET nextDrained == drainedShards \cup {s}
     IN /\ drainedShards' = nextDrained
        /\ frozenPos'     = [frozenPos EXCEPT ![s] = Len(db[fromC][s])]
        /\ phase'         = IF nextDrained = Shards THEN "WaitingCatchup" ELSE "DrainingTx"
  /\ UNCHANGED <<db, topoDenied, tabletDenied, topoRoute, vrepl, vgRoute, vgBuf, wState,
                 journalPhase, journalDir, fromC, toC, revCreated, toStartPos, switchCount, crashCount, crashed>>

\* Step 2: wait for shard s on toC to reach frozenPos[s], freeze it, capture toStartPos[s].
Step2FreezeTargetShard(s) ==
  /\ phase = "WaitingCatchup"
  /\ ~crashed
  /\ vrepl[toC][s].status = "Running"
  /\ vrepl[toC][s].pos >= frozenPos[s]
  /\ LET nextVrepl == [vrepl EXCEPT ![toC][s].status = "Frozen"]
     IN /\ vrepl'      = nextVrepl
        /\ toStartPos' = [toStartPos EXCEPT ![s] = Len(db[toC][s])]
        /\ phase'      = IF \A k \in Shards : nextVrepl[toC][k].status = "Frozen"
                         THEN "SettingUpReverse" ELSE "WaitingCatchup"
  /\ UNCHANGED <<db, topoDenied, tabletDenied, topoRoute, vgRoute, vgBuf, wState,
                 journalPhase, journalDir, fromC, toC, drainedShards, revCreated,
                 frozenPos, switchCount, crashCount, crashed>>

\* Step 3: create stopped reverse VReplication stream on fromC shard s.
Step3SetupReverseShard(s) ==
  /\ phase = "SettingUpReverse"
  /\ ~crashed
  /\ s \notin revCreated
  /\ LET nextRev == revCreated \cup {s}
     IN /\ revCreated' = nextRev
        /\ vrepl'      = [vrepl EXCEPT ![fromC][s] = [status |-> "Stopped", pos |-> toStartPos[s]]]
        /\ phase'      = IF nextRev = Shards THEN "WritingPoNR" ELSE "SettingUpReverse"
  /\ UNCHANGED <<db, topoDenied, tabletDenied, topoRoute, vgRoute, vgBuf, wState,
                 journalPhase, journalDir, fromC, toC, drainedShards,
                 frozenPos, toStartPos, switchCount, crashCount, crashed>>

\* Persist durable PoNR journal BEFORE opening writes on toC.
Step3bPersistPoNR ==
  /\ phase = "WritingPoNR"
  /\ ~crashed
  /\ journalPhase' = "PoNR"
  /\ phase'        = "AllowingTo"
  /\ UNCHANGED <<db, topoDenied, tabletDenied, topoRoute, vrepl, vgRoute, vgBuf, wState,
                 journalDir, fromC, toC, drainedShards, revCreated,
                 frozenPos, toStartPos, switchCount, crashCount, crashed>>

\* Pre-PoNR Rollback: deletes reverse streams FIRST, clears DeniedTables on fromC,
\* restarts toC streams, and clears the journal.
RollbackPrePoNR ==
  /\ AllowRollback
  /\ ~crashed
  /\ phase \in {"FreezingFrom", "DrainingTx", "WaitingCatchup", "SettingUpReverse", "WritingPoNR"}
  /\ topoDenied'    = [topoDenied EXCEPT ![fromC] = [s \in Shards |-> FALSE]]
  /\ tabletDenied'  = [tabletDenied EXCEPT ![fromC] = [s \in Shards |-> FALSE]]
  /\ vrepl'         = [vrepl EXCEPT ![toC]   = [s \in Shards |-> [status |-> "Running", pos |-> vrepl[toC][s].pos]],
                                    ![fromC] = [s \in Shards |-> [status |-> "None", pos |-> 0]]]
  /\ journalPhase'  = "None"
  /\ journalDir'    = "None"
  /\ drainedShards' = {}
  /\ revCreated'    = {}
  /\ phase'         = "Ready"
  /\ UNCHANGED <<db, topoRoute, vgRoute, vgBuf, wState,
                 fromC, toC, frozenPos, toStartPos, switchCount, crashCount, crashed>>

\* Step 4 (Post-PoNR): clear DeniedTables on shard s of toC (topo + RefreshState).
Step4AllowToShard(s) ==
  /\ phase = "AllowingTo"
  /\ ~crashed
  /\ tabletDenied[toC][s]
  /\ LET nextTopo == [topoDenied EXCEPT ![toC][s] = FALSE]
         nextTab  == [tabletDenied EXCEPT ![toC][s] = FALSE]
     IN /\ topoDenied'   = nextTopo
        /\ tabletDenied' = nextTab
        /\ phase'        = IF \A k \in Shards : ~nextTab[toC][k] THEN "FlippingToRoute" ELSE "AllowingTo"
  /\ UNCHANGED <<db, topoRoute, vrepl, vgRoute, vgBuf, wState,
                 journalPhase, journalDir, fromC, toC, drainedShards, revCreated,
                 frozenPos, toStartPos, switchCount, crashCount, crashed>>

Step5aFlipToRoute ==
  /\ phase = "FlippingToRoute"
  /\ ~crashed
  /\ topoRoute' = [topoRoute EXCEPT ![toC] = toC]
  /\ phase'     = "FlippingFromRoute"
  /\ UNCHANGED <<db, topoDenied, tabletDenied, vrepl, vgRoute, vgBuf, wState,
                 journalPhase, journalDir, fromC, toC, drainedShards, revCreated,
                 frozenPos, toStartPos, switchCount, crashCount, crashed>>

Step5bFlipFromRoute ==
  /\ phase = "FlippingFromRoute"
  /\ ~crashed
  /\ topoRoute' = [topoRoute EXCEPT ![fromC] = toC]
  /\ phase'     = "StartingReverse"
  /\ UNCHANGED <<db, topoDenied, tabletDenied, vrepl, vgRoute, vgBuf, wState,
                 journalPhase, journalDir, fromC, toC, drainedShards, revCreated,
                 frozenPos, toStartPos, switchCount, crashCount, crashed>>

Step6StartReverseShard(s) ==
  /\ phase = "StartingReverse"
  /\ ~crashed
  /\ vrepl[fromC][s].status = "Stopped"
  /\ LET nextVrepl == [vrepl EXCEPT ![fromC][s].status = "Running"]
         allDone   == \A k \in Shards : nextVrepl[fromC][k].status = "Running"
     IN /\ vrepl'        = nextVrepl
        /\ phase'        = IF allDone THEN "Ready" ELSE "StartingReverse"
        /\ journalPhase' = IF allDone THEN "None" ELSE journalPhase
        /\ journalDir'   = IF allDone THEN "None" ELSE journalDir
  /\ UNCHANGED <<db, topoDenied, tabletDenied, topoRoute, vgRoute, vgBuf, wState,
                 fromC, toC, drainedShards, revCreated,
                 frozenPos, toStartPos, switchCount, crashCount, crashed>>

\* Crash at ANY step (including double faults when MaxCrashes >= 2!).
CoordinatorCrashAnyStep ==
  /\ AllowCrashRetry
  /\ ~crashed
  /\ crashCount < MaxCrashes
  /\ phase \in {"FreezingFrom", "DrainingTx", "WaitingCatchup", "SettingUpReverse",
                "WritingPoNR", "AllowingTo", "FlippingToRoute", "FlippingFromRoute", "StartingReverse"}
  /\ crashed'    = TRUE
  /\ crashCount' = crashCount + 1
  /\ UNCHANGED <<db, topoDenied, tabletDenied, topoRoute, vrepl, vgRoute, vgBuf, wState,
                 phase, journalPhase, journalDir, fromC, toC, drainedShards, revCreated,
                 frozenPos, toStartPos, switchCount>>

\* Journal-driven idempotent retry matching cluster_migrate.go:
\*   - Post-PoNR (journalPhase = "PoNR" /\ all fromC shards denied): resume Steps 4..6
\*   - Pre-PoNR (journalPhase = "PrePoNR"): delete partial reverse streams, restart toC
\*     streams, and re-run from FreezingFrom (or DrainingTx if all fromC already fenced)
CoordinatorRetry ==
  /\ AllowCrashRetry
  /\ crashed
  /\ crashed' = FALSE
  /\ IF ShouldResumePostPoNR
     THEN /\ phase' = IF \E s \in Shards : tabletDenied[toC][s] THEN "AllowingTo"
                      ELSE IF topoRoute[toC] /= toC THEN "FlippingToRoute"
                      ELSE IF topoRoute[fromC] /= toC THEN "FlippingFromRoute"
                      ELSE "StartingReverse"
          /\ UNCHANGED <<vrepl, drainedShards, revCreated>>
     ELSE /\ phase'         = IF \A s \in Shards : tabletDenied[fromC][s] THEN "DrainingTx" ELSE "FreezingFrom"
          /\ drainedShards' = {}
          /\ revCreated'    = {}
          /\ vrepl'         = [vrepl EXCEPT ![toC]   = [s \in Shards |-> [status |-> "Running", pos |-> vrepl[toC][s].pos]],
                                            ![fromC] = [s \in Shards |-> [status |-> "None", pos |-> 0]]]
  /\ UNCHANGED <<db, topoDenied, tabletDenied, topoRoute, vgRoute, vgBuf, wState,
                 journalPhase, journalDir, fromC, toC, frozenPos, toStartPos, switchCount, crashCount>>

\* Safe Cancel under dual-topo keyspace locks: only allowed when not switched to B,
\* not past forward PoNR, and no stray clients remain in-flight on target vtgate B.
\* Keeps Cluster B fenced (DeniedTables) so no stray write can ever commit on B.
Cancel ==
  /\ phase = "Ready"
  /\ ~crashed
  /\ topoRoute["B"] = "A"
  /\ journalPhase /= "PoNR"
  /\ \A s \in Shards : ~tabletDenied["A"][s]
  /\ \A w \in Writes : wState[w] /= "InFlightB"
  /\ AllBufsEmpty("A") /\ AllBufsEmpty("B")
  /\ vrepl'        = [c \in Clusters |-> [s \in Shards |-> [status |-> "None", pos |-> 0]]]
  /\ topoDenied'   = [topoDenied EXCEPT !["A"] = [s \in Shards |-> FALSE]]
  /\ tabletDenied' = [tabletDenied EXCEPT !["A"] = [s \in Shards |-> FALSE]]
  /\ topoRoute'    = [A |-> "A", B |-> "B"]
  /\ phase'        = "Cancelled"
  /\ UNCHANGED <<db, vgRoute, vgBuf, wState, journalPhase, journalDir, fromC, toC,
                 drainedShards, revCreated, frozenPos, toStartPos, switchCount, crashCount, crashed>>

Complete ==
  /\ phase = "Ready"
  /\ ~crashed
  /\ journalPhase = "None"
  /\ topoRoute["B"] = "B"
  /\ topoRoute["A"] = "B"
  /\ \A s \in Shards : ~tabletDenied["B"][s] /\ tabletDenied["A"][s] /\ OpenTxOn("A", s) = {}
  /\ AllBufsEmpty("A") /\ AllBufsEmpty("B")
  /\ vrepl' = [c \in Clusters |-> [s \in Shards |-> [status |-> "None", pos |-> 0]]]
  /\ phase' = "Completed"
  /\ UNCHANGED <<db, topoDenied, tabletDenied, topoRoute, vgRoute, vgBuf, wState,
                 journalPhase, journalDir, fromC, toC, drainedShards, revCreated,
                 frozenPos, toStartPos, switchCount, crashCount, crashed>>

Quiescent ==
  /\ phase \in {"Ready", "Completed", "Cancelled"}
  /\ ~crashed
  /\ AllBufsEmpty("A") /\ AllBufsEmpty("B")
  /\ \A g \in Clusters : vgRoute[g] = topoRoute[g]
  /\ \A w \in Writes : wState[w] \in {"Idle", "Acked"}
  /\ UNCHANGED vars

-----------------------------------------------------------------------------
Next ==
  \/ \E w \in Writes, g \in Clusters : ClientSubmit(w, g) \/ VTGateExecDML(w, g)
  \/ \E w \in Writes, c \in Clusters : TxCommit(w, c)
  \/ \E g \in Clusters : VTGateSyncVSchema(g)
  \/ \E g \in Clusters, s \in Shards : VTGateBufferTimeoutDrain(g, s)
  \/ \E c \in Clusters, s \in Shards : VReplicateStep(c, s)
  \/ \E c \in Clusters : StartSwitch(c)
  \/ \E s \in Shards : Step1aWriteTopoDenied(s)
  \/ \E s \in Shards : Step1aRefreshTablet(s)
  \/ \E s \in Shards : Step1bDrainShard(s)
  \/ \E s \in Shards : Step2FreezeTargetShard(s)
  \/ \E s \in Shards : Step3SetupReverseShard(s)
  \/ Step3bPersistPoNR
  \/ RollbackPrePoNR
  \/ \E s \in Shards : Step4AllowToShard(s)
  \/ Step5aFlipToRoute
  \/ Step5bFlipFromRoute
  \/ \E s \in Shards : Step6StartReverseShard(s)
  \/ CoordinatorCrashAnyStep
  \/ CoordinatorRetry
  \/ Cancel
  \/ Complete
  \/ Quiescent

Fairness ==
  /\ \A w \in Writes, g \in Clusters : WF_vars(VTGateExecDML(w, g))
  /\ \A w \in Writes, c \in Clusters : WF_vars(TxCommit(w, c))
  /\ \A g \in Clusters : WF_vars(VTGateSyncVSchema(g))
  /\ \A g \in Clusters, s \in Shards : WF_vars(VTGateBufferTimeoutDrain(g, s))
  /\ \A c \in Clusters, s \in Shards : WF_vars(VReplicateStep(c, s))
  /\ \A s \in Shards : WF_vars(Step1aWriteTopoDenied(s))
  /\ \A s \in Shards : WF_vars(Step1aRefreshTablet(s))
  /\ \A s \in Shards : WF_vars(Step1bDrainShard(s))
  /\ \A s \in Shards : WF_vars(Step2FreezeTargetShard(s))
  /\ \A s \in Shards : WF_vars(Step3SetupReverseShard(s))
  /\ WF_vars(Step3bPersistPoNR)
  /\ \A s \in Shards : WF_vars(Step4AllowToShard(s))
  /\ WF_vars(Step5aFlipToRoute)
  /\ WF_vars(Step5bFlipFromRoute)
  /\ \A s \in Shards : WF_vars(Step6StartReverseShard(s))
  /\ WF_vars(CoordinatorRetry)

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
\* SAFETY INVARIANTS

TypeOK ==
  /\ \A c \in Clusters, s \in Shards : topoDenied[c][s] \in BOOLEAN
  /\ \A c \in Clusters, s \in Shards : tabletDenied[c][s] \in BOOLEAN
  /\ \A c \in Clusters : topoRoute[c] \in Clusters
  /\ \A g \in Clusters : vgRoute[g] \in Clusters
  /\ \A g \in Clusters, s \in Shards : vgBuf[g][s] \subseteq Writes
  /\ \A c \in Clusters, s \in Shards : vrepl[c][s].status \in {"None", "Running", "Stopped", "Frozen"}
  /\ \A c \in Clusters, s \in Shards : vrepl[c][s].pos \in 0..MaxWrites
  /\ \A w \in Writes : wState[w] \in {"Idle", "InFlightA", "InFlightB", "BufferedA", "BufferedB", "TxOpenA", "TxOpenB", "Acked"}
  /\ journalPhase \in {"None", "PrePoNR", "PoNR"}

\* 1. While migration is active (not Cancelled), never two writable primaries on
\*    any shard and never mixed clusters writable across shards.
SingleWriter ==
  phase /= "Cancelled" =>
    /\ \A s \in Shards : ~(tabletDenied["A"][s] = FALSE /\ tabletDenied["B"][s] = FALSE)
    /\ ~( (\E s \in Shards : ~tabletDenied["A"][s]) /\ (\E s \in Shards : ~tabletDenied["B"][s]) )

\* 2. On EVERY shard (while not Cancelled), the two clusters' logs NEVER diverge.
NoDivergence ==
  phase /= "Cancelled" =>
    \A s \in Shards : IsPrefix(db["A"][s], db["B"][s]) \/ IsPrefix(db["B"][s], db["A"][s])

\* 3. No write is ever duplicated on any shard of either cluster.
NoDuplicates ==
  \A c \in Clusters, s \in Shards : NoDups(db[c][s])

\* 4. While active, whichever cluster is writable holds every acknowledged write for that shard.
WritableHasAllAckedWrites ==
  phase /= "Cancelled" =>
    \A c \in Clusters, s \in Shards :
      ~tabletDenied[c][s] => (\A w \in AckedWritesOn(s) : InSeq(w, db[c][s]))

\* 5. After Complete, Cluster B holds every acknowledged write across all shards.
CompletedHasAllAckedWrites ==
  phase = "Completed" =>
    (\A s \in Shards : \A w \in AckedWritesOn(s) : InSeq(w, db["B"][s]))

\* 6. After Cancel, Cluster A holds every acknowledged write across all shards.
CancelledHasAllAckedWrites ==
  phase = "Cancelled" =>
    (\A s \in Shards : \A w \in AckedWritesOn(s) : InSeq(w, db["A"][s]))

\* 7. No active bi-directional VReplication loop on any shard.
NoVReplicationLoop ==
  \A s \in Shards : ~(vrepl["A"][s].status = "Running" /\ vrepl["B"][s].status = "Running")

-----------------------------------------------------------------------------
\* LIVENESS PROPERTIES

AllSubmittedWritesEventuallyAcked ==
  \A w \in Writes :
    (wState[w] \in {"InFlightA", "InFlightB", "BufferedA", "BufferedB", "TxOpenA", "TxOpenB"}) ~> (wState[w] = "Acked")

SwitchEventuallySettles ==
  (phase \notin {"Ready", "Completed", "Cancelled"}) ~> (phase \in {"Ready", "Completed", "Cancelled"})

=============================================================================
