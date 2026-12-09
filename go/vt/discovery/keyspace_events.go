/*
Copyright 2021 The Vitess Authors.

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

package discovery

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	"vitess.io/vitess/go/vt/key"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/sidecardb"
	"vitess.io/vitess/go/vt/srvtopo"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/vterrors"

	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

var (
	// waitConsistentKeyspacesCheck is the amount of time to wait for between checks to verify the keyspace is consistent.
	waitConsistentKeyspacesCheck = 100 * time.Millisecond
	kewHcSubscriberName          = "KeyspaceEventWatcher"
	// missingKeyspaceTTL is how long getKeyspaceStatus caches a NoNode result
	// for a keyspace's SrvKeyspace in the local cell. Without this cache,
	// every healthcheck event for a tablet whose keyspace has no SrvKeyspace
	// in the local cell would allocate a keyspaceState, register watchers,
	// and immediately tear it down — leaking the SrvVSchema listener (whose
	// callback always returns true) on every event. This is observable in
	// multi-cell deployments where some keyspaces are only served from a
	// subset of cells.
	missingKeyspaceTTL = 30 * time.Second
)

// KeyspaceEventWatcher is an auxiliary watcher that watches all availability incidents
// for all keyspaces in a Vitess cell and notifies listeners when the events have been resolved.
// Right now this is capable of detecting the end of failovers, both planned and unplanned,
// and the end of resharding operations.
//
// The KeyspaceEventWatcher works by consolidating TabletHealth events from a HealthCheck stream,
// which is a peer-to-peer check between nodes via GRPC, with events from a Topology Server, which
// are global to the cluster and stored in an external system like etcd.
type KeyspaceEventWatcher struct {
	ts        srvtopo.Server
	hc        HealthCheck
	localCell string

	mu        sync.Mutex
	keyspaces map[string]*keyspaceState
	// missingKeyspaces is a negative cache for keyspaces whose SrvKeyspace
	// does not exist in localCell. Entries expire after missingKeyspaceTTL.
	missingKeyspaces map[string]time.Time

	subsMu sync.Mutex
	subs   map[chan *KeyspaceEvent]struct{}
}

// KeyspaceEvent is yielded to all watchers when an availability event for a keyspace has been resolved
type KeyspaceEvent struct {
	// Cell is the cell where the keyspace lives
	Cell string

	// Keyspace is the name of the keyspace which was (partially) unavailable and is now fully healthy
	Keyspace string

	// Shards is a list of all the shards in the keyspace, including their state after the event is resolved
	Shards []ShardEvent

	// MoveTablesState records the current state of an ongoing MoveTables workflow
	MoveTablesState MoveTablesState
}

type ShardEvent struct {
	Tablet  *topodatapb.TabletAlias
	Target  *querypb.Target
	Serving bool
}

// NewKeyspaceEventWatcher returns a new watcher for all keyspace events in the given cell.
// It requires access to a topology server, and an existing HealthCheck implementation which
// will be used to detect unhealthy nodes.
func NewKeyspaceEventWatcher(ctx context.Context, topoServer srvtopo.Server, hc HealthCheck, localCell string) *KeyspaceEventWatcher {
	kew := &KeyspaceEventWatcher{
		hc:               hc,
		ts:               topoServer,
		localCell:        localCell,
		keyspaces:        make(map[string]*keyspaceState),
		missingKeyspaces: make(map[string]time.Time),
		subs:             make(map[chan *KeyspaceEvent]struct{}),
	}
	kew.run(ctx)
	log.Info("started watching keyspace events", slog.String("cell", localCell))
	return kew
}

// keyspaceState is the internal state for all the keyspaces that the KEW is
// currently watching.
type keyspaceState struct {
	kew      *KeyspaceEventWatcher
	keyspace string

	mu         sync.Mutex
	deleted    bool
	consistent bool

	lastError    error
	lastKeyspace *topodatapb.SrvKeyspace
	shards       map[string]*shardState

	moveTablesState *MoveTablesState

	// lastSrvVSchema is the last SrvVSchema onSrvVSchema received: the rules
	// a mark's shard read is classified with.
	lastSrvVSchema *vschemapb.SrvVSchema
	// srvVSchemaSwitching is set when the last classification of every shard,
	// on a SrvVSchema update, found a switch in progress. A mark's verdict
	// can't overrule it.
	srvVSchemaSwitching bool
	// marks holds the shards MarkShardMoveTablesSwitching marked since the
	// last SrvVSchema update, with what each one's shard read found.
	marks map[string]shardMark
	// markGeneration numbers the marks, so that a read applies only to the
	// mark that started it.
	markGeneration uint64
	// markDeadline is when a moveTablesState set by marks stops holding back
	// keyspace events: the first mark's buffering limit. It is zero when the
	// state came from a SrvVSchema update.
	markDeadline time.Time
}

// shardMark is a shard marked as buffering for a MoveTables switch of writes.
type shardMark struct {
	generation uint64
	verdict    shardSwitchVerdict
	// pending is set until a read of the shard record is applied.
	pending bool
	// reading is set while a read of the shard record is in flight.
	reading bool
}

// isConsistent returns whether the keyspace is currently consistent or not.
func (kss *keyspaceState) isConsistent() bool {
	kss.mu.Lock()
	defer kss.mu.Unlock()
	return kss.consistent
}

// isDeleted returns whether the keyspace has been marked deleted by a NoNode
// SrvKeyspace watch result.
func (kss *keyspaceState) isDeleted() bool {
	kss.mu.Lock()
	defer kss.mu.Unlock()
	return kss.deleted
}

// Format prints the internal state for this keyspace for debug purposes.
func (kss *keyspaceState) Format(f fmt.State, verb rune) {
	kss.mu.Lock()
	defer kss.mu.Unlock()

	fmt.Fprintf(f, "Keyspace(%s) = deleted: %v, consistent: %v, shards: [\n", kss.keyspace, kss.deleted, kss.consistent)
	for shard, ss := range kss.shards {
		fmt.Fprintf(f, "  Shard(%s) = target: [%s/%s %v], serving: %v, wait_for_reparent: %v, primary_not_serving: %v, externally_reparented: %d, current_primary: %s\n",
			shard,
			ss.target.Keyspace, ss.target.Shard, ss.target.TabletType,
			ss.serving, ss.waitForReparent, ss.primaryNotServing, ss.externallyReparented,
			ss.currentPrimary.String(),
		)
	}
	fmt.Fprintf(f, "]\n")
}

// beingResharded returns whether this keyspace is thought to be in the middle of a
// resharding operation. currentShard is the name of the shard that belongs to this
// keyspace and which we are trying to access. currentShard can _only_ be a primary shard.
func (kss *keyspaceState) beingResharded(currentShard string) bool {
	kss.mu.Lock()
	defer kss.mu.Unlock()

	// If the keyspace is gone, has no known availability events, or is in the middle of a
	// MoveTables then the keyspace cannot be in the middle of a resharding operation.
	if kss.deleted || kss.consistent || (kss.moveTablesState != nil && kss.moveTablesState.Typ != MoveTablesType(MoveTablesNone)) {
		return false
	}

	// If there are unequal and overlapping shards in the keyspace and any of them are
	// currently serving then we assume that we are in the middle of a Reshard.
	_, ckr, err := topo.ValidateShardName(currentShard)
	if err != nil || ckr == nil { // Assume not and avoid potential panic
		return false
	}
	for shard, sstate := range kss.shards {
		if !sstate.serving || shard == currentShard {
			continue
		}
		_, skr, err := topo.ValidateShardName(shard)
		if err != nil || skr == nil { // Assume not and avoid potential panic
			return false
		}
		if key.KeyRangeIntersect(ckr, skr) {
			return true
		}
	}

	return false
}

type shardState struct {
	target  *querypb.Target
	serving bool
	// waitForReparent is used to tell the keyspace event watcher
	// that this shard should be marked serving only after a reparent
	// operation has succeeded.
	waitForReparent bool

	// primaryNotServing is true when the latest healthcheck from the current
	// primary of this shard reported not serving. MarkShardNotServing does not
	// set waitForReparent while it is true.
	primaryNotServing bool

	externallyReparented int64
	currentPrimary       *topodatapb.TabletAlias
}

// Subscribe returns a channel that will receive any KeyspaceEvents for all keyspaces in the
// current cell.
func (kew *KeyspaceEventWatcher) Subscribe() chan *KeyspaceEvent {
	kew.subsMu.Lock()
	defer kew.subsMu.Unlock()
	// Use a decent size buffer to:
	// 1. Avoid blocking the KEW
	// 2. While not losing/missing any events
	// 3. And processing them in the order received
	// TODO: do we care about intermediate events?
	// If not, then we could instead e.g. pull the first/oldest event
	// from the channel, discard it, and add the current/latest.
	c := make(chan *KeyspaceEvent, 10)
	kew.subs[c] = struct{}{}
	return c
}

// Unsubscribe removes a listener previously returned from Subscribe
func (kew *KeyspaceEventWatcher) Unsubscribe(c chan *KeyspaceEvent) {
	kew.subsMu.Lock()
	defer kew.subsMu.Unlock()
	delete(kew.subs, c)
}

func (kew *KeyspaceEventWatcher) broadcast(ev *KeyspaceEvent) {
	kew.subsMu.Lock()
	defer kew.subsMu.Unlock()
	for c := range kew.subs {
		c <- ev
	}
}

func (kew *KeyspaceEventWatcher) run(ctx context.Context) {
	hcChan := kew.hc.Subscribe(kewHcSubscriberName)
	bufferCtx, bufferCancel := context.WithCancel(ctx)

	go func() {
		defer bufferCancel()

		for {
			select {
			case <-bufferCtx.Done():
				return
			case result := <-hcChan:
				if result == nil {
					return
				}
				kew.processHealthCheck(ctx, result)
			}
		}
	}()

	go func() {
		// Seed the keyspace statuses once at startup
		keyspaces, err := kew.ts.GetSrvKeyspaceNames(ctx, kew.localCell, true)
		if err != nil {
			log.Error("CEM: initialize failed for cell",
				slog.String("cell", kew.localCell),
				slog.Any("error", err),
				slog.String("error_code", vterrors.Code(err).String()))
			return
		}
		for _, ks := range keyspaces {
			kew.getKeyspaceStatus(ctx, ks)
		}
	}()
}

// ensureConsistentLocked checks if the current keyspace has recovered from an availability
// event, and if so, returns information about the availability event to all subscribers.
// Note: you MUST be holding the ks.mu when calling this function.
func (kss *keyspaceState) ensureConsistentLocked() {
	// if this keyspace is consistent, there's no ongoing availability event
	if kss.consistent {
		return
	}

	if kss.moveTablesState != nil && kss.moveTablesState.Typ != MoveTablesNone &&
		kss.moveTablesState.State != MoveTablesSwitched && !kss.markExpiredLocked() {
		return
	}

	// get the topology metadata for our primary from `lastKeyspace`; this value is refreshed
	// from our topology watcher whenever a change is detected, so it should always be up to date
	primary := topoproto.SrvKeyspaceGetPartition(kss.lastKeyspace, topodatapb.TabletType_PRIMARY)

	// if there's no primary, the keyspace is unhealthy;
	// if there are ShardTabletControls active, the keyspace is undergoing a topology change;
	// either way, the availability event is still ongoing
	if primary == nil || len(primary.ShardTabletControls) > 0 {
		return
	}

	activeShardsInPartition := make(map[string]bool)

	// iterate through all the primary shards that the topology server knows about;
	// for each shard, if our HealthCheck stream hasn't found the shard yet, or
	// if the HealthCheck stream still thinks the shard is unhealthy, this
	// means the availability event is still ongoing
	for _, shard := range primary.ShardReferences {
		sstate := kss.shards[shard.Name]
		if sstate == nil || !sstate.serving {
			return
		}
		activeShardsInPartition[shard.Name] = true
	}

	// iterate through all the shards as seen by our HealthCheck stream. if there are any
	// shards that HealthCheck thinks are healthy, and they haven't been seen by the topology
	// watcher, it means the keyspace is not fully consistent yet
	for shard, sstate := range kss.shards {
		if sstate.serving && !activeShardsInPartition[shard] {
			return
		}
	}

	// Clone the current moveTablesState, if any, to handle race conditions where it can get
	// updated while we're broadcasting.
	var moveTablesState MoveTablesState
	if kss.moveTablesState != nil {
		moveTablesState = *kss.moveTablesState
	}

	ksevent := &KeyspaceEvent{
		Cell:            kss.kew.localCell,
		Keyspace:        kss.keyspace,
		Shards:          make([]ShardEvent, 0, len(kss.shards)),
		MoveTablesState: moveTablesState,
	}

	// we haven't found any inconsistencies between the HealthCheck stream and the topology
	// watcher. this means the ongoing availability event has been resolved, so we can broadcast
	// a resolution event to all listeners
	kss.consistent = true
	log.Info("keyspace is now consistent", slog.String("keyspace", kss.keyspace))

	kss.moveTablesState = nil
	kss.srvVSchemaSwitching = false
	kss.clearMarksLocked()

	for shard, sstate := range kss.shards {
		ksevent.Shards = append(ksevent.Shards, ShardEvent{
			Tablet:  sstate.currentPrimary,
			Target:  sstate.target,
			Serving: sstate.serving,
		})

		log.Debug("keyspace event resolved: shard is now consistent",
			slog.String("keyspace", sstate.target.Keyspace),
			slog.String("shard", sstate.target.Shard),
			slog.Bool("serving", sstate.serving))

		if !sstate.serving {
			delete(kss.shards, shard)
		}
	}

	kss.kew.broadcast(ksevent)
}

// onHealthCheck is the callback that updates this keyspace with event data from the HealthCheck
// stream. The HealthCheck stream applies to all the keyspaces in the cluster and emits
// TabletHealth events to our parent KeyspaceWatcher, which will mux them into their
// corresponding keyspaceState.
func (kss *keyspaceState) onHealthCheck(th *TabletHealth) {
	// we only care about health events on the primary
	if th.Target.TabletType != topodatapb.TabletType_PRIMARY {
		return
	}

	kss.mu.Lock()
	defer kss.mu.Unlock()

	sstate := kss.shards[th.Target.Shard]

	// if we've never seen this shard before, we need to allocate a shardState for it, unless
	// we've received a _not serving_ shard event for a shard which we don't know about yet,
	// in which case we don't need to keep track of it. we'll start tracking it if/when the
	// shard becomes healthy again
	if sstate == nil {
		if !th.Serving {
			return
		}

		sstate = &shardState{target: th.Target}
		kss.shards[th.Target.Shard] = sstate
	}

	// Ignore a primary with an older known term. Terms come from each primary's
	// clock and are assumed to increase across reparents. A stopping primary
	// reports a negative term.
	if th.PrimaryTermStartTime > 0 && th.PrimaryTermStartTime < sstate.externallyReparented {
		if th.Serving {
			log.Warn("ignoring a serving primary with an older term than the highest known primary term",
				slog.String("tablet", topoproto.TabletAliasString(th.Tablet.GetAlias())),
				slog.String("keyspace", th.Target.Keyspace),
				slog.String("shard", th.Target.Shard),
				slog.String("primary_tablet", topoproto.TabletAliasString(sstate.currentPrimary)),
				slog.Time("primary_term_start_time", time.Unix(th.PrimaryTermStartTime, 0).UTC()),
				slog.Time("highest_primary_term_start_time", time.Unix(sstate.externallyReparented, 0).UTC()))
		}

		return
	}

	// if the shard went from serving to not serving, or the other way around, the keyspace
	// is undergoing an availability event
	if sstate.serving != th.Serving {
		kss.consistent = false
		switch {
		case th.Serving && sstate.waitForReparent:
			// While waiting for a reparent, if we receive a serving primary,
			// we should check if the primary term start time is greater than the externally reparented time.
			// We mark the shard serving only if it is. This is required so that we don't prematurely stop
			// buffering for PRS, or TabletExternallyReparented, after seeing a serving healthcheck from the
			// same old primary tablet that has already been turned read-only.
			if th.PrimaryTermStartTime > sstate.externallyReparented {
				sstate.waitForReparent = false
				sstate.serving = true
			}
		case th.Serving && !sstate.waitForReparent:
			sstate.serving = true
		case !th.Serving:
			sstate.serving = false
		}
	}
	if !th.Serving {
		// Once we have seen a non-serving primary healthcheck, there is no need for us to explicitly wait
		// for a reparent to happen. We use waitForReparent to ensure that we don't prematurely stop
		// buffering when we receive a serving healthcheck from the primary that is being demoted.
		// However, if we receive a non-serving check, then we know that we won't receive any more serving
		// health checks until reparent finishes. Specifically, this helps us when PRS fails, but
		// stops gracefully because the new candidate couldn't get caught up in time. In this case, we promote
		// the previous primary back. Without turning off waitForReparent here, we wouldn't be able to stop
		// buffering for that case.
		sstate.waitForReparent = false
	}

	// if the primary for this shard has been externally reparented, we're undergoing a failover,
	// which is considered an availability event. update this shard to point it to the new tablet
	// that acts as primary now
	if th.PrimaryTermStartTime != 0 && th.PrimaryTermStartTime > sstate.externallyReparented {
		sstate.externallyReparented = th.PrimaryTermStartTime
		sstate.currentPrimary = th.Tablet.Alias
		kss.consistent = false
	}

	// Record the serving state of the current primary only. The healthcheck
	// keeps reporting a dead former primary as a not serving PRIMARY.
	if topoproto.TabletAliasEqual(th.Tablet.GetAlias(), sstate.currentPrimary) {
		sstate.primaryNotServing = !th.Serving
	}

	kss.ensureConsistentLocked()
	if th.Serving {
		kss.rereadMarkLocked(th.Target.Shard)
	}
}

// rereadMarkLocked starts a new read of a marked shard whose last read found
// it switching, or failed. A cancelled switch allows the writes on the source
// again without a SrvVSchema update, so the serving health updates of the
// shard's primary are what show it. It reads one shard record per health
// update at most, only while the shard is held, and never two at once.
func (kss *keyspaceState) rereadMarkLocked(shard string) {
	mark, ok := kss.marks[shard]
	if !ok || mark.reading {
		return
	}
	if kss.markExpiredLocked() {
		// The mark no longer holds the keyspace, so its read can't release it.
		return
	}
	if !mark.pending && mark.verdict != shardNotSwitched {
		return
	}
	mark.reading = true
	kss.marks[shard] = mark
	// The read ends within topo.RemoteOperationTimeout.
	go kss.readMark(shard, mark.generation)
}

type MoveTablesStatus int

const (
	MoveTablesUnknown MoveTablesStatus = iota
	// MoveTablesSwitching is set when the write traffic is the middle of being switched from
	// the source to the target.
	MoveTablesSwitching
	// MoveTablesSwitched is set when write traffic has been completely switched to the target.
	MoveTablesSwitched
)

type MoveTablesType int

const (
	MoveTablesNone MoveTablesType = iota
	MoveTablesRegular
	MoveTablesShardByShard
)

type MoveTablesState struct {
	Typ   MoveTablesType
	State MoveTablesStatus
}

func (mts MoveTablesState) String() string {
	var typ, state string
	switch mts.Typ {
	case MoveTablesRegular:
		typ = "Regular"
	case MoveTablesShardByShard:
		typ = "ShardByShard"
	default:
		typ = "None"
	}
	switch mts.State {
	case MoveTablesSwitching:
		state = "Switching"
	case MoveTablesSwitched:
		state = "Switched"
	default:
		state = "Unknown"
	}
	return fmt.Sprintf("{Type: %s, State: %s}", typ, state)
}

// rulesReferenceKeyspace reports whether any routing rule in the SrvVSchema
// references the given keyspace: as the keyspace qualifier of a table routing
// rule's from-table or to-tables, as the source of a shard routing rule, or
// as the source of a primary keyspace routing rule, which is how a
// multi-tenant migration routes writes away from its source keyspace.
//
// This is safe to use as a MoveTables gate because the traffic switcher always
// writes keyspace-qualified rule variants naming both the source and the
// target keyspace, unquoted (see trafficSwitcher's routing rule handling, and
// getMoveTablesStatus below, which already matches rules against the same
// unquoted keyspace.table form), for regular as well as shard-by-shard
// workflows, at every stage from Create until Complete deletes the rules and
// the denied tables together. A keyspace not referenced by any rule therefore
// cannot start a MoveTables; one already in a MoveTables state is read anyway
// (see getMoveTablesStatus).
//
// Three deliberate limits of this gate:
//
//   - A workflow created with --no-routing-rules writes no rules at all, so
//     its keyspaces exit early here while setupInitialDeniedTables still
//     denies the tables on the target shards. That window is bounded by the
//     first traffic switch: --no-routing-rules is a create-time request field
//     that is never persisted on the workflow, and the traffic switcher never
//     consults it, so changeWriteRoute writes the ordinary routing rules
//     naming the source at SwitchWrites (table rules, or a shard rule for a
//     shard-by-shard migration), and the gate reports the workflow
//     from then on — which is where the state is needed, since that is when
//     denied tables move to the source and start failing live writes. Until
//     then the flag means Vitess routes nothing to those target tables, so
//     there is no traffic of its own to buffer. Detecting the workflow before
//     the switch previously depended on some unrelated routing rule existing
//     in the cluster; with none, the old any-rules-exist gate exited early
//     too. Closing that window entirely would mean scanning shard records for
//     every keyspace on every update, which is what this gate exists to avoid;
//     https://github.com/vitessio/vitess/issues/21076 tracks giving vtgate a
//     direct signal so the state no longer has to be inferred from the rules.
//
//   - A completed shard-by-shard migration leaves its source-keyspace shard
//     routing rules in place indefinitely, so that source keyspace keeps
//     falling through to the shard-record scan on every SrvVSchema update
//     until the rules are cleaned up. The scan stays scoped to that one
//     keyspace, which is the point of this gate.
//
//   - A keyspace routing rule applied by hand (ApplyKeyspaceRoutingRules) is
//     indistinguishable from one a multi-tenant migration wrote, so a keyspace
//     that is the source of a manual primary route is scanned on every
//     SrvVSchema update as if it might be mid-migration; with no denied tables
//     the scan finds nothing and reports no migration. The cost is scoped to
//     such source keyspaces and is what recognizing a multi-tenant cutover,
//     which used to go undetected entirely, currently requires.
//     https://github.com/vitessio/vitess/issues/21076 tracks a direct signal
//     that would remove the need to infer this from the rules at all.
func rulesReferenceKeyspace(vs *vschemapb.SrvVSchema, keyspace string) bool {
	prefix := keyspace + "."
	for _, rule := range vs.GetRoutingRules().GetRules() {
		if strings.HasPrefix(rule.GetFromTable(), prefix) {
			return true
		}
		for _, toTable := range rule.GetToTables() {
			if strings.HasPrefix(toTable, prefix) {
				return true
			}
		}
	}
	for _, rule := range vs.GetShardRoutingRules().GetRules() {
		// Only the rule's source: createDefaultShardRoutingRules writes
		// target.shard -> source at Create, when a partial migration has no
		// denied tables anywhere (setupInitialDeniedTables skips it), and
		// changeWriteRoute replaces that with source.shard -> target at
		// SwitchWrites, after stopSourceWrites has denied the tables on the
		// source. A reverse switch restores the first shape with the
		// keyspaces swapped. So the keyspace holding denied tables is a
		// from-keyspace of a shard rule, or named by the table rules Create
		// also writes. While those table rules exist, one referenced only as
		// a to-keyspace of a shard rule has nothing for the scan to find.
		if rule.GetFromKeyspace() == keyspace {
			return true
		}
	}
	_, routed := primaryKeyspaceRoute(vs, keyspace)
	return routed
}

// primaryKeyspaceRoute returns the keyspace a primary keyspace routing rule
// sends the given keyspace's writes to, and whether such a rule exists. A
// multi-tenant migration writes these through a known lifecycle:
// setupInitialRoutingRules creates them at Create as self routes, source ->
// source for each tablet type, changeWriteRoute repoints the primary one at
// the target during SwitchWrites, and deleteKeyspaceRoutingRules removes them
// at Complete together with the source's denied tables. They are not exclusive
// to it, though: ApplyKeyspaceRoutingRules lets an operator write the same
// records by hand, and nothing in a rule says which of the two produced it, so
// the gate cannot tell a migration's rule from a manual route (see the third
// limit on rulesReferenceKeyspace). The self route matters as much as
// the repointed one: stopSourceWrites denies the tables on the source before
// changeWriteRoute runs, so between the two the source has denied tables while
// its rule still points at itself, and a SrvVSchema update landing in that
// window must not conclude that nothing is going on.
//
// Only the rule for primaries is matched, and only where the keyspace is the
// rule's source. Every writer keys these rules by the source keyspace, with an
// @replica or @rdonly suffix for the other tablet types, so the migration's
// target is never a from-keyspace and never becomes scannable through this.
func primaryKeyspaceRoute(vs *vschemapb.SrvVSchema, keyspace string) (string, bool) {
	for _, rule := range vs.GetKeyspaceRoutingRules().GetRules() {
		if rule.GetFromKeyspace() == keyspace {
			return rule.GetToKeyspace(), true
		}
	}
	return "", false
}

// getMoveTablesStatus reports whether a MoveTables workflow is switching, or
// has switched, the writes of this keyspace's denied tables.
// Note: you MUST be holding kss.mu when calling this function.
func (kss *keyspaceState) getMoveTablesStatus(vs *vschemapb.SrvVSchema) (*MoveTablesState, error) {
	// If no routing rules reference this keyspace, then movetables is not in
	// progress for it, exit early. This check must be scoped to the keyspace:
	// every keyspaceState on every vtgate runs this on every SrvVSchema
	// update, and falling through fetches all of the keyspace's shard records
	// from the global topo server — an unrelated routing rule must not turn
	// one SrvVSchema write into a cluster-wide shard-record read storm.
	// A keyspace already in a MoveTables state is read anyway: the rules can
	// stop naming it while its tables are still denied, such as when a sibling
	// shard-by-shard workflow's Cancel deletes the table rules they share, and
	// only its shard records can tell that from a cancel of its own. It is read
	// until the switch completes or is cancelled.
	if !rulesReferenceKeyspace(vs, kss.keyspace) && !kss.movingTablesLocked() {
		return &MoveTablesState{Typ: MoveTablesNone, State: MoveTablesUnknown}, nil
	}

	shards := make([]string, 0, len(kss.shards))
	for _, sstate := range kss.shards {
		shards = append(shards, sstate.target.Shard)
	}
	shardInfos, err := kss.kew.readShards(kss.keyspace, shards)
	if err != nil {
		return &MoveTablesState{Typ: MoveTablesNone, State: MoveTablesUnknown}, err
	}
	return moveTablesStatusFromShards(kss.keyspace, vs, shardInfos), nil
}

// movingTablesLocked reports whether the keyspace is in a MoveTables state,
// set by a SrvVSchema update or a mark.
func (kss *keyspaceState) movingTablesLocked() bool {
	return kss.moveTablesState != nil && kss.moveTablesState.Typ != MoveTablesNone
}

// readShards reads the given shard records of a keyspace from the global topo
// server, in parallel, bounded by topo.RemoteOperationTimeout.
func (kew *KeyspaceEventWatcher) readShards(
	keyspace string, shards []string,
) ([]*topo.ShardInfo, error) {
	ctx, cancel := context.WithTimeout(context.Background(), topo.RemoteOperationTimeout)
	defer cancel()
	ts, err := kew.ts.GetTopoServer()
	if err != nil {
		return nil, err
	}
	if ts == nil {
		return nil, vterrors.New(vtrpcpb.Code_UNAVAILABLE, "no topo server to read shard records from")
	}
	shardInfos := make([]*topo.ShardInfo, len(shards))
	eg, ectx := errgroup.WithContext(ctx)
	for i, shard := range shards {
		eg.Go(func() error {
			si, err := ts.GetShard(ectx, keyspace, shard)
			if err != nil {
				return err
			}
			shardInfos[i] = si
			return nil
		})
	}
	if err := eg.Wait(); err != nil {
		return nil, err
	}
	return shardInfos, nil
}

// moveTablesStatusFromShards classifies a keyspace's MoveTables state from its
// shard records and the routing rules in the SrvVSchema. Every shard that
// denies tables gives a verdict of its own (see writeRoutes.shardVerdict), and
// the keyspace has switched once every shard with a verdict has.
func moveTablesStatusFromShards(
	keyspace string, vs *vschemapb.SrvVSchema, shardInfos []*topo.ShardInfo,
) *MoveTablesState {
	if !anyDeniedTables(shardInfos) {
		return &MoveTablesState{Typ: MoveTablesNone, State: MoveTablesUnknown}
	}
	routes := newWriteRoutes(keyspace, vs)
	verdicts := make([]shardSwitchVerdict, 0, len(shardInfos))
	// switchingShard and switchingTable name a table whose writes still land
	// in this keyspace, for the log.
	var switchingShard, switchingTable string
	for _, si := range shardInfos {
		verdict, table := routes.shardVerdict(si)
		if verdict == shardNotSwitched && switchingTable == "" {
			switchingShard, switchingTable = si.ShardName(), table
		}
		verdicts = append(verdicts, verdict)
	}
	state := moveTablesStateFromVerdicts(moveTablesTypeFor(keyspace, vs), verdicts)
	switch {
	case state.Typ == MoveTablesNone:
	case state.State == MoveTablesSwitched && routes.routesKeyspaceAway():
		log.Info("getMoveTablesStatus: MoveTables writes switched by a keyspace routing rule",
			slog.String("keyspace", keyspace), slog.String("routed_to", routes.keyspaceRoute),
			slog.String("state", state.String()))
	case state.Typ == MoveTablesShardByShard:
		log.Info("getMoveTablesStatus: declaring partial move tables",
			slog.String("keyspace", keyspace), slog.String("state", state.String()),
			slog.String("switching_shard", switchingShard),
			slog.String("switching_table", switchingTable))
	default:
		log.Info("getMoveTablesStatus: declaring regular move tables",
			slog.String("keyspace", keyspace), slog.String("state", state.String()),
			slog.String("switching_shard", switchingShard),
			slog.String("switching_table", switchingTable))
	}
	return state
}

// anyDeniedTables reports whether any shard denies a table, so the routing
// rules need resolving.
func anyDeniedTables(shardInfos []*topo.ShardInfo) bool {
	for _, si := range shardInfos {
		for _, tc := range si.TabletControls {
			if len(tc.DeniedTables) > 0 {
				return true
			}
		}
	}
	return false
}

// shardSwitchVerdict is what one shard's denied tables say about a MoveTables
// switch of the shard's keyspace.
type shardSwitchVerdict int

const (
	// shardNoMoveTables means no routing rule sends a write to any of the
	// shard's denied tables anywhere, so the shard says nothing about a
	// MoveTables: its denied tables, if any, belong to no workflow.
	shardNoMoveTables shardSwitchVerdict = iota
	// shardNotSwitched means writes to at least one denied table still go to
	// this keyspace.
	shardNotSwitched
	// shardSwitched means writes to every routed denied table go elsewhere.
	shardSwitched
)

func (v shardSwitchVerdict) String() string {
	switch v {
	case shardNotSwitched:
		return "not switched"
	case shardSwitched:
		return "switched"
	default:
		return "no MoveTables"
	}
}

// moveTablesStateFromVerdicts combines the shard verdicts of a keyspace: no
// MoveTables if no shard has a verdict, switched if every shard with one has
// switched, and switching otherwise.
func moveTablesStateFromVerdicts(
	typ MoveTablesType, verdicts []shardSwitchVerdict,
) *MoveTablesState {
	state := &MoveTablesState{Typ: MoveTablesNone, State: MoveTablesUnknown}
	decided := false
	switched := true
	for _, verdict := range verdicts {
		switch verdict {
		case shardNotSwitched:
			decided = true
			switched = false
		case shardSwitched:
			decided = true
		}
	}
	if !decided {
		return state
	}
	state.Typ = typ
	state.State = MoveTablesSwitching
	if switched {
		state.State = MoveTablesSwitched
	}
	return state
}

// moveTablesTypeFor reports a shard-by-shard migration when a shard routing
// rule is keyed by the keyspace and no primary keyspace routing rule names it.
// A multi-tenant migration routes the whole keyspace and is validated as
// exclusive with a shard-by-shard one, so a stale shard routing rule left by a
// completed shard-by-shard migration must not make it one. The type only
// labels the state; the verdicts decide it.
func moveTablesTypeFor(keyspace string, vs *vschemapb.SrvVSchema) MoveTablesType {
	if _, routed := primaryKeyspaceRoute(vs, keyspace); routed {
		return MoveTablesRegular
	}
	for _, rule := range vs.GetShardRoutingRules().GetRules() {
		if rule.GetFromKeyspace() == keyspace {
			return MoveTablesShardByShard
		}
	}
	return MoveTablesRegular
}

// writeRoutes resolves, from the routing rules in a SrvVSchema, the keyspace
// vtgate sends a primary write for one of a keyspace's denied tables to: a
// primary keyspace routing rule, then the table routing rules, then the shard
// routing rule of the keyspace those give (VSchema.FindRoutedShard). It covers
// the rule shapes the MoveTables workflows write, not every rule an operator
// can apply by hand.
//
// A MoveTables normally leaves no table without a rule while its writes are
// denied. Three shapes do, and keep the keyspace's own writes:
//
//   - A multi-tenant migration writes only keyspace routing rules. While
//     SwitchWrites runs, stopSourceWrites has denied the tables on the source
//     but changeWriteRoute has not repointed the keyspace's self route yet.
//     A self route is a no-op for routing, and an operator can also hold one
//     by hand on the source of an ordinary MoveTables, so the table rules
//     still decide first when there are any. A denied table no workflow owns
//     can't be told apart from a multi-tenant one here, so under a self route
//     it keeps the keyspace switching, as it always has.
//   - Its own shard routing rule sends a shard elsewhere (shard-by-shard).
//   - Another keyspace's shard routing rule sends the shard here: the
//     create-time rule of a shard-by-shard migration, which a sibling
//     workflow's Complete or Cancel leaves without table rules
//     (deleteRoutingRules removes the table rules they all share).
//
// Any other denied table without a rule belongs to no workflow -- one left by
// an earlier operation, or set with SetShardTabletControl -- and is skipped.
// A workflow created with --no-routing-rules has no rules until
// changeWriteRoute writes them, so it is not seen before then. Rules for
// replica and rdonly reads say nothing about writes and are ignored.
//
// It runs under kss.mu on every SrvVSchema update, for every shard and every
// denied table, so each table is resolved once and lookups don't allocate.
type writeRoutes struct {
	keyspace string
	// keyspaceRoute is where the keyspace's primary keyspace routing rule
	// sends its writes, or "" without one.
	keyspaceRoute string
	// tables maps each primary table rule's from-table to its first
	// to-table.
	tables map[string]string
	// targeted holds the first to-table of every primary table rule.
	targeted map[string]bool
	// shards maps a shard routing rule's from-keyspace and shard to its
	// to-keyspace.
	shards map[string]map[string]string
	// shardsInto holds the shards a shard routing rule sends to this
	// keyspace.
	shardsInto map[string]bool
	// resolved memoizes tableRoute per denied table.
	resolved map[string]tableRoute
}

// tableRoute is where the keyspace and table routing rules send a table's
// writes, before shard routing rules apply.
type tableRoute struct {
	keyspace string
	routed   bool
}

func newWriteRoutes(keyspace string, vs *vschemapb.SrvVSchema) *writeRoutes {
	keyspaceRoute, _ := primaryKeyspaceRoute(vs, keyspace)
	tableRules := vs.GetRoutingRules().GetRules()
	r := &writeRoutes{
		keyspace:      keyspace,
		keyspaceRoute: keyspaceRoute,
		tables:        make(map[string]string, len(tableRules)),
		targeted:      make(map[string]bool, len(tableRules)),
		shards:        make(map[string]map[string]string),
		shardsInto:    make(map[string]bool),
		resolved:      make(map[string]tableRoute),
	}
	for _, rule := range tableRules {
		toTables := rule.GetToTables()
		// A tablet type suffix (t@replica) marks a read rule.
		if len(toTables) == 0 || strings.Contains(rule.GetFromTable(), "@") {
			continue
		}
		r.tables[rule.GetFromTable()] = toTables[0]
		r.targeted[toTables[0]] = true
	}
	for _, rule := range vs.GetShardRoutingRules().GetRules() {
		from := rule.GetFromKeyspace()
		if r.shards[from] == nil {
			r.shards[from] = make(map[string]string)
		}
		r.shards[from][rule.GetShard()] = rule.GetToKeyspace()
		if rule.GetToKeyspace() == keyspace {
			r.shardsInto[rule.GetShard()] = true
		}
	}
	return r
}

// routesKeyspaceAway reports whether a primary keyspace routing rule sends the
// keyspace's writes to another keyspace.
func (r *writeRoutes) routesKeyspaceAway() bool {
	return r.keyspaceRoute != "" && r.keyspaceRoute != r.keyspace
}

// shardVerdict resolves the write route of every table the shard denies. With
// shardNotSwitched it also returns the table whose writes still land here.
func (r *writeRoutes) shardVerdict(si *topo.ShardInfo) (shardSwitchVerdict, string) {
	verdict := shardNoMoveTables
	for _, tc := range si.TabletControls {
		for _, table := range tc.DeniedTables {
			keyspace, routed := r.writeKeyspace(table, si.ShardName())
			if !routed {
				continue
			}
			if keyspace == r.keyspace {
				return shardNotSwitched, table
			}
			verdict = shardSwitched
		}
	}
	return verdict, ""
}

// writeKeyspace returns the keyspace a primary write to the table on the
// shard goes to, and false if no rule routes it.
func (r *writeRoutes) writeKeyspace(table, shard string) (string, bool) {
	keyspace, routed := r.tableKeyspace(table, shard)
	if !routed {
		return "", false
	}
	if to, ok := r.shards[keyspace][shard]; ok {
		return to, true
	}
	return keyspace, true
}

// tableKeyspace returns the keyspace the keyspace and table routing rules send
// the table's writes to, before shard routing rules apply.
func (r *writeRoutes) tableKeyspace(table, shard string) (string, bool) {
	if r.routesKeyspaceAway() {
		return r.keyspaceRoute, true
	}
	route, ok := r.resolved[table]
	if !ok {
		route = r.resolveTable(table)
		r.resolved[table] = route
	}
	if route.routed {
		return route.keyspace, true
	}
	if _, ok := r.shards[r.keyspace][shard]; ok {
		return r.keyspace, true
	}
	if r.shardsInto[shard] {
		return r.keyspace, true
	}
	return "", false
}

// resolveTable resolves the table rules for one of the keyspace's tables.
func (r *writeRoutes) resolveTable(table string) tableRoute {
	qualified := r.keyspace + "." + table
	// The qualified rule first: the unqualified one can belong to a
	// same-named table of another keyspace's workflow.
	if keyspace, ok := r.ruleKeyspace(qualified); ok {
		return tableRoute{keyspace: keyspace, routed: true}
	}
	// A switch deletes its target's own qualified rule, so while the
	// reverse switch runs only other names route here, such as the forward
	// source's qualified rule.
	// That also covers the unqualified rule: a workflow writes it next to
	// the qualified ones, and it can belong to another keyspace's table.
	if r.targeted[qualified] {
		return tableRoute{keyspace: r.keyspace, routed: true}
	}
	if r.keyspaceRoute == r.keyspace {
		return tableRoute{keyspace: r.keyspace, routed: true}
	}
	return tableRoute{}
}

// ruleKeyspace returns the keyspace of the first to-table of the table rule
// for fromTable. MoveTables writes keyspace-qualified to-tables.
func (r *writeRoutes) ruleKeyspace(fromTable string) (string, bool) {
	toTable, ok := r.tables[fromTable]
	if !ok {
		return "", false
	}
	keyspace, _, qualified := strings.Cut(toTable, ".")
	if !qualified {
		return "", false
	}
	return keyspace, true
}

// onSrvKeyspace is the callback that updates this keyspace with fresh topology data from our
// topology server. this callback is called from a Watcher in the topo server whenever a change to
// the topology for this keyspace occurs. This watcher is dedicated to this keyspace, and will
// only yield topology metadata changes for as long as we're interested on this keyspace.
func (kss *keyspaceState) onSrvKeyspace(newKeyspace *topodatapb.SrvKeyspace, newError error) bool {
	kss.mu.Lock()
	defer kss.mu.Unlock()

	// if the topology watcher has seen a NoNode while watching this keyspace, it means the keyspace
	// has been deleted from the cluster. we mark it for eventual cleanup here, as we no longer need
	// to keep watching for events in this keyspace.
	if topo.IsErrType(newError, topo.NoNode) {
		kss.deleted = true
		log.Info("keyspace deleted", slog.String("keyspace", kss.keyspace))
		return false
	}

	// If there's another kind of error while watching this keyspace, we assume it's temporary and
	// related to the topology server, not to the keyspace itself. we'll keep waiting for more
	// topology events.
	if newError != nil {
		kss.lastError = newError
		log.Error("error while watching keyspace",
			slog.String("keyspace", kss.keyspace),
			slog.Any("error", newError),
			slog.String("error_code", vterrors.Code(newError).String()))
		return true
	}

	// If the topology metadata for our keyspace is identical to the last one we saw there's nothing to
	// do here. this is a side-effect of the way ETCD watchers work.
	if proto.Equal(kss.lastKeyspace, newKeyspace) {
		// no changes
		return true
	}

	// we only mark this keyspace as inconsistent if there has been a topology change in the PRIMARY
	// for this keyspace, but we store the topology metadata for both primary and replicas for
	// future-proofing.
	var oldPrimary, newPrimary *topodatapb.SrvKeyspace_KeyspacePartition
	if kss.lastKeyspace != nil {
		oldPrimary = topoproto.SrvKeyspaceGetPartition(kss.lastKeyspace, topodatapb.TabletType_PRIMARY)
	}
	if newKeyspace != nil {
		newPrimary = topoproto.SrvKeyspaceGetPartition(newKeyspace, topodatapb.TabletType_PRIMARY)
	}
	if !proto.Equal(oldPrimary, newPrimary) {
		kss.consistent = false
	}

	kss.lastKeyspace = newKeyspace
	kss.ensureConsistentLocked()
	return true
}

// isServing returns whether a keyspace has at least one serving shard or not.
func (kss *keyspaceState) isServing() bool {
	kss.mu.Lock()
	defer kss.mu.Unlock()
	for _, state := range kss.shards {
		if state.serving {
			return true
		}
	}
	return false
}

// onSrvVSchema is called from a Watcher in the topo server whenever the SrvVSchema is updated by Vitess.
// For the purposes here, we are interested in updates to the RoutingRules,
// ShardRoutingRules or KeyspaceRoutingRules, which tell whether a MoveTables
// has switched its writes. Changes to the DeniedTables of a Shard record don't
// update the SrvVSchema (see MarkShardMoveTablesSwitching), so a cancelled
// switch is seen here only if an unrelated SrvVSchema update follows it. A held
// shard's health updates see it otherwise (see rereadMarkLocked).
func (kss *keyspaceState) onSrvVSchema(vs *vschemapb.SrvVSchema, err error) bool {
	kss.mu.Lock()
	defer kss.mu.Unlock()
	// If onSrvKeyspace has already marked this keyspace deleted (NoNode in
	// localCell), unregister this listener too — including on nil-payload
	// updates from a server shutdown. onSrvVSchema otherwise always returns
	// true, so the resilient SrvVSchema watcher would keep the closure —
	// and the orphan keyspaceState it captures — in its listeners slice
	// forever and re-run this callback's work on every update.
	if kss.deleted {
		return false
	}
	// The vschema can be nil if the server is currently shutting down.
	if vs == nil {
		return true
	}
	// Use a local for the new state — getMoveTablesStatus returns (nil, err)
	// on failure, and assigning directly into kss.moveTablesState would
	// silently clobber the previously-tracked state on a transient topo blip.
	kss.lastSrvVSchema = vs
	newState, kerr := kss.getMoveTablesStatus(vs)
	if kerr != nil {
		log.Error("onSrvVSchema: failed to get move tables status",
			slog.String("keyspace", kss.keyspace),
			slog.Any("error", kerr),
			slog.String("error_code", vterrors.Code(kerr).String()))
		return true
	}
	wasMoveTables := kss.movingTablesLocked()
	// This classification read every shard, so it replaces the marks'.
	kss.moveTablesState = newState
	kss.srvVSchemaSwitching = newState.Typ != MoveTablesNone &&
		newState.State == MoveTablesSwitching
	kss.clearMarksLocked()
	if newState.Typ != MoveTablesNone || wasMoveTables {
		// Mark the keyspace as inconsistent. ensureConsistentLocked() checks if the workflow is
		// switched, or no longer exists because it was cancelled, and if so, it will send an
		// event to the buffering subscribers to indicate that buffering can be stopped.
		kss.consistent = false
		kss.ensureConsistentLocked()
	}
	return true
}

// newKeyspaceState allocates the internal state required to keep track of availability incidents
// in this keyspace, and starts up a SrvKeyspace watcher on our topology server which will update
// our keyspaceState with any topology changes in real time.
func newKeyspaceState(ctx context.Context, kew *KeyspaceEventWatcher, cell, keyspace string) *keyspaceState {
	log.Info("created dedicated watcher for keyspace", slog.String("cell", cell), slog.String("keyspace", keyspace))
	kss := &keyspaceState{
		kew:      kew,
		keyspace: keyspace,
		shards:   make(map[string]*shardState),
	}
	kew.ts.WatchSrvKeyspace(ctx, cell, keyspace, kss.onSrvKeyspace)
	if kss.isDeleted() {
		// SrvKeyspace returned NoNode synchronously via the cached value
		// during addListener, so this keyspaceState is already discarded.
		// Skip the SrvVSchema listener: onSrvVSchema always returns true,
		// and the listener would never be reaped — pinning the orphan
		// keyspaceState in the SrvVSchema watcher's listeners slice.
		return kss
	}
	kew.ts.WatchSrvVSchema(ctx, cell, kss.onSrvVSchema)
	return kss
}

// processHealthCheck is the callback that is called by the global HealthCheck stream that was
// initiated by this KeyspaceEventWatcher. It redirects the TabletHealth event to the
// corresponding keyspaceState.
func (kew *KeyspaceEventWatcher) processHealthCheck(ctx context.Context, th *TabletHealth) {
	kss := kew.getKeyspaceStatus(ctx, th.Target.Keyspace)
	if kss == nil {
		return
	}

	kss.onHealthCheck(th)
}

// getKeyspaceStatus returns the keyspaceState object for the corresponding keyspace, allocating
// it if we've never seen the keyspace before.
func (kew *KeyspaceEventWatcher) getKeyspaceStatus(ctx context.Context, keyspace string) *keyspaceState {
	kew.mu.Lock()
	defer kew.mu.Unlock()
	kss := kew.keyspaces[keyspace]
	if kss == nil {
		// Skip allocation if we recently confirmed this keyspace has no
		// SrvKeyspace in the local cell. Healthchecks for tablets in other
		// watched cells can otherwise drive this path >1k times/sec.
		if t, ok := kew.missingKeyspaces[keyspace]; ok {
			if time.Since(t) < missingKeyspaceTTL {
				return nil
			}
			delete(kew.missingKeyspaces, keyspace)
		}
		kss = newKeyspaceState(ctx, kew, kew.localCell, keyspace)
		kew.keyspaces[keyspace] = kss
	}
	if kss.isDeleted() {
		kss = nil
		delete(kew.keyspaces, keyspace)
		kew.missingKeyspaces[keyspace] = time.Now()
		// Delete from the sidecar database identifier cache as well.
		// Ignore any errors as they should all mean that the entry
		// does not exist in the cache (which will be common).
		sdbidc, _ := sidecardb.GetIdentifierCache()
		if sdbidc != nil {
			sdbidc.Delete(keyspace)
		}
	}
	return kss
}

// TargetIsBeingResharded checks if the reason why the given target is not accessible right now
// is because the keyspace where it resides is (potentially) undergoing a resharding operation.
// This is not a fully accurate heuristic, but it's good enough that we'd want to buffer the
// request for the given target under the assumption that the reason why it cannot be completed
// right now is transitory.
func (kew *KeyspaceEventWatcher) TargetIsBeingResharded(ctx context.Context, target *querypb.Target) bool {
	if target.TabletType != topodatapb.TabletType_PRIMARY {
		return false
	}
	ks := kew.getKeyspaceStatus(ctx, target.Keyspace)
	if ks == nil {
		return false
	}
	return ks.beingResharded(target.Shard)
}

// ShouldStartBufferingForTarget checks if we should be starting buffering for the given target.
// We check the following things before we start buffering -
//  1. The shard must have a primary.
//  2. The primary must be non-serving.
//  3. The keyspace must be marked inconsistent.
//
// This buffering is meant to kick in during a Planned Reparent Shard operation.
// As part of that operation the old primary will become non-serving. At that point
// this code should return true to start buffering requests.
// Just as the PRS operation completes, a new primary will be elected, and
// it will send its own healthcheck stating that it is serving. We should buffer requests until
// that point.
//
// There are use cases where people do not run with a Primary server at all, so we must
// verify that we only start buffering when a primary was present, and it went not serving.
// The shard state keeps track of the current primary and the last externally reparented time, which
// we can use to determine that there was a serving primary which now became non serving. This is
// only possible in a DemotePrimary RPC which are only called from ERS and PRS. So buffering will
// stop when these operations succeed. We also return the tablet alias of the primary if it is serving.
func (kew *KeyspaceEventWatcher) ShouldStartBufferingForTarget(ctx context.Context, target *querypb.Target) (*topodatapb.TabletAlias, bool) {
	if target.TabletType != topodatapb.TabletType_PRIMARY {
		// We don't support buffering for any target tablet type other than the primary.
		return nil, false
	}
	ks := kew.getKeyspaceStatus(ctx, target.Keyspace)
	if ks == nil {
		// If the keyspace status is nil, then the keyspace must be deleted.
		// The user query is trying to access a keyspace that has been deleted.
		// There is no reason to buffer this query.
		return nil, false
	}
	ks.mu.Lock()
	defer ks.mu.Unlock()
	if state, ok := ks.shards[target.Shard]; ok {
		// As described in the function comment, we only want to start buffering when all the following conditions are met -
		// 1. The shard must have a primary. We check this by checking the currentPrimary and externallyReparented fields being non-empty.
		//    They are set the first time the shard registers an update from a serving primary and are never cleared out after that.
		//    If the user has configured vtgates to wait for the primary tablet healthchecks before starting query service, this condition
		//    will always be true.
		// 2. The primary must be non-serving. We check this by checking the serving field in the shard state.
		// 	  When a primary becomes non-serving, it also marks the keyspace inconsistent. So the next check is only added
		//    for being defensive against any bugs.
		// 3. The keyspace must be marked inconsistent. We check this by checking the consistent field in the keyspace state.
		//
		// The reason we need all the three checks is that we want to be very defensive in when we start buffering.
		// We don't want to start buffering when we don't know for sure if the primary
		// is not serving and we will receive an update that stops buffering soon.
		return state.currentPrimary, !state.serving && !ks.consistent && state.externallyReparented != 0 && state.currentPrimary != nil
	}
	return nil, false
}

// GetServingKeyspaces gets the serving keyspaces from the keyspace event watcher.
func (kew *KeyspaceEventWatcher) GetServingKeyspaces() []string {
	kew.mu.Lock()
	defer kew.mu.Unlock()

	var servingKeyspaces []string
	for ksName, state := range kew.keyspaces {
		if state.isServing() {
			servingKeyspaces = append(servingKeyspaces, ksName)
		}
	}
	return servingKeyspaces
}

// WaitForConsistentKeyspaces waits for the given set of keyspaces to be marked consistent.
func (kew *KeyspaceEventWatcher) WaitForConsistentKeyspaces(ctx context.Context, ksList []string) error {
	// We don't want to change the original keyspace list that we receive so we clone it
	// before we empty it elements down below.
	keyspaces := slices.Clone(ksList)
	for {
		// We empty keyspaces as we find them to be consistent.
		allConsistent := true
		for i, ks := range keyspaces {
			if ks == "" {
				continue
			}

			// Get the keyspace status and see it is consistent yet or not.
			kss := kew.getKeyspaceStatus(ctx, ks)
			// If kss is nil, then it must be deleted. In that case too it is fine for us to consider
			// it consistent since the keyspace has been deleted.
			if kss == nil || kss.isConsistent() {
				keyspaces[i] = ""
			} else {
				allConsistent = false
			}
		}

		if allConsistent {
			// all the keyspaces are consistent.
			return nil
		}

		// Unblock after the sleep or when the context has expired.
		select {
		case <-ctx.Done():
			for _, ks := range keyspaces {
				if ks != "" {
					log.Info("keyspace didn't become consistent", slog.String("keyspace", ks))
				}
			}
			return ctx.Err()
		case <-time.After(waitConsistentKeyspacesCheck):
		}
	}
}

// MarkShardMoveTablesSwitching marks the given shard as buffering for a
// MoveTables switch of writes, which denied a table on it, and returns
// whether the shard was found. Unlike MarkShardNotServing it leaves the shard
// serving, so a health update alone can't end the buffering: the keyspace is
// held switching until a SrvVSchema update shows the switch or its cancel, a
// read of the shard's record shows that it no longer denies a table being
// moved, or maxDuration (the buffer's own limit) passes.
//
// No SrvVSchema update comes with the denied table (stopSourceWrites doesn't
// rebuild it), so the watcher's state can't tell a switch in progress from a
// stale error or a table no workflow owns. A read of the shard's record, off
// the request path, decides that and releases the buffering when no switch is
// in progress. Each serving health update of the shard's primary reads it
// again while it is held, which is how a cancel is seen.
func (kew *KeyspaceEventWatcher) MarkShardMoveTablesSwitching(
	ctx context.Context, keyspace, shard string, maxDuration time.Duration,
) bool {
	kss := kew.getKeyspaceStatus(ctx, keyspace)
	if kss == nil {
		// Only happens if the keyspace was deleted.
		return false
	}
	generation, ok := kss.markMoveTablesSwitching(shard, maxDuration)
	if !ok {
		return false
	}
	go kss.readMark(shard, generation)
	return true
}

// markMoveTablesSwitching records the mark of MarkShardMoveTablesSwitching and
// returns its generation.
func (kss *keyspaceState) markMoveTablesSwitching(
	shard string, maxDuration time.Duration,
) (uint64, bool) {
	kss.mu.Lock()
	defer kss.mu.Unlock()
	if kss.shards[shard] == nil {
		// This only happens if the shard is deleted, or if
		// the keyspace event watcher hasn't seen the shard at all.
		return 0, false
	}
	if kss.markExpiredLocked() {
		// The hold of the earlier marks is over, and their verdicts with it.
		kss.clearMarksLocked()
	}
	if kss.marks == nil {
		kss.marks = make(map[string]shardMark)
	}
	kss.markGeneration++
	kss.marks[shard] = shardMark{generation: kss.markGeneration, pending: true, reading: true}
	// Later marks don't extend the hold: a switch denies its tables on every
	// shard at once, and a stuck one must not hold the keyspace forever.
	if kss.markDeadline.IsZero() {
		kss.markDeadline = time.Now().Add(maxDuration)
	}
	kss.moveTablesState = kss.markStateLocked()
	kss.consistent = false
	log.Info("MarkShardMoveTablesSwitching: buffering for a MoveTables switch of writes",
		slog.String("keyspace", kss.keyspace), slog.String("shard", shard))
	return kss.markGeneration, true
}

// readMark reads the record of a marked shard and applies it. A read error
// leaves the mark as it was, for the next health update of the shard's
// primary, SrvVSchema update or the mark's expiry.
func (kss *keyspaceState) readMark(shard string, generation uint64) {
	shardInfos, err := kss.kew.readShards(kss.keyspace, []string{shard})
	if err != nil {
		log.Warn("MarkShardMoveTablesSwitching: failed to read the marked shard",
			slog.String("keyspace", kss.keyspace), slog.String("shard", shard),
			slog.Any("error", err))
		kss.endMarkRead(shard, generation)
		return
	}
	kss.applyMarkVerdict(shard, generation, shardInfos[0])
}

// endMarkRead records that a read of the mark of the given generation failed.
func (kss *keyspaceState) endMarkRead(shard string, generation uint64) {
	kss.mu.Lock()
	defer kss.mu.Unlock()
	mark, ok := kss.marks[shard]
	if !ok || mark.generation != generation {
		return
	}
	mark.reading = false
	kss.marks[shard] = mark
}

// applyMarkVerdict classifies the record a mark read with the current rules
// and releases the buffering if no marked shard is still switching. It drops
// the record if the keyspace was deleted or the mark is gone or newer: a
// SrvVSchema update since the mark classified every shard and stands.
func (kss *keyspaceState) applyMarkVerdict(
	shard string, generation uint64, si *topo.ShardInfo,
) {
	kss.mu.Lock()
	defer kss.mu.Unlock()
	// A gone mark reads as generation 0, which no mark has.
	if kss.marks[shard].generation != generation || kss.deleted {
		return
	}
	verdict, _ := newWriteRoutes(kss.keyspace, kss.lastSrvVSchema).shardVerdict(si)
	kss.marks[shard] = shardMark{generation: generation, verdict: verdict}
	kss.moveTablesState = kss.markStateLocked()
	log.Info("MarkShardMoveTablesSwitching: read the marked shard",
		slog.String("keyspace", kss.keyspace), slog.String("shard", shard),
		slog.String("verdict", verdict.String()),
		slog.String("state", kss.moveTablesState.String()))
	kss.ensureConsistentLocked()
}

// markStateLocked combines the verdicts of the marked shards: a shard whose
// read is pending counts as still switching, and so does the keyspace when
// the last SrvVSchema update found it switching.
func (kss *keyspaceState) markStateLocked() *MoveTablesState {
	verdicts := make([]shardSwitchVerdict, 0, len(kss.marks)+1)
	if kss.srvVSchemaSwitching {
		verdicts = append(verdicts, shardNotSwitched)
	}
	for _, mark := range kss.marks {
		verdict := mark.verdict
		if mark.pending {
			verdict = shardNotSwitched
		}
		verdicts = append(verdicts, verdict)
	}
	typ := moveTablesTypeFor(kss.keyspace, kss.lastSrvVSchema)
	return moveTablesStateFromVerdicts(typ, verdicts)
}

// markExpiredLocked reports whether the moveTablesState set by marks has
// outlived the buffering that made them.
func (kss *keyspaceState) markExpiredLocked() bool {
	return !kss.markDeadline.IsZero() && time.Now().After(kss.markDeadline)
}

// clearMarksLocked forgets the marks, once a SrvVSchema update or a keyspace
// event has replaced their state.
func (kss *keyspaceState) clearMarksLocked() {
	kss.marks = nil
	kss.markDeadline = time.Time{}
}

// MarkShardNotServing marks the given shard not serving.
// We use this when we start buffering for a given shard. This helps
// coordinate between the sharding logic and the keyspace event watcher.
// We take in a boolean as well to tell us whether this error is because
// a reparent is ongoing. If it is, and the current primary has not already
// reported not serving, we also mark the shard to wait for a reparent.
// The return argument is whether the shard was found and marked not serving successfully or not.
func (kew *KeyspaceEventWatcher) MarkShardNotServing(ctx context.Context, keyspace string, shard string, isReparentErr bool) bool {
	kss := kew.getKeyspaceStatus(ctx, keyspace)
	if kss == nil {
		// Only happens if the keyspace was deleted.
		return false
	}
	kss.mu.Lock()
	defer kss.mu.Unlock()
	sstate := kss.shards[shard]
	if sstate == nil {
		// This only happens if the shard is deleted, or if
		// the keyspace event watcher hasn't seen the shard at all.
		return false
	}
	// Mark the keyspace inconsistent and the shard not serving.
	kss.consistent = false
	sstate.serving = false

	// Skip waitForReparent while the current primary reports not serving.
	// onHealthCheck marks the shard serving on a same-term recovery only while
	// waitForReparent is unset.
	if isReparentErr && !sstate.primaryNotServing {
		// If the error was triggered because a reparent operation has started.
		// We mark the shard to wait for a reparent to finish before marking it serving.
		// This is required to prevent premature stopping of buffering if we receive
		// a serving healthcheck from a primary that is being demoted.
		sstate.waitForReparent = true
	}
	return true
}
