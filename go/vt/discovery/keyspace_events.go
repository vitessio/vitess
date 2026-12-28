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

	"vitess.io/vitess/go/sqlescape"
	"vitess.io/vitess/go/vt/key"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/sidecardb"
	"vitess.io/vitess/go/vt/srvtopo"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/topotools"
	"vitess.io/vitess/go/vt/vterrors"

	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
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
	// shardRouting is whether vtgate follows shard routing rules
	// (--enable-partial-keyspace-migration). Without it they route nothing.
	shardRouting bool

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
// will be used to detect unhealthy nodes. shardRouting is whether vtgate follows shard
// routing rules.
func NewKeyspaceEventWatcher(
	ctx context.Context, topoServer srvtopo.Server, hc HealthCheck, localCell string, shardRouting bool,
) *KeyspaceEventWatcher {
	kew := &KeyspaceEventWatcher{
		hc:               hc,
		ts:               topoServer,
		localCell:        localCell,
		shardRouting:     shardRouting,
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

	if kss.moveTablesState != nil && kss.moveTablesState.Typ != MoveTablesNone && kss.moveTablesState.State != MoveTablesSwitched {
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
// target keyspace, unquoted (see trafficSwitcher's routing rule handling), for
// regular as well as shard-by-shard workflows, at every stage from Create until
// Complete deletes the rules and the denied tables together. A keyspace not
// referenced by any rule therefore cannot be part of an in-progress MoveTables.
// A to-table backticked by hand counts too, since vtgate unescapes it. A
// from-table doesn't: vtgate looks it up as written.
//
// Four deliberate limits of this gate:
//
//   - A workflow created with --no-routing-rules writes no rules at all, so
//     its keyspaces exit early here while setupInitialDeniedTables still
//     denies the tables on the target shards. That window is bounded by the
//     first traffic switch: --no-routing-rules is a create-time request field
//     that is never persisted on the workflow, and the traffic switcher never
//     consults it, so changeWriteRoute writes the ordinary table routing rules
//     naming both keyspaces at SwitchWrites, and the gate reports the workflow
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
//
//   - A shard-by-shard SwitchWrites denies the tables on the source
//     (stopSourceWrites) before it rewrites the shard routing rules
//     (changeWriteRoute), and until it does the only rule naming the source
//     is the Create-time target.shard -> source, which references it as a
//     to-keyspace. A SrvVSchema update landing in that window reports no
//     migration for the source. Nothing is released by that: onSrvVSchema
//     only re-checks consistency for a reported migration, and the
//     any-rules-exist gate this replaces classified the same window as
//     switched, since the source.shard rule does not exist yet. Admitting
//     to-keyspaces would close it by scanning the source of every in-flight
//     shard-by-shard migration from Create to SwitchWrites;
//     https://github.com/vitessio/vitess/issues/21076 tracks the direct
//     signal that would close it for free.
func rulesReferenceKeyspace(vs *vschemapb.SrvVSchema, keyspace string) bool {
	prefix := keyspace + "."
	quotedPrefix := sqlescape.EscapeID(keyspace) + "."
	for _, rule := range vs.GetRoutingRules().GetRules() {
		if strings.HasPrefix(rule.GetFromTable(), prefix) {
			return true
		}
		for _, toTable := range rule.GetToTables() {
			if strings.HasPrefix(toTable, prefix) || strings.HasPrefix(toTable, quotedPrefix) {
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
		// keyspaces swapped. So outside of SwitchWrites itself the keyspace
		// holding denied tables is a from-keyspace, and one referenced only
		// as a to-keyspace has nothing for the scan to find; the window
		// inside SwitchWrites is the fourth limit above.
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
	// change, and past this point it reads every shard record of the keyspace
	// from the global topo server — an unrelated routing rule must not turn
	// one SrvVSchema write into a cluster-wide shard-record read storm.
	if !rulesReferenceKeyspace(vs, kss.keyspace) {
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
	return moveTablesStatusFromShards(kss.keyspace, vs, shardInfos, kss.kew.shardRouting), nil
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
// shard records and the routing rules in the SrvVSchema.
//
// The classification below judges the whole keyspace by one denied table, or,
// for a shard-by-shard migration, by whether a denied shard has a shard routing
// rule. Both can report switching after the writes have switched: when the
// table it picks is one no workflow owns (#22416), and because a shard rule
// keyed by this keyspace is what SwitchWrites writes, not what it replaces
// (#22417). The keyspace's events are then held until the buffering's maximum
// duration. So a switching verdict is checked against writeRoutes, which
// resolves the write route of every denied table, and becomes switched when no
// shard holds (see shardHoldsWrites): every shard that denies tables has one
// whose writes are routed elsewhere, and none whose writes are routed here.
// The check only ever ends a hold: where the classification reports switched,
// it stands, so no keyspace is held for longer than the classification alone
// would hold it.
func moveTablesStatusFromShards(
	keyspace string, vs *vschemapb.SrvVSchema, shardInfos []*topo.ShardInfo, shardRouting bool,
) *MoveTablesState {
	mtState := &MoveTablesState{
		Typ:   MoveTablesNone,
		State: MoveTablesUnknown,
	}

	// Check if any shard has denied tables and if so, record one of these to
	// check where it currently points to using the (shard) routing rules. Only
	// PRIMARY denials reject writes, so the others say nothing about a switch.
	var shardsWithDeniedTables []string
	var oneDeniedTable string
	for _, si := range shardInfos {
		for _, tc := range si.TabletControls {
			if tc.TabletType != topodatapb.TabletType_PRIMARY {
				continue
			}
			if len(tc.DeniedTables) > 0 {
				oneDeniedTable = tc.DeniedTables[0]
				shardsWithDeniedTables = append(shardsWithDeniedTables, si.ShardName())
			}
		}
	}
	if len(shardsWithDeniedTables) == 0 {
		return mtState
	}

	// A primary keyspace routing rule naming this keyspace as its source
	// decides first. It is what a multi-tenant migration writes, that
	// migration is validated as exclusive with a shard-by-shard one and writes
	// no table rule, and the shard-by-shard classification below would
	// otherwise capture it: a stale shard routing rule left by a completed
	// shard-by-shard migration of this keyspace would report a multi-tenant
	// source as shard-by-shard, releasing buffering while its writes are
	// still denied, or holding it after they have switched. Writes are
	// switched once the rule points somewhere else. While it still points at
	// the keyspace itself the route has not moved, but that decides nothing
	// on its own: a self route is a no-op for routing (findRoutedKeyspace
	// returns the keyspace unchanged and FindRoutedTable goes on to the table
	// rules), and an operator can hold one by hand (ApplyKeyspaceRoutingRules)
	// on a keyspace that is also the source of an ordinary MoveTables, whose
	// SwitchWrites moves the table rules and leaves the self route alone. So a
	// self route only rules out the shard-by-shard classification; the
	// table-rule classification below still decides whether writes have
	// switched, and with no table rule for a denied table -- the multi-tenant
	// case -- reports them as not. See the limits on rulesReferenceKeyspace
	// for what a manual route costs.
	to, routed := primaryKeyspaceRoute(vs, keyspace)
	if routed && to != keyspace {
		mtState.Typ = MoveTablesRegular
		mtState.State = MoveTablesSwitched
		log.Info("getMoveTablesStatus: MoveTables writes switched by a keyspace routing rule",
			slog.String("keyspace", keyspace), slog.String("routed_to", to),
			slog.String("state", mtState.String()))
		return mtState
	}

	// Check if a shard by shard migration of this keyspace is in progress and
	// if so detect if it has been switched. Only shard routing rules naming
	// this keyspace as their source count: a rule for another keyspace, stale
	// or not, says nothing about this one, and every keyspace on every vtgate
	// sees the whole cluster's rules here. A keyspace routing rule on this
	// keyspace rules it out entirely, see above.
	isPartialTables := false
	if !routed {
		for _, rule := range vs.GetShardRoutingRules().GetRules() {
			if rule.GetFromKeyspace() == keyspace {
				isPartialTables = true
				break
			}
		}
	}

	if isPartialTables {
		srr := topotools.GetShardRoutingRulesMap(vs.GetShardRoutingRules())
		mtState.Typ = MoveTablesShardByShard
		mtState.State = MoveTablesSwitched
		for _, shard := range shardsWithDeniedTables {
			ruleKey := topotools.GetShardRoutingRuleKey(keyspace, shard)
			if _, ok := srr[ruleKey]; ok {
				mtState.State = MoveTablesSwitching
				break
			}
		}
	} else {
		// It wasn't a shard by shard migration, but since we have denied
		// tables it must be a regular MoveTables.
		mtState.Typ = MoveTablesRegular
		mtState.State = MoveTablesSwitching
		rr := topotools.GetRoutingRulesMap(vs.GetRoutingRules())
		if rr != nil {
			r, ok := rr[oneDeniedTable]
			// If a rule exists for the table and points to the target
			// keyspace, writes have been switched.
			if ok && len(r) > 0 && normalizeToTable(r[0]) != keyspace+"."+oneDeniedTable {
				mtState.State = MoveTablesSwitched
				log.Info("getMoveTablesStatus: writes have been switched for table",
					slog.String("keyspace", keyspace), slog.String("table", oneDeniedTable),
					slog.String("routed_to", r[0]))
			}
		}
	}

	var switchingShard, switchingTable string
	if mtState.State == MoveTablesSwitching {
		routes := newWriteRoutes(keyspace, routed, shardRouting, vs)
		switchingShard, switchingTable = routes.heldShard(shardInfos)
		if switchingShard == "" {
			mtState.State = MoveTablesSwitched
		}
	}
	attrs := []slog.Attr{
		slog.String("keyspace", keyspace),
		slog.String("state", mtState.String()),
		slog.String("switching_shard", switchingShard),
		slog.String("switching_table", switchingTable),
	}
	if mtState.Typ == MoveTablesShardByShard {
		log.Info("getMoveTablesStatus: declaring partial move tables", attrs...)
	} else {
		log.Info("getMoveTablesStatus: declaring regular move tables", attrs...)
	}
	return mtState
}

// writeRoutes resolves, from the routing rules in a SrvVSchema, the keyspace
// vtgate sends a primary write for one of a keyspace's denied tables to: the
// table routing rules, then the shard routing rule of the keyspace those give
// (VSchema.FindRoutedShard). Any write rule that routes the table here, under
// whatever name, keeps the hold, and so does a table rule for @primary, which
// vtgate looks up before the untyped one. An untyped rule that an @primary
// rule shadows still counts as routing writes to its to-table, which at worst
// keeps the keyspace switching, as it always has. It is only consulted when no primary keyspace
// routing rule sends the keyspace elsewhere. It covers the rule shapes the
// MoveTables workflows write, not every rule an operator can apply by hand.
// It takes the denied tables as written, while the tablet matches them
// case-insensitively and as /regexp/ patterns, so a denial of T1 or /^t1$/
// reads as a table without a rule. It doesn't follow another table's rule
// into this keyspace through a shard routing rule either (other.alias ->
// middle.t1 with middle.-80 -> this keyspace). With such hand-made denials or
// rules, buffering can end while the tablet still denies writes it receives.
// Shard routing rules count only on a vtgate that follows them
// (--enable-partial-keyspace-migration), and the keyspace's own ones not under
// a self route, which rules out a shard-by-shard migration of it.
//
// A MoveTables normally leaves no table without a rule while its writes are
// denied. Three shapes do, and are resolved without one:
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
// A denied table that some other rule names, such as a read rule, belongs to a
// workflow and counts as routed here. Any other denied table without a rule
// either belongs to no workflow -- one left by an earlier operation, or set
// with SetShardTabletControl -- or to a workflow created with
// --no-routing-rules before its reads switch, which has no rules until
// changeWriteRoute writes them. The two can't be told apart, so such a table
// is skipped only on a shard where another denied table's writes are routed
// elsewhere, and a shard that denies only such tables holds the keyspace, as
// it always has. Rules for other tablet types, such as replica and rdonly
// reads, aren't followed as write routes: they only mark the table as a
// workflow's, which counts it as routed here.
//
// Only PRIMARY denials count: they are the ones that reject writes, and vtgate
// buffers only PRIMARY requests. A denial for another tablet type neither
// holds a shard nor shows that its writes have moved.
//
// It runs under kss.mu on each SrvVSchema update classified as switching, for
// every shard and every denied table, so each table is resolved once and
// lookups don't allocate.
type writeRoutes struct {
	keyspace string
	// selfRouted is whether a primary keyspace routing rule routes the
	// keyspace to itself.
	selfRouted bool
	// tables maps each primary table rule's from-table, without an
	// @primary suffix, to its first to-table as normalizeToTable reads it.
	// An @primary rule takes precedence over the untyped one.
	tables map[string]string
	// targeted holds the first to-table, as normalizeToTable reads it, of
	// every primary table rule, untyped or @primary.
	targeted map[string]bool
	// shards maps a shard routing rule's from-keyspace and shard to its
	// to-keyspace.
	shards map[string]map[string]string
	// named holds the from-table, without a tablet type suffix, of every
	// table rule, read rules and unresolvable ones included.
	named map[string]bool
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
	// targeted is set when the table's own rule routes it elsewhere but a
	// rule for another name routes writes here.
	targeted bool
}

func newWriteRoutes(
	keyspace string, selfRouted, shardRouting bool, vs *vschemapb.SrvVSchema,
) *writeRoutes {
	tableRules := vs.GetRoutingRules().GetRules()
	r := &writeRoutes{
		keyspace:   keyspace,
		selfRouted: selfRouted,
		tables:     make(map[string]string, len(tableRules)),
		targeted:   make(map[string]bool, len(tableRules)),
		named:      make(map[string]bool, len(tableRules)),
		shards:     make(map[string]map[string]string),
		shardsInto: make(map[string]bool),
		resolved:   make(map[string]tableRoute),
	}
	primaryRules := make(map[string]bool)
	for _, rule := range tableRules {
		fromTable, tabletType, typed := strings.Cut(rule.GetFromTable(), "@")
		r.named[fromTable] = true
		toTables := rule.GetToTables()
		// A rule for another tablet type (t@replica) routes no writes.
		isPrimary := typed && tabletType == "primary"
		if len(toTables) == 0 || (typed && !isPrimary) {
			continue
		}
		toTable := normalizeToTable(toTables[0])
		r.targeted[toTable] = true
		if primaryRules[fromTable] && !isPrimary {
			continue
		}
		if isPrimary {
			primaryRules[fromTable] = true
		}
		r.tables[fromTable] = toTable
	}
	if !shardRouting {
		return r
	}
	for _, rule := range vs.GetShardRoutingRules().GetRules() {
		from := rule.GetFromKeyspace()
		// A keyspace routing rule rules out a shard-by-shard migration of
		// the keyspace, so its own shard rules are stale ones.
		if selfRouted && from == keyspace {
			continue
		}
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

// heldShard returns a shard whose denied tables may still be taking a switch's
// writes, and a table routed here if there is one, or "" if no shard holds.
func (r *writeRoutes) heldShard(shardInfos []*topo.ShardInfo) (string, string) {
	for _, si := range shardInfos {
		if held, table := r.shardHoldsWrites(si); held {
			return si.ShardName(), table
		}
	}
	return "", ""
}

// shardHoldsWrites reports whether the shard's PRIMARY denied tables may still
// be taking a switch's writes: the rules route one of them to this keyspace,
// which it also returns, or its primary denies tables and the rules route
// none of them elsewhere.
func (r *writeRoutes) shardHoldsWrites(si *topo.ShardInfo) (bool, string) {
	denied := false
	routedAway := false
	for _, tc := range si.TabletControls {
		if tc.TabletType != topodatapb.TabletType_PRIMARY {
			// Another tablet type's denial rejects no writes.
			continue
		}
		for _, table := range tc.DeniedTables {
			denied = true
			if r.targetedHere(table, si.ShardName()) {
				return true, table
			}
			keyspace, routed := r.writeKeyspace(table, si.ShardName())
			if !routed {
				continue
			}
			if keyspace == r.keyspace {
				return true, table
			}
			routedAway = true
		}
	}
	return denied && !routedAway, ""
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
	route := r.route(table)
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

// targetedHere reports whether a rule for another name of the table routes its
// writes on the shard here while the table's own rule routes them elsewhere.
func (r *writeRoutes) targetedHere(table, shard string) bool {
	if !r.route(table).targeted {
		return false
	}
	to, ok := r.shards[r.keyspace][shard]
	return !ok || to == r.keyspace
}

// route returns the table's tableRoute, resolving it once.
func (r *writeRoutes) route(table string) tableRoute {
	route, ok := r.resolved[table]
	if !ok {
		route = r.resolveTable(table)
		r.resolved[table] = route
	}
	return route
}

// resolveTable resolves the table rules for one of the keyspace's tables.
func (r *writeRoutes) resolveTable(table string) tableRoute {
	qualified := r.keyspace + "." + table
	// Any rule that routes writes here, under whatever name: the unqualified
	// rule, or, while a reverse switch runs, the forward source's qualified
	// rule, since a switch deletes its target's own qualified rule. Writes
	// for that name land here even when the table's own rule routes away.
	targeted := r.targeted[qualified]
	// The table's own qualified rule, but not the unqualified one, which can
	// belong to a same-named table of another keyspace's workflow.
	if keyspace, ok := r.ruleKeyspace(qualified); ok {
		return tableRoute{keyspace: keyspace, routed: true, targeted: targeted}
	}
	if targeted {
		return tableRoute{keyspace: r.keyspace, routed: true}
	}
	if r.selfRouted {
		return tableRoute{keyspace: r.keyspace, routed: true}
	}
	// A table some rule names belongs to a workflow, even if no rule routes
	// its writes: one created with --no-routing-rules has only read rules
	// once its reads switch. The unqualified name can be another keyspace's
	// table, which at worst keeps the keyspace switching, as it always has.
	if r.named[qualified] || r.named[table] {
		return tableRoute{keyspace: r.keyspace, routed: true}
	}
	return tableRoute{}
}

// ruleKeyspace returns the keyspace of the first to-table of the table rule
// for fromTable, and false if there is no rule or its to-table names no
// keyspace.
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

// normalizeToTable reads a rule's to-table as vtgate does
// (vindexes.buildRoutingRule): split on the dot into a keyspace and a table,
// each unescaped, so that `source`.`t1` names source.t1. Unlike vtgate, it
// accepts more dots after the first: MoveTables writes such a to-table for a
// table with a dot in its name, and its keyspace still tells whether the writes
// switched. Any other to-table vtgate can't parse is returned unchanged.
func normalizeToTable(toTable string) string {
	keyspace, table, qualified := strings.Cut(toTable, ".")
	if !qualified {
		return toTable
	}
	keyspace, err := sqlescape.UnescapeID(keyspace)
	if err != nil {
		return toTable
	}
	table, err = sqlescape.UnescapeID(table)
	if err != nil {
		return toTable
	}
	return keyspace + "." + table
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
// ShardRoutingRules or KeyspaceRoutingRules.
// In addition, the traffic switcher updates SrvVSchema when the DeniedTables attributes in a Shard
// record is modified.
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
	newState, kerr := kss.getMoveTablesStatus(vs)
	if kerr != nil {
		log.Error("onSrvVSchema: failed to get move tables status",
			slog.String("keyspace", kss.keyspace),
			slog.Any("error", kerr),
			slog.String("error_code", vterrors.Code(kerr).String()))
		return true
	}
	kss.moveTablesState = newState
	if kss.moveTablesState != nil && kss.moveTablesState.Typ != MoveTablesNone {
		// Mark the keyspace as inconsistent. ensureConsistentLocked() checks if the workflow is
		// switched, and if so, it will send an event to the buffering subscribers to indicate that
		// buffering can be stopped.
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
