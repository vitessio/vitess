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
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/vt/discovery"
	"vitess.io/vitess/go/vt/log"
	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/srvtopo"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/queryservice"
)

const (
	peerGatewayDialTimeout = 5 * time.Second
	peerGatewayRetryMin    = 1 * time.Second
	peerGatewayRetryMax    = 15 * time.Second
)

var peerGatewayLog = log.NewPrefixedLogger("vtgate/peer")

// PeerHealthCheckFactory constructs a discovery.HealthCheck for an external
// peer cluster when in-process simulation or testing replaces gRPC dialing.
type PeerHealthCheckFactory func(ctx context.Context, peerName string, peerTS *topo.Server, peerCell string, cells []string, keyspaces []string) discovery.HealthCheck

// SetPeerHealthCheckFactory installs an optional HealthCheck factory for
// external peer gateways connected via UpsertExternalClusters.
func (gw *TabletGateway) SetPeerHealthCheckFactory(fn PeerHealthCheckFactory) {
	gw.peersMu.Lock()
	defer gw.peersMu.Unlock()
	gw.peerHCFactory = fn
}

// peerGateway manages the asynchronous connection, HealthCheck, and
// KeyspaceEventWatcher for a mounted external Vitess cluster.
type peerGateway struct {
	// name is the registered peer cluster name.
	name string

	// config is the TopoConfig used to connect to the peer cluster.
	config *topodatapb.TopoConfig

	// keyspaces restricts which peer keyspaces this gateway watches.
	keyspaces []string

	// cancel stops the background connect loop, HealthCheck, and KeyspaceEventWatcher.
	cancel context.CancelFunc

	// mu protects ts, hc, kev, localCell, and closed.
	mu sync.RWMutex

	// ts is the open topo.Server once connected.
	ts *topo.Server

	// hc watches and maintains gRPC healthcheck streams to peer tablets.
	hc discovery.HealthCheck

	// kev tracks shard availability and serving state on the peer cluster so
	// vtgate buffering works identically for peer-routed writes.
	kev *discovery.KeyspaceEventWatcher

	// localCell is the preferred cell on the peer cluster.
	localCell string

	// closed prevents late connectLoop completion after shutdown.
	closed bool
}

func (p *peerGateway) snapshot() (hc discovery.HealthCheck, kev *discovery.KeyspaceEventWatcher, localCell string, ok bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed || p.hc == nil {
		return nil, nil, "", false
	}
	return p.hc, p.kev, p.localCell, true
}

func (p *peerGateway) shutdown() {
	if p == nil {
		return
	}
	if p.cancel != nil {
		p.cancel()
	}
	p.mu.Lock()
	p.closed = true
	hc := p.hc
	ts := p.ts
	p.hc = nil
	p.kev = nil
	p.mu.Unlock()

	if hc != nil {
		_ = hc.Close()
	}
	if ts != nil {
		time.AfterFunc(2*time.Second, ts.Close)
	}
}

func selectPeerGatewayCell(preferred string, peerCells []string) string {
	if len(peerCells) == 0 {
		return preferred
	}
	if slices.Contains(peerCells, preferred) {
		return preferred
	}
	return peerCells[0]
}

func subsetOf(sub, super []string) bool {
	for _, s := range sub {
		if !slices.Contains(super, s) {
			return false
		}
	}
	return true
}

// UpsertExternalClusters asynchronously starts or updates peer gateways for
// desired clusters without blocking the caller or tearing down removed peers
// (call PruneExternalClusters AFTER publishing the updated VSchema).
func (gw *TabletGateway) UpsertExternalClusters(clusters map[string]*topodatapb.ExternalVitessCluster, watchedKeyspaces map[string][]string) {
	if gw == nil {
		return
	}

	parentCtx := gw.ctx
	if parentCtx == nil {
		parentCtx = context.Background()
	}

	gw.peersMu.Lock()
	if gw.peers == nil {
		gw.peers = make(map[string]*peerGateway)
	}
	for name, vc := range clusters {
		if vc == nil || vc.TopoConfig == nil {
			continue
		}
		ks := slices.Clone(watchedKeyspaces[name])
		slices.Sort(ks)

		var existing *peerGateway
		if cur, exists := gw.peers[name]; exists {
			sameConfig := proto.Equal(cur.config, vc.TopoConfig)
			coversKeyspaces := len(cur.keyspaces) == 0 || subsetOf(ks, cur.keyspaces)
			if sameConfig && coversKeyspaces {
				continue
			}
			// Keep existing serving while the replacement connects so live
			// traffic on already-watched keyspaces does not fail mid-expansion.
			existing = cur
		}

		peerCtx, cancel := context.WithCancel(parentCtx)
		peer := &peerGateway{
			name:      name,
			config:    vc.TopoConfig.CloneVT(),
			keyspaces: ks,
			cancel:    cancel,
		}
		if existing == nil {
			gw.peers[name] = peer
		}
		go gw.connectPeerLoop(peerCtx, peer, existing)
	}
	gw.peersMu.Unlock()
}

// PruneExternalClusters shuts down peer gateways that are no longer referenced
// by desired. Call after publishing the new VSchema so in-flight queries never
// observe a torn-down peer while still planned against it.
func (gw *TabletGateway) PruneExternalClusters(desired map[string]*topodatapb.ExternalVitessCluster) {
	if gw == nil {
		return
	}

	var removed []*peerGateway

	gw.peersMu.Lock()
	for name, existing := range gw.peers {
		vc, keep := desired[name]
		if !keep || vc == nil || vc.TopoConfig == nil {
			delete(gw.peers, name)
			removed = append(removed, existing)
		}
	}
	gw.peersMu.Unlock()

	for _, peer := range removed {
		peer.shutdown()
		peerGatewayLog.Info("disconnected external cluster gateway",
			slog.String("cluster", peer.name),
		)
	}
}

func (gw *TabletGateway) connectPeerLoop(ctx context.Context, peer *peerGateway, replacing *peerGateway) {
	backoff := peerGatewayRetryMin
	for {
		if ctx.Err() != nil {
			return
		}

		dialCtx, cancel := context.WithTimeout(ctx, peerGatewayDialTimeout)
		peerTS, err := topo.OpenServerWithTopoConfig(peer.config)
		if err != nil {
			cancel()
			peerGatewayLog.Warn("failed to open external cluster topo",
				slog.String("cluster", peer.name),
				slog.Duration("retry_in", backoff),
				slog.Any("error", err),
			)
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			backoff = min(backoff*2, peerGatewayRetryMax)
			continue
		}

		cells := slices.Clone(peer.config.Cells)
		if len(cells) == 0 {
			known, kErr := peerTS.GetKnownCells(dialCtx)
			if kErr != nil {
				cancel()
				peerTS.Close()
				peerGatewayLog.Warn("failed to get known cells for external cluster",
					slog.String("cluster", peer.name),
					slog.Duration("retry_in", backoff),
					slog.Any("error", kErr),
				)
				select {
				case <-ctx.Done():
					return
				case <-time.After(backoff):
				}
				backoff = min(backoff*2, peerGatewayRetryMax)
				continue
			}
			cells = known
		}
		cancel()

		if len(cells) == 0 {
			peerTS.Close()
			peerGatewayLog.Warn("external cluster has no cells",
				slog.String("cluster", peer.name),
				slog.Duration("retry_in", backoff),
			)
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			backoff = min(backoff*2, peerGatewayRetryMax)
			continue
		}

		peerCell := selectPeerGatewayCell(gw.localCell, cells)
		var filter discovery.TabletFilter
		if len(peer.keyspaces) > 0 {
			filter = discovery.NewFilterByKeyspace(peer.keyspaces)
		}
		gw.peersMu.RLock()
		hcFactory := gw.peerHCFactory
		gw.peersMu.RUnlock()
		var hc discovery.HealthCheck
		if hcFactory != nil {
			hc = hcFactory(ctx, peer.name, peerTS, peerCell, cells, peer.keyspaces)
		} else {
			hc = discovery.NewHealthCheck(
				ctx,
				healthCheckRetryDelay,
				healthCheckTimeout,
				peerTS,
				peerCell,
				strings.Join(cells, ","),
				filter,
			)
		}

		var kev *discovery.KeyspaceEventWatcher
		if gw.buffer != nil {
			peerCounts := stats.NewCountersWithSingleLabel("", "peer srvtopo counts", "type")
			peerSrv := srvtopo.NewResilientServer(ctx, peerTS, peerCounts)
			kev = discovery.NewKeyspaceEventWatcher(ctx, peerSrv, hc, peerCell)
			ksChan := kev.Subscribe()
			go func(peerName string, k *discovery.KeyspaceEventWatcher, ch chan *discovery.KeyspaceEvent) {
				defer k.Unsubscribe(ch)
				for {
					select {
					case <-ctx.Done():
						return
					case ev, ok := <-ch:
						if !ok || ev == nil {
							return
						}
						gw.buffer.HandleKeyspaceEventInCluster(peerName, ev)
					}
				}
			}(peer.name, kev, ksChan)
		}

		peer.mu.Lock()
		if peer.closed || ctx.Err() != nil {
			peer.mu.Unlock()
			_ = hc.Close()
			peerTS.Close()
			return
		}
		peer.ts = peerTS
		peer.hc = hc
		peer.kev = kev
		peer.localCell = peerCell
		peer.mu.Unlock()

		if replacing != nil {
			var toShutdown *peerGateway
			gw.peersMu.Lock()
			if gw.peers[peer.name] == replacing {
				gw.peers[peer.name] = peer
				toShutdown = replacing
			} else {
				// Peer was pruned or superseded while we were connecting.
				toShutdown = peer
			}
			gw.peersMu.Unlock()
			if toShutdown != nil {
				toShutdown.shutdown()
			}
			if toShutdown == peer {
				return
			}
		}

		peerGatewayLog.Info("connected external cluster gateway",
			slog.String("cluster", peer.name),
			slog.String("cell", peerCell),
			slog.Any("cells", cells),
			slog.Any("keyspaces", peer.keyspaces),
		)
		return
	}
}

// RegisterPeerHealthCheck attaches a pre-constructed HealthCheck and optional
// KeyspaceEventWatcher as an external peer gateway. Intended for unit tests.
func (gw *TabletGateway) RegisterPeerHealthCheck(name, peerCell string, hc discovery.HealthCheck, kev *discovery.KeyspaceEventWatcher) {
	gw.peersMu.Lock()
	defer gw.peersMu.Unlock()
	if gw.peers == nil {
		gw.peers = make(map[string]*peerGateway)
	}
	gw.peers[name] = &peerGateway{
		name:      name,
		hc:        hc,
		kev:       kev,
		localCell: peerCell,
	}
}

func (gw *TabletGateway) closePeers() {
	gw.peersMu.Lock()
	peers := make([]*peerGateway, 0, len(gw.peers))
	for name, peer := range gw.peers {
		peers = append(peers, peer)
		delete(gw.peers, name)
	}
	gw.peersMu.Unlock()

	for _, peer := range peers {
		peer.shutdown()
	}
}

// resolveTarget resolves target to the HealthCheck, KeyspaceEventWatcher,
// wire-level querypb.Target (with ExternalCluster cleared), and preferred cell.
func (gw *TabletGateway) resolveTarget(target *querypb.Target) (discovery.HealthCheck, *discovery.KeyspaceEventWatcher, *querypb.Target, string, bool, error) {
	if target == nil || target.ExternalCluster == "" {
		return gw.hc, gw.kev, target, gw.localCell, false, nil
	}

	gw.peersMu.RLock()
	peer, ok := gw.peers[target.ExternalCluster]
	gw.peersMu.RUnlock()
	if !ok {
		return nil, nil, nil, "", true, vterrors.Errorf(vtrpcpb.Code_UNAVAILABLE, "external cluster %q is not registered", target.ExternalCluster)
	}

	hc, kev, peerCell, ready := peer.snapshot()
	if !ready {
		return nil, nil, nil, "", true, vterrors.Errorf(vtrpcpb.Code_UNAVAILABLE, "external cluster %q is connecting", target.ExternalCluster)
	}

	wireTarget := target.CloneVT()
	wireTarget.ExternalCluster = ""
	return hc, kev, wireTarget, peerCell, true, nil
}

// withClearedExternalCluster strips ExternalCluster from target on every
// QueryService RPC so peer tablets receive clean native targets.
func (gw *TabletGateway) withClearedExternalCluster() queryservice.WrapperFunc {
	return func(ctx context.Context, target *querypb.Target, conn queryservice.QueryService,
		_ string, _ queryservice.WrapOpts, inner func(context.Context, *querypb.Target, queryservice.QueryService) (bool, error),
	) error {
		wireTarget := target
		if target != nil && target.ExternalCluster != "" {
			wireTarget = target.CloneVT()
			wireTarget.ExternalCluster = ""
		}
		_, err := inner(ctx, wireTarget, conn)
		return NewShardError(err, target)
	}
}

// NotifyKeyspaceRouteSwitched drains any buffered shards for (cluster, keyspace).
func (gw *TabletGateway) NotifyKeyspaceRouteSwitched(cluster, keyspace string) {
	if gw == nil || gw.buffer == nil {
		return
	}
	gw.buffer.NotifyKeyspaceRouteSwitched(cluster, keyspace)
}
