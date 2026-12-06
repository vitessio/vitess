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

package srvtopo

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/vt/log"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
	"vitess.io/vitess/go/vt/topo"
)

const (
	peerTopoDialTimeout = 5 * time.Second
	peerTopoRetryMin    = 1 * time.Second
	peerTopoRetryMax    = 15 * time.Second
)

var peerTopoLog = log.NewPrefixedLogger("srvtopo/peer")

// PeerVSchemaCallback is invoked whenever a connected peer cluster publishes a
// new SrvVSchema (or nil when the peer is removed).
type PeerVSchemaCallback func(cluster string, vs *vschemapb.SrvVSchema)

// ExternalClusterServer is optionally implemented by a srvtopo.Server that
// connects asynchronously to peer Vitess clusters and serves their SrvKeyspace
// and live SrvVSchema.
type ExternalClusterServer interface {
	SyncExternalClusters(ctx context.Context, clusters map[string]*topodatapb.ExternalVitessCluster, onVSchema PeerVSchemaCallback)
	UpsertExternalClusters(ctx context.Context, clusters map[string]*topodatapb.ExternalVitessCluster, onVSchema PeerVSchemaCallback)
	PruneExternalClusters(ctx context.Context, clusters map[string]*topodatapb.ExternalVitessCluster, onVSchema PeerVSchemaCallback)
	GetSrvKeyspaceInCluster(ctx context.Context, cluster, cell, keyspace string) (*topodatapb.SrvKeyspace, error)
}

// peerTopo holds the asynchronous lifecycle and active serving-topo client for
// a single external peer Vitess cluster.
type peerTopo struct {
	// name is the registered peer cluster name.
	name string

	// config is the TopoConfig this peer manages.
	config *topodatapb.TopoConfig

	// cancel stops the background connect loop and SrvVSchema watch.
	cancel context.CancelFunc

	// mu protects ts, srv, cells, and closed.
	mu sync.RWMutex

	// ts is the open topo.Server once connected.
	ts *topo.Server

	// srv is the ResilientServer backed by ts once connected.
	srv *ResilientServer

	// cells is the ordered list of peer cells once connected.
	cells []string

	// closed marks the peer shut down so connectLoop exits cleanly.
	closed bool
}

func (p *peerTopo) snapshot() (srv *ResilientServer, cells []string, ok bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed || p.srv == nil {
		return nil, nil, false
	}
	return p.srv, p.cells, true
}

func (p *peerTopo) shutdown() {
	p.cancel()
	p.mu.Lock()
	p.closed = true
	p.srv = nil
	p.mu.Unlock()
}

// peerTopoManager manages dynamic ResilientServer instances for mounted peer
// Vitess clusters without blocking SrvVSchema watch callbacks.
type peerTopoManager struct {
	// ctx is the parent context for peer goroutines.
	ctx context.Context

	// counts is the stats counter shared with peer ResilientServers.
	counts *stats.CountersWithSingleLabel

	// mu protects peers.
	mu sync.RWMutex

	// peers maps peer cluster name to its active peerTopo.
	peers map[string]*peerTopo
}

func newPeerTopoManager(ctx context.Context, counts *stats.CountersWithSingleLabel) *peerTopoManager {
	if ctx == nil {
		ctx = context.Background()
	}
	return &peerTopoManager{
		ctx:    ctx,
		counts: counts,
		peers:  make(map[string]*peerTopo),
	}
}

// selectPeerCell chooses the best cell on a peer cluster for a caller in
// preferredCell.
func selectPeerCell(preferredCell string, peerCells []string) string {
	if len(peerCells) == 0 {
		return preferredCell
	}
	if slices.Contains(peerCells, preferredCell) {
		return preferredCell
	}
	return peerCells[0]
}

// sync reconciles peer topology managers asynchronously against desired.
// It never performs network I/O under m.mu or inside the caller's goroutine.
func (m *peerTopoManager) sync(desired map[string]*topodatapb.ExternalVitessCluster, onVSchema PeerVSchemaCallback) {
	m.upsert(desired, onVSchema)
	m.prune(desired, onVSchema)
}

// upsert starts or hot-swaps peer connections for desired without pruning
// removed peers yet (call prune AFTER publishing the updated VSchema).
func (m *peerTopoManager) upsert(desired map[string]*topodatapb.ExternalVitessCluster, onVSchema PeerVSchemaCallback) {
	if m == nil {
		return
	}

	m.mu.Lock()
	for name, vc := range desired {
		if vc == nil || vc.TopoConfig == nil {
			continue
		}
		var replacing *peerTopo
		if existing, exists := m.peers[name]; exists {
			if proto.Equal(existing.config, vc.TopoConfig) {
				continue
			}
			// Keep existing serving while the replacement connects.
			replacing = existing
		}
		peerCtx, cancel := context.WithCancel(m.ctx)
		peer := &peerTopo{
			name:   name,
			config: vc.TopoConfig.CloneVT(),
			cancel: cancel,
		}
		if replacing == nil {
			m.peers[name] = peer
		}
		go m.connectLoop(peerCtx, peer, replacing, onVSchema)
	}
	m.mu.Unlock()
}

// prune shuts down peer topology managers no longer present in desired.
func (m *peerTopoManager) prune(desired map[string]*topodatapb.ExternalVitessCluster, onVSchema PeerVSchemaCallback) {
	if m == nil {
		return
	}

	var removed []string
	var toShutdown []*peerTopo

	m.mu.Lock()
	for name, existing := range m.peers {
		vc, keep := desired[name]
		if !keep || vc == nil || vc.TopoConfig == nil {
			delete(m.peers, name)
			toShutdown = append(toShutdown, existing)
			removed = append(removed, name)
		}
	}
	m.mu.Unlock()

	for _, p := range toShutdown {
		p.shutdown()
	}
	if onVSchema != nil {
		for _, name := range removed {
			onVSchema(name, nil)
		}
	}
}

func (m *peerTopoManager) isCurrentPeer(peer *peerTopo) bool {
	m.mu.RLock()
	cur := m.peers[peer.name]
	m.mu.RUnlock()
	return cur == peer
}

func (m *peerTopoManager) connectLoop(ctx context.Context, peer *peerTopo, replacing *peerTopo, onVSchema PeerVSchemaCallback) {
	backoff := peerTopoRetryMin
	for {
		if ctx.Err() != nil {
			return
		}

		peerTS, cells, err := openPeerTopoWithTimeout(ctx, peer.config)
		if err != nil {
			peerTopoLog.Warn("failed to connect to external cluster",
				slog.String("cluster", peer.name),
				slog.Duration("retry_in", backoff),
				slog.Any("error", err),
			)
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			backoff = min(backoff*2, peerTopoRetryMax)
			continue
		}

		peerSrv := NewResilientServer(ctx, peerTS, m.counts)

		peer.mu.Lock()
		if peer.closed || ctx.Err() != nil {
			peer.mu.Unlock()
			peerTS.Close()
			return
		}
		peer.ts = peerTS
		peer.srv = peerSrv
		peer.cells = cells
		peer.mu.Unlock()

		if replacing != nil {
			var toShutdown *peerTopo
			m.mu.Lock()
			if m.peers[peer.name] == replacing {
				m.peers[peer.name] = peer
				toShutdown = replacing
			} else {
				toShutdown = peer
			}
			m.mu.Unlock()
			if toShutdown != nil {
				toShutdown.shutdown()
			}
			if toShutdown == peer {
				peerTS.Close()
				return
			}
		}

		peerTopoLog.Info("connected to external cluster",
			slog.String("cluster", peer.name),
			slog.Any("cells", cells),
		)

		if onVSchema != nil && len(cells) > 0 {
			watchCell := cells[0]
			peerSrv.WatchSrvVSchema(ctx, watchCell, func(v *vschemapb.SrvVSchema, wErr error) bool {
				if ctx.Err() != nil || !m.isCurrentPeer(peer) {
					return false
				}
				if wErr == nil && v != nil {
					onVSchema(peer.name, v)
				} else if topo.IsErrType(wErr, topo.NoNode) {
					onVSchema(peer.name, nil)
				}
				return true
			})
		}

		<-ctx.Done()
		// Give in-flight callers a brief grace period before closing underlying etcd conn.
		time.AfterFunc(2*time.Second, peerTS.Close)
		return
	}
}

func openPeerTopoWithTimeout(ctx context.Context, cfg *topodatapb.TopoConfig) (*topo.Server, []string, error) {
	dialCtx, cancel := context.WithTimeout(ctx, peerTopoDialTimeout)
	defer cancel()

	peerTS, err := topo.OpenServerWithTopoConfig(cfg)
	if err != nil {
		return nil, nil, err
	}

	cells := slices.Clone(cfg.Cells)
	if len(cells) == 0 {
		known, err := peerTS.GetKnownCells(dialCtx)
		if err != nil {
			peerTS.Close()
			return nil, nil, fmt.Errorf("GetKnownCells: %w", err)
		}
		cells = known
	}
	if len(cells) == 0 {
		peerTS.Close()
		return nil, nil, errors.New("peer cluster has no cells")
	}
	return peerTS, cells, nil
}

func (m *peerTopoManager) getSrvKeyspace(ctx context.Context, cluster, cell, keyspace string) (*topodatapb.SrvKeyspace, error) {
	if m == nil {
		return nil, topo.NewError(topo.NoNode, keyspace)
	}
	m.mu.RLock()
	peer, ok := m.peers[cluster]
	m.mu.RUnlock()
	if !ok {
		return nil, topo.NewError(topo.NoNode, fmt.Sprintf("external cluster %q not registered", cluster))
	}
	srv, cells, ready := peer.snapshot()
	if !ready {
		return nil, topo.NewError(topo.NoNode, fmt.Sprintf("external cluster %q not yet connected", cluster))
	}
	return srv.GetSrvKeyspace(ctx, selectPeerCell(cell, cells), keyspace)
}
