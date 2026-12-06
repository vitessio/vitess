/*
Copyright 2019 The Vitess Authors.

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
	"os"
	"time"

	"github.com/spf13/pflag"

	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/vt/log"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/utils"
)

var (
	// srvTopoCacheTTL and srvTopoCacheRefresh control the behavior of
	// the caching for both watched and unwatched values.
	//
	// For entries we don't watch (like the list of Keyspaces), we refresh
	// the cached list from the topo after srv-topo-cache-refresh elapses.
	// If the fetch fails, we hold onto the cached value until
	// srv-topo-cache-ttl elapses.
	//
	// For entries we watch (like the SrvKeyspace for a given cell), if
	// setting the watch fails, we will use the last known value until
	// srv-topo-cache-ttl elapses and we only try to re-establish the watch
	// once every srv-topo-cache-refresh interval.
	srvTopoTimeout      = 5 * time.Second
	srvTopoCacheTTL     = 1 * time.Second
	srvTopoCacheRefresh = 1 * time.Second
)

func registerFlags(fs *pflag.FlagSet) {
	utils.SetFlagDurationVar(fs, &srvTopoTimeout, "srv-topo-timeout", srvTopoTimeout, "topo server timeout")
	utils.SetFlagDurationVar(fs, &srvTopoCacheTTL, "srv-topo-cache-ttl", srvTopoCacheTTL, "how long to use cached entries for topology")
	utils.SetFlagDurationVar(fs, &srvTopoCacheRefresh, "srv-topo-cache-refresh", srvTopoCacheRefresh, "how frequently to refresh the topology for cached entries")
}

func init() {
	servenv.OnParseFor("vtgate", registerFlags)
	servenv.OnParseFor("vttablet", registerFlags)
	servenv.OnParseFor("vtcombo", registerFlags)
}

const (
	queryCategory  = "query"
	cachedCategory = "cached"
	errorCategory  = "error"
)

// ResilientServer is an implementation of srvtopo.Server based
// on a topo.Server that uses a cache for two purposes:
// - limit the QPS to the underlying topo.Server
// - return the last known value of the data if there is an error
type ResilientServer struct {
	topoServer *topo.Server

	*SrvKeyspaceWatcher
	*SrvVSchemaWatcher
	*SrvKeyspaceNamesQuery

	peers *peerTopoManager
}

// NewResilientServer creates a new ResilientServer
// based on the provided topo.Server.
func NewResilientServer(ctx context.Context, base *topo.Server, counts *stats.CountersWithSingleLabel) *ResilientServer {
	if srvTopoCacheRefresh > srvTopoCacheTTL {
		log.Error("srv-topo-cache-refresh must be less than or equal to srv-topo-cache-ttl")
		os.Exit(1)
	}

	return &ResilientServer{
		topoServer:            base,
		SrvKeyspaceWatcher:    NewSrvKeyspaceWatcher(ctx, base, counts, srvTopoCacheRefresh, srvTopoCacheTTL),
		SrvVSchemaWatcher:     NewSrvVSchemaWatcher(ctx, base, counts, srvTopoCacheRefresh, srvTopoCacheTTL),
		SrvKeyspaceNamesQuery: NewSrvKeyspaceNamesQuery(base, counts, srvTopoCacheRefresh, srvTopoCacheTTL),
		peers:                 newPeerTopoManager(ctx, counts),
	}
}

// SyncExternalClusters asynchronously reconciles peer ResilientServer
// connections and live SrvVSchema watches for mounted external clusters.
func (server *ResilientServer) SyncExternalClusters(_ context.Context, clusters map[string]*topodatapb.ExternalVitessCluster, onVSchema PeerVSchemaCallback) {
	server.peers.sync(clusters, onVSchema)
}

// UpsertExternalClusters starts or updates peer ResilientServer connections
// without tearing down removed peers until PruneExternalClusters is called.
func (server *ResilientServer) UpsertExternalClusters(_ context.Context, clusters map[string]*topodatapb.ExternalVitessCluster, onVSchema PeerVSchemaCallback) {
	server.peers.upsert(clusters, onVSchema)
}

// PruneExternalClusters shuts down peer ResilientServer connections no longer
// referenced by clusters.
func (server *ResilientServer) PruneExternalClusters(_ context.Context, clusters map[string]*topodatapb.ExternalVitessCluster, onVSchema PeerVSchemaCallback) {
	server.peers.prune(clusters, onVSchema)
}

// GetSrvKeyspaceInCluster fetches SrvKeyspace for keyspace from either the
// local cluster (cluster == "") or a mounted peer ResilientServer.
func (server *ResilientServer) GetSrvKeyspaceInCluster(ctx context.Context, cluster, cell, keyspace string) (*topodatapb.SrvKeyspace, error) {
	if cluster != "" {
		return server.peers.getSrvKeyspace(ctx, cluster, cell, keyspace)
	}
	return server.GetSrvKeyspace(ctx, cell, keyspace)
}

// GetTopoServer returns the topo.Server that backs the resilient server.
func (server *ResilientServer) GetTopoServer() (*topo.Server, error) {
	return server.topoServer, nil
}
