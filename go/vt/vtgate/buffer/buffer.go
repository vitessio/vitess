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

// Package buffer provides a buffer for PRIMARY traffic during failovers.
//
// Instead of returning an error to the application (when the vttablet primary
// becomes unavailable), the buffer will automatically retry buffered requests
// after the end of the failover was detected.
//
// Buffering (stalling) requests will increase the number of requests in flight
// within vtgate and at upstream layers. Therefore, it is important to limit
// the size of the buffer and the buffering duration (window) per request.
// See the file flags.go for the available configuration and its defaults.
package buffer

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"

	"golang.org/x/sync/semaphore"

	"vitess.io/vitess/go/vt/discovery"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/vterrors"

	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

var (
	ShardMissingError    = vterrors.New(vtrpcpb.Code_UNAVAILABLE, "destination shard is missing after a resharding operation")
	bufferFullError      = vterrors.New(vtrpcpb.Code_UNAVAILABLE, "primary buffer is full")
	entryEvictedError    = vterrors.New(vtrpcpb.Code_UNAVAILABLE, "buffer full: request evicted for newer request")
	contextCanceledError = vterrors.New(vtrpcpb.Code_UNAVAILABLE, "context was canceled before failover finished")
)

// bufferMode specifies how the buffer is configured for a given shard.
type bufferMode int

const (
	// bufferModeDisabled will let all requests pass through and do nothing.
	bufferModeDisabled bufferMode = iota
	// bufferModeEnabled means all requests should be buffered.
	bufferModeEnabled
	// bufferModeDryRun will track the failover, but not actually buffer requests.
	bufferModeDryRun
)

// RetryDoneFunc will be returned for each buffered request and must be called
// after the buffered request was retried.
// Without this signal, the buffer would not know how many buffered requests are
// currently retried.
type RetryDoneFunc context.CancelFunc

const (
	ClusterEventReshardingInProgress = "current keyspace is being resharded"
	ClusterEventReparentInProgress   = "primary is not serving, there may be a reparent operation in progress"
	ClusterEventMoveTables           = "disallowed due to rule"
)

var ClusterEvents []string

func init() {
	ClusterEvents = []string{
		ClusterEventReshardingInProgress,
		ClusterEventReparentInProgress,
		ClusterEventMoveTables,
	}
}

// CausedByFailover returns true if "err" was supposedly caused by a failover.
// To simplify things, we've merged the detection for different MySQL flavors
// in one function. Supported flavors: MariaDB, MySQL
func CausedByFailover(err error) bool {
	log.V(2).Info("Checking error if it is caused by a failover",
		slog.String("error_type", fmt.Sprintf("%T", err)),
		slog.Any("error", err),
		slog.String("error_code", vterrors.Code(err).String()))
	reason, isFailover := isFailoverError(err)
	if isFailover {
		log.Info("CausedByFailover signalling failover", slog.String("reason", reason))
	}
	return isFailover
}

// isErrorDueToReparenting is a stronger check than CausedByFailover, meant to return
// if the failure is caused because of a reparent.
func isErrorDueToReparenting(err error) bool {
	if vterrors.Code(err) != vtrpcpb.Code_CLUSTER_EVENT {
		return false
	}
	if strings.Contains(err.Error(), ClusterEventReshardingInProgress) {
		return false
	}
	return true
}

// for debugging purposes
func getReason(err error) string {
	for _, ce := range ClusterEvents {
		if strings.Contains(err.Error(), ce) {
			return ce
		}
	}
	return ""
}

// isFailoverError looks at the error returned by the sql query execution to check if there is a cluster event
// (caused by resharding or reparenting) or a denied tables error seen during switch writes in MoveTables
func isFailoverError(err error) (string, bool) {
	var reason string
	var isFailover bool
	switch vterrors.Code(err) {
	case vtrpcpb.Code_CLUSTER_EVENT:
		isFailover = true
	case vtrpcpb.Code_FAILED_PRECONDITION:
		if strings.Contains(err.Error(), ClusterEventMoveTables) {
			isFailover = true
		}
	}
	if isFailover {
		reason = getReason(err)
	}
	return reason, isFailover
}

// Buffer is used to track ongoing PRIMARY tablet failovers and buffer
// requests while the PRIMARY tablet is unavailable.
// Once the new PRIMARY starts accepting requests, buffering stops and requests
// queued so far will be automatically retried.
//
// There should be exactly one instance of this buffer. For each failover, an
// instance of "ShardBuffer" will be created.
type Buffer struct {
	// Immutable configuration fields.
	config *Config

	// bufferSizeSema limits how many requests can be buffered
	// ("-buffer-size") and is shared by all shardBuffer instances.
	bufferSizeSema *semaphore.Weighted
	bufferSize     int

	// buffers holds a shardBuffer object per shard, even if no failover is in
	// progress. Uses sync.Map for lock-free reads on the hot path (every query)
	// since writes only occur once per shard at startup.
	// Key: string ("<keyspace>/<shard>"), Value: *shardBuffer
	buffers sync.Map
	// createMu serializes the creation of shardBuffer objects. Creating one
	// initializes the stats of its shard, which must happen only once per shard.
	createMu sync.Mutex

	// stopped is true after Shutdown() was run.
	stopped atomic.Bool
}

// New creates a new Buffer object.
func New(cfg *Config) *Buffer {
	return &Buffer{
		config:         cfg,
		bufferSizeSema: semaphore.NewWeighted(int64(cfg.Size)),
		bufferSize:     cfg.Size,
	}
}

func (b *Buffer) GetConfig() *Config {
	return b.config
}

// WaitForFailoverEnd blocks until a pending buffering due to a failover for
// keyspace/shard is over.
// If there is no ongoing failover, "err" is checked. If it's caused by a
// failover, buffering may be started.
// It returns an error if buffering failed (e.g. buffer full).
// If it does not return an error, it may return a RetryDoneFunc which must be
// called after the request was retried.
func (b *Buffer) WaitForFailoverEnd(ctx context.Context, keyspace, shard string, kev *discovery.KeyspaceEventWatcher, err error) (RetryDoneFunc, error) {
	return b.WaitForFailoverEndInCluster(ctx, "", keyspace, shard, kev, err)
}

// WaitForFailoverEndInCluster buffers requests for (cluster, keyspace, shard)
// using the cluster's own KeyspaceEventWatcher so buffering works identically
// for local shards and mounted peer-cluster shards.
func (b *Buffer) WaitForFailoverEndInCluster(ctx context.Context, cluster, keyspace, shard string, kev *discovery.KeyspaceEventWatcher, err error) (RetryDoneFunc, error) {
	// If an err is given, it must be related to a failover.
	// We never buffer requests with other errors.
	if err != nil && !CausedByFailover(err) {
		return nil, nil
	}

	sb := b.getOrCreateBufferInCluster(cluster, keyspace, shard)
	if sb == nil {
		// Buffer is shut down. Ignore all calls.
		requestsSkipped.Add([]string{bufferStatsKeyspace(cluster, keyspace), shard, skippedShutdown}, 1)
		return nil, nil
	}
	if sb.disabled() {
		requestsSkipped.Add([]string{bufferStatsKeyspace(cluster, keyspace), shard, skippedDisabled}, 1)
		return nil, nil
	}
	return sb.waitForFailoverEnd(ctx, keyspace, shard, kev, err)
}

func (b *Buffer) HandleKeyspaceEvent(ksevent *discovery.KeyspaceEvent) {
	b.HandleKeyspaceEventInCluster("", ksevent)
}

// HandleKeyspaceEventInCluster delivers a KeyspaceEvent from either the local
// cluster (cluster == "") or a peer cluster's KeyspaceEventWatcher.
func (b *Buffer) HandleKeyspaceEventInCluster(cluster string, ksevent *discovery.KeyspaceEvent) {
	log.Info("Keyspace Event received",
		slog.String("keyspace", ksevent.Keyspace),
		slog.String("cluster", cluster),
	)
	for _, shard := range ksevent.Shards {
		sb := b.getOrCreateBufferInCluster(cluster, shard.Target.Keyspace, shard.Target.Shard)
		if sb != nil {
			sb.recordKeyspaceEvent(shard.Tablet, shard.Serving, ksevent)
		}
	}
}

// NotifyKeyspaceRouteSwitched drains any active shard buffers for
// (cluster, keyspace) after a primary KeyspaceRoutingRule redirects traffic
// elsewhere. Safe for concurrent calls without data races.
func (b *Buffer) NotifyKeyspaceRouteSwitched(cluster, keyspace string) {
	if b == nil || b.stopped.Load() || keyspace == "" {
		return
	}
	b.buffers.Range(func(_, value any) bool {
		sb := value.(*shardBuffer)
		if sb.cluster == cluster && sb.keyspace == keyspace {
			sb.notifyMoveTablesSwitched()
		}
		return true
	})
}

func bufferMapKey(cluster, keyspace, shard string) string {
	if cluster == "" {
		return topoproto.KeyspaceShardString(keyspace, shard)
	}
	return cluster + "/" + topoproto.KeyspaceShardString(keyspace, shard)
}

func bufferStatsKeyspace(cluster, keyspace string) string {
	if cluster == "" {
		return keyspace
	}
	return cluster + "/" + keyspace
}

// getOrCreateBuffer returns the ShardBuffer for the local cluster's keyspace and shard.
func (b *Buffer) getOrCreateBuffer(keyspace, shard string) *shardBuffer {
	return b.getOrCreateBufferInCluster("", keyspace, shard)
}

// getOrCreateBufferInCluster returns the ShardBuffer for (cluster, keyspace, shard).
// It returns nil if Buffer is shut down and all calls should be ignored.
func (b *Buffer) getOrCreateBufferInCluster(cluster, keyspace, shard string) *shardBuffer {
	if b.stopped.Load() {
		return nil
	}

	key := bufferMapKey(cluster, keyspace, shard)

	if v, ok := b.buffers.Load(key); ok {
		return v.(*shardBuffer)
	}

	return b.createBufferInCluster(cluster, keyspace, shard)
}

func (b *Buffer) createBuffer(keyspace, shard string) *shardBuffer {
	return b.createBufferInCluster("", keyspace, shard)
}

// createBufferInCluster creates the ShardBuffer for (cluster, keyspace, shard) after
// getOrCreateBufferInCluster() did not find it. It returns nil if Buffer is shut down.
func (b *Buffer) createBufferInCluster(cluster, keyspace, shard string) *shardBuffer {
	key := bufferMapKey(cluster, keyspace, shard)

	// Look the buffer up again under createMu because a concurrent caller could
	// have created it in the meantime. Creating a second shardBuffer would reset
	// the stats of the shard.
	b.createMu.Lock()
	if v, ok := b.buffers.Load(key); ok {
		b.createMu.Unlock()
		return v.(*shardBuffer)
	}
	sb := newShardBufferHealthCheck(b, b.config.bufferingMode(keyspace, shard), cluster, keyspace, shard)
	b.buffers.Store(key, sb)
	b.createMu.Unlock()

	// Shutdown may have completed its Range between the stopped check in
	// getOrCreateBufferInCluster() and the Store, so this buffer would never be visited.
	// Clean it up.
	if b.stopped.Load() {
		if actual, ok := b.buffers.LoadAndDelete(key); ok && actual == sb {
			sb.shutdown()
			sb.waitForShutdown()
		}
		return nil
	}

	return sb
}

// Shutdown blocks until all pending ShardBuffer objects are shut down.
// In particular, it guarantees that all launched Go routines are stopped after
// it returns.
func (b *Buffer) Shutdown() {
	b.shutdown()
	b.waitForShutdown()
}

func (b *Buffer) shutdown() {
	b.stopped.Store(true)
	b.buffers.Range(func(_, value any) bool {
		value.(*shardBuffer).shutdown()
		return true
	})
}

func (b *Buffer) waitForShutdown() {
	b.buffers.Range(func(_, value any) bool {
		value.(*shardBuffer).waitForShutdown()
		return true
	})
}
