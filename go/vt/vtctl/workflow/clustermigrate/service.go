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

// Package clustermigrate implements cross-cluster keyspace migrations between
// independent Vitess topologies (for example, local topo to federated topo)
// with MoveTables-grade traffic switching, durable crash-recovery journals,
// dual-topology locking, and vtgate query buffering.
package clustermigrate

import (
	"context"
	"strings"
	"time"

	"golang.org/x/sync/errgroup"

	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/logutil"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vttablet/tmclient"
)

const (
	// defaultTimeout matches workflow.DefaultTimeout for switch catch-up and locks.
	defaultTimeout = 30 * time.Second

	// shardTabletRefreshTimeout bounds RefreshTabletsByShard RPCs per shard.
	shardTabletRefreshTimeout = 30 * time.Second

	// lockTablesCycles matches MoveTables' 2-cycle drain to catch in-flight
	// writes that raced past QueryRules on pooled connections.
	lockTablesCycles = 2

	// lockTablesDelay is the pause between LOCK TABLES READ drain cycles.
	lockTablesDelay = 100 * time.Millisecond

	// drainTimeout bounds each LOCK TABLES READ cycle so an idle open
	// transaction fails fast instead of hanging with writes denied.
	drainTimeout = 10 * time.Second

	// defaultMaxLag is the default max VReplication lag allowed before switching.
	defaultMaxLag = 30 * time.Second

	frozenMessage                  = "FROZEN"
	reverseSuffix                  = "_reverse"
	replicaTabletSuffix            = "@replica"
	rdonlyTabletSuffix             = "@rdonly"
	createDDLAsCopy                = "copy"
	createDDLAsCopyDropForeignKeys = "copy:drop_foreign_keys"
	sqlDeleteWorkflow              = "delete from _vt.vreplication where db_name = %s and workflow = %s"
)

// Direction specifies whether traffic is being switched forward (source to
// target) or backward (target to source).
type Direction int

const (
	// DirectionForward switches traffic from the source cluster to the target cluster.
	DirectionForward Direction = iota

	// DirectionBackward reverses traffic from the target cluster back to the source cluster.
	DirectionBackward
)

// Clock abstracts wall-clock reads and sleeps so deterministic simulation
// harnesses can advance time without real wall-clock waits.
type Clock interface {
	Now() time.Time
	Sleep(ctx context.Context, d time.Duration) error
}

// StreamCreator creates initial forward VReplication streams on target shards
// from MaterializeSettings (wired by workflow.Server's materializer).
type StreamCreator func(
	ctx context.Context,
	sourceTs *topo.Server,
	tmc tmclient.TabletManagerClient,
	ms *vtctldatapb.MaterializeSettings,
	req *tabletmanagerdatapb.CreateVReplicationWorkflowRequest,
) error

// TabletCleanupHooks optionally cleans up auxiliary VDiff data and optimizes
// _vt.copy_state after workflow deletion on a tablet.
type TabletCleanupHooks struct {
	// DeleteVDiff removes VDiff rows associated with workflow on tablet using the fenced tmc.
	DeleteVDiff func(ctx context.Context, tmc tmclient.TabletManagerClient, tablet *topodatapb.Tablet, workflow string)

	// OptimizeCopyState asynchronously rebuilds _vt.copy_state on tablet using the fenced tmc.
	OptimizeCopyState func(tmc tmclient.TabletManagerClient, tablet *topodatapb.Tablet)
}

// BuggifyConfig enables deliberate planted regressions used exclusively by
// DST mutation testing to verify that the simulation harness catches real bugs.
// It is always nil in production.
type BuggifyConfig struct {
	// SkipDrainInFlightTx skips LOCK TABLES READ during SwitchWrites.
	SkipDrainInFlightTx bool

	// LiftDeniedOnFailedDrop lifts DeniedTables during Create rollback even if
	// DROP TABLE failed (re-introducing Bug #16 split-brain).
	LiftDeniedOnFailedDrop bool

	// AlwaysDeletePrePoNRJournal deletes pre_ponr journal even when rollbackPrePoNR
	// fails (re-introducing Bug #17 write-denied shard).
	AlwaysDeletePrePoNRJournal bool

	// SkipForcePrimaryRefresh allows --force to swallow a failed PRIMARY
	// RefreshState (re-introducing Bug #19).
	SkipForcePrimaryRefresh bool

	// SkipCreateSourceDeniedGuard skips checking source DeniedTables in Create
	// (re-introducing Bug #20).
	SkipCreateSourceDeniedGuard bool

	// SkipLeaseFencingCheck disables active keyspace lock lease verification
	// before mutations (re-introducing Bug #21 zombie operator races).
	SkipLeaseFencingCheck bool

	// SkipFreshPrimaryVerify skips re-verifying topo PrimaryAlias during
	// drainInFlightTransactions and collectPrimaryPositions (re-introducing CP-1).
	SkipFreshPrimaryVerify bool

	// SkipPoNRReRead skips re-reading the journal on ambiguous PoNR save error
	// and immediately runs rollbackPrePoNR (re-introducing CP-2).
	SkipPoNRReRead bool

	// DisableServerFencing omits server-side monotonic fencing tokens from
	// mutating tablet RPCs so delayed in-flight zombie packets are not rejected.
	DisableServerFencing bool
}

// Option configures a Service.
type Option func(*Service)

// WithBuggify installs planted-bug switches for DST mutation self-testing.
func WithBuggify(cfg *BuggifyConfig) Option {
	return func(s *Service) {
		s.buggify = cfg
	}
}

// WithClock overrides the clock used for lag checks, journal IDs, and sleeps.
func WithClock(c Clock) Option {
	return func(s *Service) {
		s.clock = c
	}
}

// WithMaxShardConcurrency caps concurrent per-shard goroutines (1 = deterministic serial).
func WithMaxShardConcurrency(n int) Option {
	return func(s *Service) {
		s.maxShardConcurrency = n
	}
}

// WithStreamCreator configures the callback that creates forward VReplication
// streams during Create.
func WithStreamCreator(fn StreamCreator) Option {
	return func(s *Service) {
		s.createStreams = fn
	}
}

// WithTabletCleanup configures optional post-deletion VDiff and copy_state cleanup hooks.
func WithTabletCleanup(hooks TabletCleanupHooks) Option {
	return func(s *Service) {
		s.cleanup = hooks
	}
}

// WithConsoleLogger sets the logutil.Logger passed to topotools tablet refresh calls.
func WithConsoleLogger(l logutil.Logger) Option {
	return func(s *Service) {
		s.consoleLogger = l
	}
}

// Service executes cross-cluster migration workflows against a target topo server
// and tablet manager client.
type Service struct {
	// env provides the Vitess SQL parser and environment configuration.
	env *vtenv.Environment

	// ts is the target cluster's topology server.
	ts *topo.Server

	// tmc executes tablet manager RPCs across both clusters.
	tmc tmclient.TabletManagerClient

	// clock overrides time.Now / Sleep for deterministic simulation when non-nil.
	clock Clock

	// maxShardConcurrency bounds errgroup concurrency across shards when > 0.
	maxShardConcurrency int

	// createStreams materializes forward VReplication streams on target shards.
	createStreams StreamCreator

	// cleanup holds optional post-deletion VDiff and copy_state cleanup hooks.
	cleanup TabletCleanupHooks

	// consoleLogger is forwarded to topotools.RefreshTabletsByShard.
	consoleLogger logutil.Logger

	// logger emits structured slog records prefixed with "clustermigrate".
	logger *log.PrefixedLogger

	// buggify is nil in production; non-nil only during DST mutation self-tests.
	buggify *BuggifyConfig

	// fences maps each locked cluster's topo.Server to the monotonic fencing
	// token allocated when this operation acquired its keyspace lock.
	fences map[*topo.Server]tmclient.FencingToken
}

// NewService constructs a ClusterMigrate Service with the given dependencies and options.
func NewService(env *vtenv.Environment, ts *topo.Server, tmc tmclient.TabletManagerClient, opts ...Option) *Service {
	s := &Service{
		env:           env,
		ts:            ts,
		tmc:           tmc,
		consoleLogger: logutil.NewConsoleLogger(),
		logger:        log.NewPrefixedLogger("clustermigrate"),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s
}

// ReverseWorkflowName returns the paired reverse workflow name for workflow.
func ReverseWorkflowName(workflow string) string {
	if strings.HasSuffix(workflow, reverseSuffix) {
		return workflow[:len(workflow)-len(reverseSuffix)]
	}
	return workflow + reverseSuffix
}

func (s *Service) now() time.Time {
	if s.clock != nil {
		return s.clock.Now()
	}
	return time.Now()
}

func (s *Service) sleep(ctx context.Context, d time.Duration) error {
	if s.clock != nil {
		return s.clock.Sleep(ctx, d)
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (s *Service) newShardErrGroup(ctx context.Context) (*errgroup.Group, context.Context) {
	eg, ectx := errgroup.WithContext(ctx)
	if s.maxShardConcurrency > 0 {
		eg.SetLimit(s.maxShardConcurrency)
	}
	return eg, ectx
}
