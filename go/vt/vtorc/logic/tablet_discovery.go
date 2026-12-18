/*
Copyright 2020 The Vitess Authors.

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

package logic

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/spf13/pflag"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"

	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/vt/external/golib/sqlutils"
	"vitess.io/vitess/go/vt/key"
	"vitess.io/vitess/go/vt/log"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/utils"
	"vitess.io/vitess/go/vt/vtctl/reparentutil/policy"
	"vitess.io/vitess/go/vt/vtorc/config"
	"vitess.io/vitess/go/vt/vtorc/db"
	"vitess.io/vitess/go/vt/vtorc/inst"
	"vitess.io/vitess/go/vt/vtorc/process"
	"vitess.io/vitess/go/vt/vttablet/tmclient"
)

// ringIndexUnset is the value of --ring-index when the flag is not set.
// It is only valid while the ring is disabled.
const ringIndexUnset = -1

var (
	ts               *topo.Server
	tmc              tmclient.TabletManagerClient
	clustersToWatch  []string
	cellsNoRecovery  []string
	shutdownWaitTime = 30 * time.Second
	// cellsNoRecoveryValidated is true once validateCellsNoRecovery has confirmed
	// every entry in cellsNoRecovery exists in the topology. It starts false when
	// the flag is set but the topo was unreachable at startup; recovery is blocked
	// until a subsequent refresh cycle can complete validation.
	cellsNoRecoveryValidated atomic.Bool
	// shardsToWatch is a map storing the shards for a given keyspace that need to be watched.
	// We store the key range for all the shards that we want to watch.
	// This is populated by parsing `--clusters-to-watch` flag.
	shardsToWatch map[string][]*topodatapb.KeyRange

	// Consistent hash ring configuration. When ringSize > 1, each VTOrc
	// instance watches only the keyspace/shards for which it ranks among the
	// top ringWatchersPerShard instances under rendezvous hashing. Populated
	// from the --ring-* flags. ringSize defaults to 1 (disabled) so entry
	// points that do not register these flags via the CLI behave as before.
	ringSize             = 1
	ringIndex            = ringIndexUnset
	ringWatchersPerShard = 3

	// ErrNoPrimaryTablet is a fixed error message.
	ErrNoPrimaryTablet = errors.New("no primary tablet found")
)

func init() {
	stats.NewGaugesFuncWithMultiLabels(
		"TabletsWatchedByCell",
		"Number of tablets watched by cell",
		[]string{"Cell"},
		getTabletsWatchedByCellStats,
	)
	stats.NewGaugesFuncWithMultiLabels(
		"TabletsWatchedByShard",
		"Number of tablets watched by keyspace/shard",
		[]string{"Keyspace", "Shard"},
		getTabletsWatchedByShardStats,
	)
	stats.NewGaugesFuncWithMultiLabels(
		"EmergencyReparentShardDisabled",
		"Shards with EmergencyReparentShard disabled by keyspace/shard (1 = disabled)",
		[]string{"Keyspace", "Shard"},
		getEmergencyReparentShardDisabledStats,
	)
	stats.NewGaugeFunc("RingSize", "Configured consistent hash ring size (1 = disabled)", func() int64 {
		return int64(ringSize)
	})
	stats.NewGaugeFunc("RingIndex", "Consistent hash ring index for this VTOrc instance", func() int64 {
		return int64(ringIndex)
	})
	stats.NewGaugeFunc("RingWatchersPerShard", "Number of VTOrc instances that watch each shard under the consistent hash ring", func() int64 {
		return int64(ringWatchersPerShard)
	})
}

// getTabletsWatchedByCellStats returns the number of tablets watched by cell in stats format.
func getTabletsWatchedByCellStats() map[string]int64 {
	tabletCountsByCell, err := inst.ReadTabletCountsByCell()
	if err != nil {
		log.Error("Failed to read tablet counts by cell", slog.Any("error", err))
	}
	return tabletCountsByCell
}

// getTabletsWatchedByShardStats returns the number of tablets watched by keyspace/shard in stats format.
func getTabletsWatchedByShardStats() map[string]int64 {
	tabletsWatchedByShard := make(map[string]int64)
	statsByKS, err := inst.ReadKeyspaceShardStats()
	if err != nil {
		log.Error("Failed to read tablet counts by shard", slog.Any("error", err))
	}
	for _, s := range statsByKS {
		tabletsWatchedByShard[s.Keyspace+"."+s.Shard] = s.TabletCount
	}
	return tabletsWatchedByShard
}

// getEmergencyReparentShardDisabledStats returns the number of shards with EmergencyReparentShard disabled in stats format.
func getEmergencyReparentShardDisabledStats() map[string]int64 {
	disabledShards := make(map[string]int64)
	statsByKS, err := inst.ReadKeyspaceShardStats()
	if err != nil {
		log.Error("Failed to read tablet counts by shard", slog.Any("error", err))
	}
	for _, s := range statsByKS {
		if s.DisableEmergencyReparent {
			disabledShards[s.Keyspace+"."+s.Shard] = 1
		}
	}
	return disabledShards
}

// RegisterFlags registers the flags required by VTOrc
func RegisterFlags(fs *pflag.FlagSet) {
	utils.SetFlagStringSliceVar(fs, &clustersToWatch, "clusters-to-watch", clustersToWatch, "Comma-separated list of keyspaces or keyspace/keyranges that this instance will monitor and repair. Defaults to all clusters in the topology. Example: \"ks1,ks2/-80\"")
	utils.SetFlagStringSliceVar(fs, &cellsNoRecovery, "cells-no-recovery", cellsNoRecovery, "Comma-separated list of cells in which VTOrc skips recovery actions when the analyzed tablet is in one of these cells. For ClusterHasNoPrimary (no primary exists in the shard), recovery is suppressed only when every cell that has tablets in the shard is listed; a partial deny-list lets the initial election proceed. Detection still happens and discovery still spans all cells. Cells are validated against the topology at startup. Example: \"cell1,cell2\"")
	utils.SetFlagDurationVar(fs, &shutdownWaitTime, "shutdown-wait-time", shutdownWaitTime, "Maximum time to wait for VTOrc to release all the locks that it is holding before shutting down on SIGTERM")
	utils.SetFlagIntVar(fs, &ringSize, "ring-size", 1, "Total number of VTOrc instances in the consistent hash ring. 1 (the default) disables partitioning and watches the full fleet. When greater than --ring-watchers-per-shard, each shard is watched by only the top --ring-watchers-per-shard instances chosen by rendezvous hashing, reducing per-instance load.")
	utils.SetFlagIntVar(fs, &ringIndex, "ring-index", ringIndexUnset, "Zero-based ordinal of this VTOrc instance within the consistent hash ring. Required when --ring-size is greater than 1, and then must be in the range [0, ring-size).")
	utils.SetFlagIntVar(fs, &ringWatchersPerShard, "ring-watchers-per-shard", 3, "Number of VTOrc instances that watch each shard (the rendezvous-hashing top-k). Must be >= 1. Defaults to 3 for three-way coverage. Ring sizes <= this value watch the full fleet.")
}

// validateCellsNoRecovery ensures every cell passed to --cells-no-recovery
// exists in the topology. Recovery skipping relies on an exact match against
// the analyzed tablet's cell, so an unknown cell name would silently disable
// the intended protection. If the topology is unreachable at startup, validation
// is skipped with a warning so VTOrc can still start; the risk is that a
// misconfigured cell name becomes a silent no-op until VTOrc is restarted with
// a reachable topology. When the topology is reachable, an unknown cell is fatal.
func validateCellsNoRecovery(ctx context.Context) error {
	if len(cellsNoRecovery) == 0 {
		cellsNoRecoveryValidated.Store(true)
		return nil
	}
	// Trim whitespace so that "--cells-no-recovery=cell1, cell2" works the
	// same as "--cells-no-recovery=cell1,cell2". pflag's StringSliceVar
	// splits on commas but does not strip surrounding whitespace.
	for i, cell := range cellsNoRecovery {
		cellsNoRecovery[i] = strings.TrimSpace(cell)
	}
	knownCells, err := ts.GetKnownCells(ctx)
	if err != nil {
		log.Warn("failed to get known cells while validating --cells-no-recovery, skipping validation", slog.Any("error", err))
		return nil
	}
	knownCellSet := make(map[string]struct{}, len(knownCells))
	for _, cell := range knownCells {
		knownCellSet[cell] = struct{}{}
	}
	for _, cell := range cellsNoRecovery {
		if _, ok := knownCellSet[cell]; !ok {
			return fmt.Errorf("--cells-no-recovery contains cell %q which does not exist in the topology (known cells: %v)", cell, knownCells)
		}
	}
	cellsNoRecoveryValidated.Store(true)
	return nil
}

// initializeShardsToWatch parses the --clusters-to-watch flag-value
// into a map of keyspace/shards.
func initializeShardsToWatch() error {
	shardsToWatch = make(map[string][]*topodatapb.KeyRange)
	if len(clustersToWatch) == 0 {
		return nil
	}

	for _, ks := range clustersToWatch {
		if strings.Contains(ks, "/") && !strings.HasSuffix(ks, "/") {
			// Validate keyspace/shard parses.
			k, s, err := topoproto.ParseKeyspaceShard(ks)
			if err != nil {
				log.Error("Could not parse keyspace/shard", slog.String("keyspace_shard", ks), slog.Any("error", err))
				continue
			}
			if !key.IsValidKeyRange(s) {
				return fmt.Errorf("invalid key range %q while parsing clusters to watch", s)
			}
			// Parse the shard name into key range value.
			keyRanges, err := key.ParseShardingSpec(s)
			if err != nil {
				return fmt.Errorf("could not parse shard name %q: %+v", s, err)
			}
			shardsToWatch[k] = append(shardsToWatch[k], keyRanges...)
		} else {
			// Remove trailing slash if exists.
			ks = strings.TrimSuffix(ks, "/")
			// We store the entire range of key range if nothing is specified.
			shardsToWatch[ks] = []*topodatapb.KeyRange{key.NewCompleteKeyRange()}
		}
	}

	if len(shardsToWatch) == 0 {
		log.Error("No keyspace/shards to watch, watching all keyspaces")
	}
	return nil
}

// shouldWatchTablet checks if the given tablet is part of the watch list.
func shouldWatchTablet(tablet *topodatapb.Tablet) bool {
	if ringSize > 1 && !isInRingSegment(tablet.GetKeyspace(), tablet.GetShard(), ringIndex, ringSize, ringWatchersPerShard) {
		return false
	}
	// If we are watching all keyspaces, then we want to watch this tablet too.
	if len(shardsToWatch) == 0 {
		return true
	}
	shardRanges, ok := shardsToWatch[tablet.GetKeyspace()]
	// If we don't have the keyspace in our map, then this tablet
	// doesn't need to be watched.
	if !ok {
		return false
	}
	// Get the tablet's key range, and check if
	// it is part of the shard ranges we are watching.
	kr := tablet.GetKeyRange()
	for _, shardRange := range shardRanges {
		if key.KeyRangeContainsKeyRange(shardRange, kr) {
			return true
		}
	}
	return false
}

// validateRingConfig checks the --ring-* flag values. It is separated
// from OpenTabletDiscovery so it can be unit-tested without starting discovery.
func validateRingConfig(ringSize, ringIndex, watchersPerShard int) error {
	if ringSize < 1 {
		return fmt.Errorf("--ring-size must be >= 1, got %d", ringSize)
	}
	if ringIndex == ringIndexUnset {
		if ringSize > 1 {
			return fmt.Errorf("--ring-index must be set when --ring-size is greater than 1, got --ring-size %d", ringSize)
		}
	} else if ringIndex < 0 || ringIndex >= ringSize {
		return fmt.Errorf("--ring-index %d is out of range [0, %d)", ringIndex, ringSize)
	}
	if watchersPerShard < 1 {
		return fmt.Errorf("--ring-watchers-per-shard must be >= 1, got %d", watchersPerShard)
	}
	return nil
}

// logRingConfig emits an Info log summarising the current ring configuration.
func logRingConfig() {
	if ringSize <= 1 {
		return
	}
	if ringSize <= ringWatchersPerShard {
		log.Info("VTOrc ring: no partitioning effect (ring-size <= watchers-per-shard), every instance watches every shard",
			slog.Int("ring_size", ringSize),
			slog.Int("ring_index", ringIndex),
			slog.Int("watchers_per_shard", ringWatchersPerShard))
		return
	}
	if ringWatchersPerShard < 2 {
		log.Warn("VTOrc ring: --ring-watchers-per-shard provides no redundancy; each shard is watched by a single instance, so any restart or failure of that instance leaves its shards unwatched until it is back, and a resize leaves the shards that change owner unwatched until their new watcher is running. Set it to >= 2 for high availability.",
			slog.Int("watchers_per_shard", ringWatchersPerShard))
	}
	log.Info("VTOrc ring: each instance watches ~watchers_per_shard/ring_size of the fleet",
		slog.Int("ring_size", ringSize),
		slog.Int("ring_index", ringIndex),
		slog.Int("watchers_per_shard", ringWatchersPerShard))
}

// OpenTabletDiscovery opens the vitess topo if enables and returns a ticker
// channel for polling.
func OpenTabletDiscovery() <-chan time.Time {
	ts = topo.Open()
	tmc = inst.InitializeTMC()
	// Clear existing cache and perform a new refresh.
	if _, err := db.ExecVTOrc("DELETE FROM vitess_tablet"); err != nil {
		log.Error("Failed to clear vitess_tablet", slog.Any("error", err))
	}
	// Parse --clusters-to-watch into a filter.
	err := initializeShardsToWatch()
	if err != nil {
		log.Error("Error parsing --clusters-to-watch", slog.Any("error", err))
		os.Exit(1)
	}
	// Validate the consistent hash ring flags.
	if err := validateRingConfig(ringSize, ringIndex, ringWatchersPerShard); err != nil {
		log.Error("Invalid VTOrc ring configuration", slog.Any("error", err))
		os.Exit(1)
	}
	logRingConfig()
	// We refresh all information from the topo once before we start the ticks to do
	// it on a timer.
	ctx, cancel := context.WithTimeout(context.Background(), topo.RemoteOperationTimeout)
	defer cancel()
	// Validate --cells-no-recovery against the topology's known cells.
	// A typo or stale cell name would silently fail to protect the intended
	// cell; exit if the topo is reachable and the cell is absent. If the
	// topo is unreachable, validation is skipped with a warning.
	if err := validateCellsNoRecovery(ctx); err != nil {
		log.Error("--cells-no-recovery validation failed, shutting down", slog.Any("error", err))
		os.Exit(1)
	}
	if err := refreshAllInformation(ctx); err != nil {
		log.Error("failed to initialize topo information", slog.Any("error", err))
	}
	return time.Tick(config.GetTopoInformationRefreshDuration())
}

// getAllTablets gets all tablets from all cells using a goroutine per cell. It returns a map of
// cells (string) to slices of tablets (as topo.TabletInfo) and a slice of cells (string) that
// failed to return a result.
func getAllTablets(ctx context.Context, cells []string) (tabletsByCell map[string][]*topo.TabletInfo, failedCells []string) {
	var mu sync.Mutex
	failedCells = make([]string, 0, len(cells))
	tabletsByCell = make(map[string][]*topo.TabletInfo, len(cells))
	eg, ctx := errgroup.WithContext(ctx)
	for _, cell := range cells {
		eg.Go(func() error {
			tablets, err := ts.GetTabletsByCell(ctx, cell, nil)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				log.Error("Failed to load tablets from cell", slog.String("cell", cell), slog.Any("error", err))
				failedCells = append(failedCells, cell)
			} else {
				tabletsByCell[cell] = tablets
			}
			return nil
		})
	}
	_ = eg.Wait() // always nil
	return tabletsByCell, failedCells
}

// refreshAllTablets reloads the tablets from topo and discovers the ones which haven't been refreshed in a while
func refreshAllTablets(ctx context.Context) error {
	return refreshTabletsUsing(ctx, func(tabletAlias *topodatapb.TabletAlias) {
		DiscoverInstance(tabletAlias, false /* forceDiscovery */)
	}, false /* forceRefresh */)
}

// refreshTabletsUsing refreshes tablets using a provided loader.
func refreshTabletsUsing(ctx context.Context, loader func(*topodatapb.TabletAlias), forceRefresh bool) error {
	// Get all cells.
	cellsCtx, cellsCancel := context.WithTimeout(ctx, topo.RemoteOperationTimeout)
	defer cellsCancel()
	cells, err := ts.GetKnownCells(cellsCtx)
	if err != nil {
		return err
	}

	// Get all tablets from all cells.
	getTabletsCtx, getTabletsCancel := context.WithTimeout(ctx, topo.RemoteOperationTimeout)
	defer getTabletsCancel()
	tabletsByCell, failedCells := getAllTablets(getTabletsCtx, cells)
	if len(tabletsByCell) == 0 {
		log.Error("Found no cells with tablets")
		return nil
	}
	if len(failedCells) > 0 {
		log.Error("Got partial topo result", slog.Any("failed_cells", failedCells))
	}

	// Update each cell that provided a response. This ensures only cells that provided a
	// response are updated in the backend and are considered for forgetting stale tablets.
	for cell, tablets := range tabletsByCell {
		// Filter tablets that should not be watched using func shouldWatchTablet.
		matchedTablets := make([]*topo.TabletInfo, 0, len(tablets))
		func() {
			for _, t := range tablets {
				if shouldWatchTablet(t.Tablet) {
					matchedTablets = append(matchedTablets, t)
				}
			}
		}()

		// Refresh the filtered tablets and forget stale tablets.
		query := "SELECT alias FROM vitess_tablet WHERE cell = ?"
		args := sqlutils.Args(cell)
		refreshTablets(matchedTablets, query, args, loader, forceRefresh, nil)
	}

	return nil
}

// forceRefreshAllTabletsInShard is used to refresh all the tablet's information (both MySQL information and topo records)
// for a given shard. This function is meant to be called before or after a cluster-wide operation that we know will
// change the replication information for the entire cluster drastically enough to warrant a full forceful refresh
func forceRefreshAllTabletsInShard(ctx context.Context, keyspace, shard string, tabletsToIgnore []*topodatapb.TabletAlias) {
	refreshCtx, refreshCancel := context.WithTimeout(ctx, topo.RemoteOperationTimeout)
	defer refreshCancel()
	refreshTabletsInKeyspaceShard(refreshCtx, keyspace, shard, func(tabletAlias *topodatapb.TabletAlias) {
		DiscoverInstance(tabletAlias, true)
	}, true, tabletsToIgnore)
}

// refreshTabletInfoOfShard only refreshes the tablet records from the topo-server for all the tablets
// of the given keyspace-shard.
func refreshTabletInfoOfShard(ctx context.Context, keyspace, shard string) {
	log.Info("refresh of tablet records of shard", slog.String("keyspace", keyspace), slog.String("shard", shard))
	refreshTabletsInKeyspaceShard(ctx, keyspace, shard, func(*topodatapb.TabletAlias) {
		// No-op
		// We only want to refresh the tablet information for the given shard
	}, false, nil)
}

// refreshReachableTabletInfoOfShard is refreshTabletInfoOfShard for the group replication
// recoveries of a single tablet. It reads each cell with its own deadline
// (groupReplicationCellTimeout), refreshes the tablet records of the cells that answer, and leaves
// those of the other cells as they are. A cell whose topology server is cut off otherwise holds the
// recovery for the whole remote operation timeout, after which nothing is refreshed: in the G9b
// chaos scenario the group elected a member of such a cell, and VTOrc must move the group primary
// out of it without waiting for that cell.
func refreshReachableTabletInfoOfShard(ctx context.Context, keyspace, shard string) {
	log.Info(fmt.Sprintf("refresh of the tablet records of shard %v/%v from the cells that answer", keyspace, shard))
	tablets, failedCells, err := getReachableShardTablets(ctx, keyspace, shard)
	if err != nil {
		log.Error(fmt.Sprintf("Error fetching tablets for keyspace/shard %v/%v: %v", keyspace, shard, err))
		return
	}
	// Only the tablets of the cells that answered may be forgotten.
	query := "SELECT alias FROM vitess_tablet WHERE keyspace = ? AND shard = ?"
	args := sqlutils.Args(keyspace, shard)
	if len(failedCells) > 0 {
		query += " AND cell NOT IN (" + strings.TrimSuffix(strings.Repeat("?, ", len(failedCells)), ", ") + ")"
		for _, cell := range failedCells {
			args = append(args, cell)
		}
	}
	refreshTablets(tablets, query, args, func(*topodatapb.TabletAlias) {}, false, nil)
}

func refreshTabletsInKeyspaceShard(ctx context.Context, keyspace, shard string, loader func(*topodatapb.TabletAlias), forceRefresh bool, tabletsToIgnore []*topodatapb.TabletAlias) {
	tablets, err := getShardTabletsByCell(ctx, keyspace, shard, nil)
	if err != nil {
		log.Error("Error fetching tablets for keyspace/shard", slog.String("keyspace", keyspace), slog.String("shard", shard), slog.Any("error", err))
		return
	}
	query := "SELECT alias FROM vitess_tablet WHERE keyspace = ? AND shard = ?"
	args := sqlutils.Args(keyspace, shard)
	refreshTablets(tablets, query, args, loader, forceRefresh, tabletsToIgnore)
}

// getShardTabletsByCell gets tablets for the given keyspace/shard and cells with a timeout.
func getShardTabletsByCell(ctx context.Context, keyspace, shard string, cells []string) ([]*topo.TabletInfo, error) {
	ctx, cancel := context.WithTimeout(ctx, topo.RemoteOperationTimeout)
	defer cancel()

	return ts.GetTabletsByShardCell(ctx, keyspace, shard, cells)
}

func refreshTablets(tablets []*topo.TabletInfo, query string, args []any, loader func(*topodatapb.TabletAlias), forceRefresh bool, tabletsToIgnore []*topodatapb.TabletAlias) {
	// Discover new tablets.
	latestInstances := make(map[string]bool, len(tablets))
	var wg sync.WaitGroup
	for _, tabletInfo := range tablets {
		tablet := tabletInfo.Tablet
		tabletAliasString := topoproto.TabletAliasString(tablet.Alias)
		latestInstances[tabletAliasString] = true
		old, err := inst.ReadTablet(tablet.Alias)
		if err != nil && err != inst.ErrTabletAliasNil {
			log.Error("Failed to read tablet", slog.String("tablet", tabletAliasString), slog.Any("error", err))
			continue
		}
		if !forceRefresh && proto.Equal(tablet, old) {
			continue
		}
		if err := inst.SaveTablet(tablet); err != nil {
			log.Error("Failed to save tablet", slog.String("tablet", tabletAliasString), slog.Any("error", err))
			continue
		}
		wg.Go(func() {
			for _, tabletToIgnore := range tabletsToIgnore {
				if topoproto.TabletAliasEqual(tabletToIgnore, tablet.Alias) {
					return
				}
			}
			loader(tablet.Alias)
		})
		log.Info("Discovered tablet", inst.TabletLogAttrs(tablet)...)
	}
	wg.Wait()

	// A tablet that has a record again is no deleted voter any more.
	if deleted, err := inst.ReadDeletedGroupVoters(); err == nil {
		for alias := range deleted {
			if !latestInstances[alias] {
				continue
			}
			if tabletAlias, err := topoproto.ParseTabletAlias(alias); err == nil {
				if err := inst.UnmarkDeletedGroupVoter(tabletAlias); err != nil {
					log.Error(err.Error())
				}
			}
		}
	}

	// Forget tablets that were removed, except the listed voters of a replication group.
	toForget := make([]*topodatapb.TabletAlias, 0)
	err := db.QueryVTOrc(query, args, func(row sqlutils.RowMap) error {
		tabletAliasString := row.GetString("alias")
		if !latestInstances[tabletAliasString] {
			if tabletAlias, err := topoproto.ParseTabletAlias(tabletAliasString); err == nil {
				toForget = append(toForget, tabletAlias)
			}
		}
		return nil
	})
	if err != nil {
		log.Error("Failed to read tablets to forget", slog.Any("error", err))
	}
	for _, tabletAlias := range toForget {
		if keepDeletedGroupVoter(tabletAlias) {
			continue
		}
		if err := inst.ForgetInstance(tabletAlias); err != nil {
			log.Error("Failed to forget instance", slog.String("tablet", topoproto.TabletAliasString(tabletAlias)), slog.Any("error", err))
		}
		if err := inst.UnmarkDeletedGroupVoter(tabletAlias); err != nil {
			log.Error(err.Error())
		}
	}
}

// keepDeletedGroupVoter returns whether VTOrc keeps what it knows about a tablet whose tablet record is
// gone, and marks it (inst.MarkDeletedGroupVoter): a listed voter of its shard's replication group.
// VTOrc then keeps discovering it at the address it last knew, and the voter changes use its
// server_uuid, its address and when VTOrc last reached it: a deleted voter that VTOrc forgot could not
// be told from one that is down, and its removal could lose what it acknowledged. While the shard
// record cannot be read, the tablet is kept, unmarked.
func keepDeletedGroupVoter(alias *topodatapb.TabletAlias) bool {
	tablet, err := inst.ReadTablet(alias)
	if err != nil || tablet == nil {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), topo.RemoteOperationTimeout)
	defer cancel()
	si, err := ts.GetShard(ctx, tablet.Keyspace, tablet.Shard)
	if err != nil {
		log.Warn(fmt.Sprintf("Not forgetting %s, whose tablet record is gone, until the record of its shard can be read: %v", topoproto.TabletAliasString(alias), err))
		return true
	}
	if !policy.IsVoter(si.GetGroupReplicationVoters(), alias) {
		return false
	}
	if err := inst.MarkDeletedGroupVoter(alias); err != nil {
		log.Error(err.Error())
	}
	return true
}

// restoreDeletedGroupVoters gives VTOrc back the listed voters of the shard's replication group whose
// tablet record is gone and that it does not keep (keepDeletedGroupVoter), as after VTOrc restarted.
// Each voter published its identity in the shard record (Shard.group_replication_voter_identities):
// VTOrc stores the tablet record held there, marks it as a deleted voter (inst.MarkDeletedGroupVoter),
// and discovers it at that address. The voter planner then removes it once it is down for the grace
// period, measured from VTOrc's restart, and identifies it in the group's views by the server_uuid it
// published until VTOrc reaches its MySQL. A voter whose tablet record exists, or cannot be read, is
// left to the tablet discovery, as is every voter until VTOrc's first discovery cycle completed: the
// tablet records are read concurrently with the shard records.
func restoreDeletedGroupVoters(ctx context.Context, si *topo.ShardInfo) {
	if !process.FirstDiscoveryCycleComplete.Load() {
		return
	}
	for _, identity := range policy.GroupVoterIdentities(si.Shard) {
		tablet := identity.GetTablet().CloneVT()
		// The published identity holds no key range, and the tablet's is its shard's: without it,
		// a VTOrc that watches a key range would take the tablet for one of the whole keyspace.
		tablet.KeyRange = si.GetKeyRange().CloneVT()
		if !shouldWatchTablet(tablet) {
			continue
		}
		if _, err := inst.ReadTablet(tablet.Alias); err == nil {
			continue
		} else if !errors.Is(err, inst.ErrTabletAliasNil) {
			log.Error(err.Error())
			continue
		}
		getCtx, cancel := context.WithTimeout(ctx, topo.RemoteOperationTimeout)
		_, err := ts.GetTablet(getCtx, tablet.Alias)
		cancel()
		if !topo.IsErrType(err, topo.NoNode) {
			continue
		}
		if err := inst.SaveTablet(tablet); err != nil {
			log.Error(err.Error())
			continue
		}
		if err := inst.MarkDeletedGroupVoter(tablet.Alias); err != nil {
			log.Error(err.Error())
		}
		log.Info(fmt.Sprintf("Restored voter %s of %s/%s, whose tablet record is gone, from the identity it published in the shard record", topoproto.TabletAliasString(tablet.Alias), si.Keyspace(), si.ShardName()))
	}
}

// tabletUndoDemotePrimary calls the said RPC for the given tablet.
func tabletUndoDemotePrimary(ctx context.Context, tablet *topodatapb.Tablet, semiSync bool) error {
	tmcCtx, tmcCancel := context.WithTimeout(ctx, topo.RemoteOperationTimeout)
	defer tmcCancel()
	return tmc.UndoDemotePrimary(tmcCtx, tablet, semiSync)
}

// setReadOnly calls the said RPC for the given tablet
func setReadOnly(ctx context.Context, tablet *topodatapb.Tablet) error {
	tmcCtx, tmcCancel := context.WithTimeout(ctx, topo.RemoteOperationTimeout)
	defer tmcCancel()
	return tmc.SetReadOnly(tmcCtx, tablet)
}

// changeTabletType calls the said RPC for the given tablet with the given parameters.
func changeTabletType(ctx context.Context, tablet *topodatapb.Tablet, tabletType topodatapb.TabletType, semiSync bool) error {
	tmcCtx, tmcCancel := context.WithTimeout(ctx, topo.RemoteOperationTimeout)
	defer tmcCancel()
	return tmc.ChangeType(tmcCtx, tablet, tabletType, semiSync)
}

// resetReplicationParameters resets the replication parameters on the given tablet.
func resetReplicationParameters(ctx context.Context, tablet *topodatapb.Tablet) error {
	tmcCtx, tmcCancel := context.WithTimeout(ctx, topo.RemoteOperationTimeout)
	defer tmcCancel()
	return tmc.ResetReplicationParameters(tmcCtx, tablet)
}

// setReplicationSource calls the said RPC with the parameters provided
func setReplicationSource(ctx context.Context, replica *topodatapb.Tablet, primary *topodatapb.Tablet, semiSync bool, heartbeatInterval float64) error {
	tmcCtx, tmcCancel := context.WithTimeout(ctx, topo.RemoteOperationTimeout)
	defer tmcCancel()
	return tmc.SetReplicationSource(tmcCtx, replica, primary.Alias, 0, "", true, semiSync, heartbeatInterval)
}

// shardPrimary finds the primary of the given keyspace-shard by reading the vtorc backend
func shardPrimary(keyspace string, shard string) (primary *topodatapb.Tablet, err error) {
	query := `SELECT
		info
	FROM
		vitess_tablet
	WHERE
		keyspace = ? AND shard = ?
		AND tablet_type = ?
	ORDER BY
		primary_timestamp DESC
	LIMIT 1
`
	err = db.Db.QueryVTOrc(query, sqlutils.Args(keyspace, shard, topodatapb.TabletType_PRIMARY), func(m sqlutils.RowMap) error {
		if primary == nil {
			primary = &topodatapb.Tablet{}
			opts := prototext.UnmarshalOptions{DiscardUnknown: true}
			return opts.Unmarshal([]byte(m.GetString("info")), primary)
		}
		return nil
	})
	if primary == nil && err == nil {
		err = ErrNoPrimaryTablet
	}
	return primary, err
}
