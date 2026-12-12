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

/*
Package tabletmanager exports the TabletManager object. It keeps the local tablet
state, starts / stops all associated services (query service,
update stream, binlog players, ...), and handles tabletmanager RPCs
to update the state.

The tm is responsible for maintaining the tablet record in the
topology server. Only 'vtctl DeleteTablet'
should be run by other processes, everything else should ask
the tablet server to make the change.

Most RPC calls obtain the actionSema, except the easy read-only ones.
RPC calls that change the tablet record will also call updateState.

See rpc_server.go for all cases, and which actions take the actionSema,
and which run changeCallback.
*/
package tabletmanager

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"os"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/spf13/pflag"
	"golang.org/x/sync/semaphore"

	"vitess.io/vitess/go/constants/sidecar"
	"vitess.io/vitess/go/flagutil"
	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/netutil"
	"vitess.io/vitess/go/protoutil"
	"vitess.io/vitess/go/sets"
	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/vt/binlog"
	"vitess.io/vitess/go/vt/dbconfigs"
	"vitess.io/vitess/go/vt/dbconnpool"
	"vitess.io/vitess/go/vt/key"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/mysqlctl"
	querypb "vitess.io/vitess/go/vt/proto/query"
	replicationdatapb "vitess.io/vitess/go/vt/proto/replicationdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/topotools"
	"vitess.io/vitess/go/vt/utils"
	"vitess.io/vitess/go/vt/vtctl/reparentutil/policy"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tabletmanager/semisyncmonitor"
	"vitess.io/vitess/go/vt/vttablet/tabletmanager/vdiff"
	"vitess.io/vitess/go/vt/vttablet/tabletmanager/vreplication"
	"vitess.io/vitess/go/vt/vttablet/tabletserver"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/tabletenv"
	"vitess.io/vitess/go/vt/vttablet/tmclient"
)

const (
	// Query rules from denylist
	denyListQueryList string = "DenyListQueryRules"
)

var (
	// The following flags initialize the tablet record.
	tabletHostname       string
	initKeyspace         string
	initShard            string
	initTabletType       string
	initTabletTypeLookup bool
	initDbNameOverride   string
	skipBuildInfoTags    = "/.*/"
	initTags             flagutil.StringMapValue

	initTimeout          = 1 * time.Minute
	mysqlShutdownTimeout = mysqlctl.DefaultShutdownTimeout

	// replicationInitLockWait is how long replication initialization retries a
	// held shard lock before it defers. The lock holder may need RPCs to this
	// tablet, which a starting tablet does not serve yet and a restoring tablet
	// blocks with its action lock, so the wait delays the holder. Other
	// tablets' initializations hold the lock too: replicas that restart
	// together can outlast the default and defer.
	replicationInitLockWait = time.Second
)

func registerInitFlags(fs *pflag.FlagSet) {
	utils.SetFlagStringVar(fs, &tabletHostname, "tablet-hostname", tabletHostname, "if not empty, this hostname will be assumed instead of trying to resolve it")
	utils.SetFlagStringVar(fs, &initKeyspace, "init-keyspace", initKeyspace, "(init parameter) keyspace to use for this tablet")
	utils.SetFlagStringVar(fs, &initShard, "init-shard", initShard, "(init parameter) shard to use for this tablet")
	utils.SetFlagStringVar(fs, &initTabletType, "init-tablet-type", initTabletType, "(init parameter) tablet type to use for this tablet. Valid values are: REPLICA, RDONLY, EXPERIMENTAL and SPARE. There is no default.")
	fs.BoolVar(&initTabletTypeLookup, "init-tablet-type-lookup", initTabletTypeLookup, "(Experimental, init parameter) if enabled, uses tablet alias to look up the tablet type from the existing topology record on restart and use that instead of init-tablet-type. This allows tablets to maintain their changed roles (e.g., RDONLY/DRAINED) across restarts. If disabled or if no topology record exists, init-tablet-type will be used.")
	utils.SetFlagStringVar(fs, &initDbNameOverride, "init-db-name-override", initDbNameOverride, "(init parameter) override the name of the db used by vttablet. Without this flag, the db name defaults to vt_<keyspacename>")
	utils.SetFlagStringVar(fs, &skipBuildInfoTags, "vttablet-skip-buildinfo-tags", skipBuildInfoTags, "comma-separated list of buildinfo tags to skip from merging with --init-tags. each tag is either an exact match or a regular expression of the form '/regexp/'.")
	utils.SetFlagVar(fs, &initTags, "init-tags", "(init parameter) comma separated list of key:value pairs used to tag the tablet")
	utils.SetFlagDurationVar(fs, &initTimeout, "init-timeout", initTimeout, "(init parameter) timeout to use for the init phase.")
	fs.DurationVar(&mysqlShutdownTimeout, "mysql-shutdown-timeout", mysqlShutdownTimeout, "Timeout to use when MySQL is being shut down.")
	fs.DurationVar(&replicationInitLockWait, "init-replication-lock-wait", replicationInitLockWait, "(init parameter) how long replication initialization, at startup or after a restore, retries a shard lock that another operation holds before it leaves replication unchanged and keeps the tablet out of rotation until VTOrc, a reparent or an operator starts replication. A reparent that holds the lock can wait this long for the tablet's RPCs, so keep it well below the reparent's --wait-replicas-timeout. A tablet that waits out a reparent initializes right after the reparent releases the lock, while the shard record can still name the old primary: it then fails to start if the old primary doesn't answer, or can replicate from it if it does. 0 disables retrying. The wait ends in time to leave twice --remote-operation-timeout before the deadline of the startup or restore that runs it, so with an --init-timeout close to that, startup may not retry at all.")
}

var (
	// statsTabletType is set to expose the current tablet type.
	statsTabletType *stats.String

	// statsTabletTypeCount exposes the current tablet type as a label,
	// with the value counting the occurrences of the respective tablet type.
	// Useful for Prometheus which doesn't support exporting strings as stat values.
	statsTabletTypeCount *stats.CountersWithSingleLabel

	// statsBackupIsRunning is set to 1 (true) if a backup is running.
	statsBackupIsRunning *stats.GaugesWithMultiLabels

	// statsIsInSrvKeyspace is set to 1 (true), 0 (false) whether the tablet is in the serving keyspace
	statsIsInSrvKeyspace *stats.Gauge

	// statsTabletTags is set to 1 (true) if a tablet tag exists.
	statsTabletTags *stats.GaugesWithMultiLabels

	statsKeyspace      = stats.NewString("TabletKeyspace")
	statsShard         = stats.NewString("TabletShard")
	statsKeyRangeStart = stats.NewString("TabletKeyRangeStart")
	statsKeyRangeEnd   = stats.NewString("TabletKeyRangeEnd")
	statsAlias         = stats.NewString("TabletAlias")

	// statsReplicationInitDeferred is 1 while a deferred replication
	// initialization is pending. Non-primary types stay out of rotation until
	// it ends; a promoted primary serves.
	statsReplicationInitDeferred = stats.NewGauge("ReplicationInitDeferred", "Whether a deferred replication initialization is pending (1 = true / 0 = false)")

	// The following variables can be changed to speed up tests.
	mysqlPortRetryInterval       = 1 * time.Second
	rebuildKeyspaceRetryInterval = 1 * time.Second
)

func init() {
	servenv.OnParseFor("vtcombo", registerInitFlags)
	servenv.OnParseFor("vttablet", registerInitFlags)

	statsTabletType = stats.NewString("TabletType")
	statsTabletTypeCount = stats.NewCountersWithSingleLabel("TabletTypeCount", "Number of times the tablet changed to the labeled type", "type")
	statsBackupIsRunning = stats.NewGaugesWithMultiLabels("BackupIsRunning", "Whether a backup is running", []string{"mode"})
	statsIsInSrvKeyspace = stats.NewGauge("IsInSrvKeyspace", "Whether the vttablet is in the serving keyspace (1 = true / 0 = false)")
	statsTabletTags = stats.NewGaugesWithMultiLabels("TabletTags", "Tablet tags key/values", []string{"key", "value"})
}

// TabletManager is the main class for the tablet manager.
type TabletManager struct {
	// The following fields are set during creation
	BatchCtx            context.Context
	TopoServer          *topo.Server
	Cnf                 *mysqlctl.Mycnf
	MysqlDaemon         mysqlctl.MysqlDaemon
	DBConfigs           *dbconfigs.DBConfigs
	QueryServiceControl tabletserver.Controller
	UpdateStream        binlog.UpdateStreamControl
	VREngine            *vreplication.Engine
	SemiSyncMonitor     *semisyncmonitor.Monitor
	VDiffEngine         *vdiff.Engine
	Env                 *vtenv.Environment

	// tmc is used to run an RPC against other vttablets.
	tmc tmclient.TabletManagerClient

	// shardHealthMonitor pings the shard's current primary and reports its vttablet liveness in
	// FullStatus. It is nil unless --track-shard-tablet-health is set.
	shardHealthMonitor *shardHealthMonitor

	// tmState manages the TabletManager state.
	tmState *tmState

	// tabletAlias is saved away from tablet for read-only access
	tabletAlias *topodatapb.TabletAlias

	// baseTabletType is the tablet type we revert back to
	// when we transition back from something like PRIMARY.
	baseTabletType topodatapb.TabletType

	// actionSema is there to run only one action at a time.
	// This semaphore can be held for long periods of time (hours),
	// like in the case of a restore. This semaphore must be obtained
	// first before other mutexes.
	actionSema *semaphore.Weighted

	// mutex protects all the following fields (that start with '_'),
	// only hold the mutex to update the fields, nothing else.
	mutex sync.Mutex

	// _waitForGrantsComplete is a channel for waiting until the grants for all the mysql
	// users have been verified.
	_waitForGrantsComplete chan struct{}

	// _shardSyncChan is a channel for informing the shard sync goroutine that
	// it should wake up and recheck the tablet state, to make sure it and the
	// shard record are in sync.
	//
	// Call tm.notifyShardSync() instead of sending directly to this channel.
	_shardSyncChan chan struct{}

	// _shardSyncDone is a channel for waiting until the shard sync goroutine
	// has really finished after _shardSyncCancel was called.
	_shardSyncDone chan struct{}

	// _shardSyncCancel is the function to stop the background shard sync goroutine.
	_shardSyncCancel context.CancelFunc

	// _rebuildKeyspaceDone is a channel for waiting until the current keyspace
	// has been rebuilt
	_rebuildKeyspaceDone chan struct{}

	// _rebuildKeyspaceCancel is the function to stop a keyspace rebuild currently
	// in progress
	_rebuildKeyspaceCancel context.CancelFunc

	// _groupReplicationSyncCancel stops the group replication sync loop, and
	// _groupReplicationSyncDone is closed once it has stopped. Both are nil unless the loop runs.
	_groupReplicationSyncCancel context.CancelFunc
	_groupReplicationSyncDone   chan struct{}

	// groupReplicationRejoinSuspended is set by an explicit StopGroupReplication or
	// StopReplication, and keeps the group replication sync loop from making the tablet rejoin
	// its group until an explicit StartGroupReplication or StartReplication.
	groupReplicationRejoinSuspended atomic.Bool

	// groupReplicationPeers remembers what the tablet learned about the MySQL of the other
	// tablets of its shard, to identify the shard's voters in its group's view, and the
	// incarnation of the last group this tablet bootstrapped.
	groupReplicationPeers groupReplicationPeers
	// groupReplicationTopo remembers what the tablet last read from the topology about its
	// shard's durability policy, voters and tablets, for the group replication
	// RPCs that must not wait for a topology server that does not answer.
	groupReplicationTopo groupReplicationTopoCache
	// groupReplicationFence is what the fence check knows about the joins and bootstraps of the
	// tablet's MySQL, and about the fence it set (see groupReplicationFence).
	groupReplicationFence groupReplicationFence
	// groupReplicationRedoPending is set when the tablet became PRIMARY without serving, and so
	// without making MySQL writable and redoing its prepared transactions: the decision that lets it
	// serve does both (liftGroupReplicationFenceLocked).
	groupReplicationRedoPending atomic.Bool
	// groupReplicationDemoted is set by DemotePrimary on a PRIMARY tablet, and cleared by
	// UndoDemotePrimary and by any change of the tablet type: the sync loop does not make such a
	// tablet serve again, nor its MySQL writable, which only the caller of DemotePrimary decides.
	groupReplicationDemoted atomic.Bool

	// _lockTablesConnection is used to get and release the table read locks to pause replication
	_lockTablesConnection *dbconnpool.DBConnection
	_lockTablesTimer      *time.Timer
	// _isBackupRunning tells us whether there is a backup that is currently running
	_isBackupRunning bool

	// mysqlVersion caches the MySQL server version string. It has its own lock
	// (not tm.mutex) so reads never contend with unrelated TabletManager
	// operations. See getMySQLVersionString for why this is cached.
	mysqlVersion mysqlVersionCache
}

// shardLockUnavailableError reports that replication initialization left
// replication unchanged because acquiring the shard lock timed out. Other lock
// failures are not wrapped in it.
type shardLockUnavailableError struct{ cause error }

func (e *shardLockUnavailableError) Error() string { return e.cause.Error() }
func (e *shardLockUnavailableError) Cause() error  { return e.cause }

// BuildTabletFromInput builds a tablet record from input parameters.
func BuildTabletFromInput(alias *topodatapb.TabletAlias, port, grpcPort int32, db *dbconfigs.DBConfigs, collationEnv *collations.Environment) (*topodatapb.Tablet, error) {
	hostname := tabletHostname
	if hostname == "" {
		var err error
		hostname, err = netutil.FullyQualifiedHostname()
		if err != nil {
			return nil, err
		}
		log.Info("Using detected machine hostname, to change this, fix your machine network configuration or override it with --tablet-hostname.",
			slog.String("hostname", hostname),
			slog.String("tablet", topoproto.TabletAliasString(alias)),
		)
	} else {
		log.Info("Using hostname from --tablet-hostname flag.",
			slog.String("hostname", hostname),
			slog.String("tablet", topoproto.TabletAliasString(alias)),
		)
	}

	if initKeyspace == "" || initShard == "" {
		return nil, errors.New("init-keyspace and init-shard must be specified")
	}

	// parse and validate shard name
	shard, keyRange, err := topo.ValidateShardName(initShard)
	if err != nil {
		return nil, vterrors.Wrapf(err, "cannot validate shard name %v", initShard)
	}

	tabletType, err := topoproto.ParseTabletType(initTabletType)
	if err != nil {
		return nil, err
	}
	switch tabletType {
	case topodatapb.TabletType_SPARE, topodatapb.TabletType_REPLICA, topodatapb.TabletType_RDONLY, topodatapb.TabletType_EXPERIMENTAL:
	default:
		return nil, fmt.Errorf("invalid init-tablet-type %v; can only be REPLICA, RDONLY, EXPERIMENTAL or SPARE", tabletType)
	}

	buildTags, err := getBuildTags(servenv.AppVersion.ToStringMap(), skipBuildInfoTags)
	if err != nil {
		return nil, err
	}

	var charset collations.ID
	if db != nil && db.Charset != "" {
		charset, err = collationEnv.ParseConnectionCharset(db.Charset)
		if err != nil {
			return nil, err
		}
	} else {
		charset = collationEnv.DefaultConnectionCharset()
	}

	return &topodatapb.Tablet{
		Alias:    alias,
		Hostname: hostname,
		PortMap: map[string]int32{
			"vt":   port,
			"grpc": grpcPort,
		},
		Keyspace:             initKeyspace,
		Shard:                shard,
		KeyRange:             keyRange,
		Type:                 tabletType,
		DbNameOverride:       initDbNameOverride,
		Tags:                 mergeTags(buildTags, initTags),
		DefaultConnCollation: uint32(charset),
		TabletStartTime:      protoutil.TimeToProto(time.Now()),
		TabletShutdownTime:   nil,
	}, nil
}

func getBuildTags(buildTags map[string]string, skipTagsCSV string) (map[string]string, error) {
	if skipTagsCSV == "" {
		return buildTags, nil
	}

	skipTags := strings.Split(skipTagsCSV, ",")
	skippers := make([]func(string) bool, len(skipTags))
	for i, skipTag := range skipTags {
		if strings.HasPrefix(skipTag, "/") && strings.HasSuffix(skipTag, "/") && len(skipTag) > 1 {
			// regexp mode
			tagRegexp, err := regexp.Compile(skipTag[1 : len(skipTag)-1])
			if err != nil {
				return nil, err
			}

			skippers[i] = func(s string) bool {
				return tagRegexp.MatchString(s)
			}
		} else {
			skippers[i] = func(s string) bool {
				log.Warn("Checking build tag against skip tag", slog.String("build_tag", s), slog.String("skip_tag", skipTag))
				return s == skipTag
			}
		}
	}

	skippedTags := sets.New[string]()
	for tag := range buildTags {
		for _, skipFn := range skippers {
			if skipFn(tag) {
				skippedTags.Insert(tag)
				break
			}
		}
	}

	result := make(map[string]string, len(buildTags)-skippedTags.Len())
	for tag, val := range buildTags {
		if skippedTags.Has(tag) {
			continue
		}

		result[tag] = val
	}

	return result, nil
}

func mergeTags(a, b map[string]string) map[string]string {
	maxCap := len(a)
	if x := len(b); x > maxCap {
		maxCap = x
	}

	result := make(map[string]string, maxCap)
	maps.Copy(result, a)

	maps.Copy(result, b)

	return result
}

func setTabletTagsStats(tablet *topodatapb.Tablet) {
	statsTabletTags.ResetAll()
	for key, val := range tablet.Tags {
		statsTabletTags.Set([]string{key, val}, 1)
	}
}

// validateFlags returns an error when a tabletmanager flag has an invalid value.
func validateFlags() error {
	if demotePrimaryLockWaitTimeout < 0 {
		return vterrors.Errorf(vtrpc.Code_FAILED_PRECONDITION,
			"--demote-primary-lock-wait-timeout cannot be negative, got %v", demotePrimaryLockWaitTimeout)
	}

	return validateGroupReplicationFlags()
}

// Start starts the TabletManager.
func (tm *TabletManager) Start(tablet *topodatapb.Tablet, config *tabletenv.TabletConfig) error {
	if err := validateFlags(); err != nil {
		return err
	}

	defer func() {
		log.Info("TabletManager Start finished", slog.Duration("duration", time.Since(servenv.GetInitStartTime())))
	}()
	log.Info("TabletManager Start")
	tm.DBConfigs.DBName = topoproto.TabletDbName(tablet)
	tm.tabletAlias = tablet.Alias
	if tm.tmc == nil {
		tm.tmc = tmclient.NewTabletManagerClient()
	}

	// Check if there's an existing tablet record in topology and use it if flag is enabled
	if initTabletTypeLookup {
		ctx, cancel := context.WithTimeout(tm.BatchCtx, initTimeout)
		defer cancel()
		existingTablet, err := tm.TopoServer.GetTablet(ctx, tablet.Alias)
		if err != nil && !topo.IsErrType(err, topo.NoNode) {
			// Error other than "node doesn't exist" - return it
			return vterrors.Wrap(err, "--init-tablet-type-lookup is enabled but failed to get existing tablet record from topology, unable to determine tablet type during startup")
		}

		// If we found an existing tablet record, determine which type to use
		switch {
		case err != nil:
			// No existing tablet record found, use init-tablet-type
			log.Info("No existing tablet record found, using init-tablet-type", slog.String("init_tablet_type", tablet.Type.String()))
		case existingTablet.Type == topodatapb.TabletType_PRIMARY:
			// Don't set to PRIMARY yet - let checkPrimaryShip() validate and decide
			// checkPrimaryShip() has the logic to verify shard records and determine if this tablet should really be PRIMARY
			log.Info("Found existing tablet record with PRIMARY type, setting to REPLICA and allowing checkPrimaryShip() to validate")
			tablet.Type = topodatapb.TabletType_REPLICA
		case existingTablet.Type == topodatapb.TabletType_BACKUP || existingTablet.Type == topodatapb.TabletType_RESTORE:
			// Skip transient operational types (BACKUP, RESTORE)
			// These are temporary states that should not be preserved across restarts
			log.Info("Found existing tablet record with transient type, using init-tablet-type instead",
				slog.String("existing_tablet_type", existingTablet.Type.String()),
				slog.String("init_tablet_type", tablet.Type.String()),
			)
		default:
			// Safe to restore the type for non-PRIMARY, non-transient types
			log.Info("Found existing tablet record with --init-tablet-type-lookup enabled, using tablet type from topology instead of init-tablet-type",
				slog.String("existing_tablet_type", existingTablet.Type.String()),
				slog.String("init_tablet_type", tablet.Type.String()),
			)
			tablet.Type = existingTablet.Type
		}
	} else {
		log.Info("Using init-tablet-type", slog.String("init_tablet_type", tablet.Type.String()))
	}

	tm.tmState = newTMState(tm, tablet)
	tm.actionSema = semaphore.NewWeighted(1)
	tm._waitForGrantsComplete = make(chan struct{})

	tm.baseTabletType = tablet.Type

	// From here on Start spawns the keyspace rebuild, shard sync and shard
	// health monitor goroutines, which use the topo server. None of them may
	// outlive a failed Start: the caller is free to close the topo server as
	// soon as Start has returned. createKeyspaceShard can itself spawn the
	// keyspace rebuild and then fail, so this has to be in place before it.
	// (The mysql port lookup that checkMysql may spawn is not stopped here.)
	startSucceeded := false
	defer func() {
		if startSucceeded {
			return
		}
		tm.stopShardHealthMonitor()
		tm.stopShardSync()
		tm.stopRebuildKeyspace()
		// Stops a deferred replication initialization's watcher.
		tm.tmState.Close()
	}()

	ctx, cancel := context.WithTimeout(tm.BatchCtx, initTimeout)
	defer cancel()
	si, err := tm.createKeyspaceShard(ctx)
	if err != nil {
		return err
	}
	if err := tm.checkPrimaryShip(ctx, si); err != nil {
		return err
	}
	if err := tm.checkMysql(ctx); err != nil {
		return err
	}
	if err := tm.initTablet(ctx); err != nil {
		return err
	}

	err = tm.QueryServiceControl.InitDBConfig(&querypb.Target{
		Keyspace:   tablet.Keyspace,
		Shard:      tablet.Shard,
		TabletType: tablet.Type,
	}, tm.DBConfigs, tm.MysqlDaemon)
	if err != nil {
		return vterrors.Wrap(err, "failed to InitDBConfig")
	}
	tm.QueryServiceControl.RegisterQueryRuleSource(denyListQueryList)

	if tm.UpdateStream != nil {
		tm.UpdateStream.InitDBConfig(tm.DBConfigs)
		servenv.OnRun(tm.UpdateStream.RegisterService)
		servenv.OnTerm(tm.UpdateStream.Disable)
	}

	if tm.VREngine != nil {
		tm.VREngine.InitDBConfig(tm.DBConfigs)
		servenv.OnTerm(tm.VREngine.Close)
	}

	if tm.VDiffEngine != nil {
		tm.VDiffEngine.InitDBConfig(tm.DBConfigs)
		servenv.OnTerm(tm.VDiffEngine.Close)
	}

	// The following initializations don't need to be done
	// in any specific order.
	tm.startShardSync()
	tm.exportStats()
	servenv.OnRun(tm.registerTabletManager)

	// Start the shard-peer health monitor before the restore handling below,
	// which returns early when --restore-from-backup is set (even when there is
	// no backup and the tablet starts up empty). Wiring it here ensures tablets
	// that use --restore-from-backup still run the monitor.
	if trackShardTabletHealth {
		// Fail startup on an invalid configuration rather than silently running
		// without the monitor: an operator who opted in expects the shard health
		// reports (and the quorum protection built on them) to actually exist.
		if shardTabletHealthInterval <= 0 {
			return vterrors.Errorf(vtrpc.Code_FAILED_PRECONDITION,
				"--shard-tablet-health-interval must be positive when --track-shard-tablet-health is set, got %v",
				shardTabletHealthInterval)
		}
		keyspace := tablet.Keyspace
		shard := tablet.Shard
		listPeers := func(ctx context.Context) (map[string]*topo.TabletInfo, error) {
			return tm.TopoServer.GetTabletMapForShard(ctx, keyspace, shard)
		}
		// The shard record's PrimaryAlias is the authoritative current primary (the alias VTOrc
		// evaluates quorum for), so the monitor probes exactly that tablet rather than relying on
		// the possibly-lagging tablet-record Type.
		shardPrimaryAlias := func(ctx context.Context) (*topodatapb.TabletAlias, error) {
			si, err := tm.TopoServer.GetShard(ctx, keyspace, shard)
			if err != nil {
				return nil, err
			}
			return si.PrimaryAlias, nil
		}
		tm.shardHealthMonitor = newShardHealthMonitor(
			monitorPinger(tm.tmc),
			listPeers,
			shardPrimaryAlias,
			topoproto.TabletAliasString(tablet.Alias),
			shardTabletHealthInterval,
			// Ping timeout is decoupled from (and larger than) the interval: a momentarily slow but
			// alive primary should not accrue failures from a too-tight deadline, while a genuinely
			// dead vttablet fails fast (connection refused) regardless of the timeout.
			2*shardTabletHealthInterval,
		)
		// Let the monitor release the pooled ping connection of a peer that
		// leaves its probe set (e.g. a demoted primary): nothing will ping it
		// again, so nothing else would ever close it. Set before Start so the
		// refresh loop observes it without synchronization.
		if closer, ok := tm.tmc.(interface {
			CloseShardHealthPoolEntry(tablet *topodatapb.Tablet)
		}); ok {
			tm.shardHealthMonitor.evictPooledConn = closer.CloseShardHealthPoolEntry
		}
		tm.shardHealthMonitor.Start(tm.BatchCtx)
	}

	restoring, err := tm.handleRestore(tm.BatchCtx, config)
	if err != nil {
		return err
	}
	if restoring {
		// If restore was triggered, it will take care
		// of updating the tablet state and initializing replication.
		tm.startGroupReplicationSync()
		startSucceeded = true
		return nil
	}
	// We should be re-read the tablet from tabletManager and use the type specified there.
	// We shouldn't use the base tablet type directly, since the type could have changed to PRIMARY
	// earlier in tm.checkPrimaryShip code.
	_, err = tm.initializeReplicationUnlessShardLocked(ctx, logutil.NewConsoleLogger(), tm.Tablet().Type, nil)
	if err != nil {
		return err
	}

	// Make sure we have the correct privileges for the DBA user before we start the state manager.
	err = tm.waitForDBAGrants(config, mysqlctl.DbaGrantWaitTime)
	if err != nil {
		return err
	}
	tm.tmState.Open()
	tm.startGroupReplicationSync()

	startSucceeded = true
	return nil
}

// Close prepares a tablet for shutdown. First we check our tablet ownership and
// then prune the tablet topology entry of all post-init fields. This prevents
// stale identifiers from hanging around in topology.
func (tm *TabletManager) Close() {
	// The other OnClose hooks, which stop the query service and close MySQL,
	// run concurrently with this one. Cancel the watchers first, so they stop
	// and no new one starts; an admission already in progress can still
	// overlap those hooks. Waiting for them, and for the state's lock, happens
	// last, so that neither delays clearing the tablet record, whose shutdown
	// time tells VTOrc that the tablet was stopped rather than crashed.
	tm.tmState.cancel()
	tm.stopShardHealthMonitor()
	tm.stopGroupReplicationSync()

	// Stop the shard sync loop and wait for it to exit. We do this in Close()
	// rather than registering it as an OnTerm hook so the shard sync loop keeps
	// running during lame duck.
	tm.stopShardSync()
	tm.stopRebuildKeyspace()

	// cleanup initialized fields in the tablet entry
	f := func(tablet *topodatapb.Tablet) error {
		if err := topotools.CheckOwnership(tm.Tablet(), tablet); err != nil {
			return err
		}
		tablet.Hostname = ""
		tablet.MysqlHostname = ""
		tablet.PortMap = nil
		tablet.TabletStartTime = nil
		tablet.TabletShutdownTime = protoutil.TimeToProto(time.Now())
		return nil
	}

	updateCtx, updateCancel := context.WithTimeout(context.Background(), topo.RemoteOperationTimeout)
	defer updateCancel()

	if _, err := tm.TopoServer.UpdateTabletFields(updateCtx, tm.tabletAlias, f); err != nil {
		log.Warn("Failed to update tablet record, may contain stale identifiers", slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
	}

	tm.tmState.Close()
}

// Stop shuts down the tm. Normally this is not necessary, since we use
// servenv OnTerm and OnClose hooks to coordinate shutdown automatically,
// while taking lameduck into account. However, this may be useful for tests,
// when you want to clean up a tm immediately.
func (tm *TabletManager) Stop() {
	tm.stopShardHealthMonitor()
	tm.stopGroupReplicationSync()

	// Stop the shard sync loop and wait for it to exit. This needs to be done
	// here in addition to in Close() because tests do not call Close().
	tm.stopShardSync()
	tm.stopRebuildKeyspace()

	if tm.QueryServiceControl != nil {
		tm.QueryServiceControl.Stats().Stop()
	}

	if tm.UpdateStream != nil {
		tm.UpdateStream.Disable()
	}

	if tm.VREngine != nil {
		tm.VREngine.Close()
	}

	if tm.VDiffEngine != nil {
		tm.VDiffEngine.Close()
	}

	// Stop the watchers before closing MySQL, which they use.
	tm.tmState.Close()
	tm.MysqlDaemon.Close()
}

// stopShardHealthMonitor drains shard-peer health work on failed startup, shutdown, and test
// cleanup paths. It intentionally leaves tm.shardHealthMonitor set: FullStatus reads the field
// without synchronization and can run concurrently during lame-duck, so the field must be
// write-once. Calling snapshot() on a stopped monitor is safe; Stop() is idempotent.
func (tm *TabletManager) stopShardHealthMonitor() {
	if tm.shardHealthMonitor == nil {
		return
	}
	tm.shardHealthMonitor.Stop()
	// Stop() drains the ping/refresh loops but leaves the monitor's pooled connection to the primary
	// open in the tmclient; release it so it is not held until the whole tmclient is closed.
	if closer, ok := tm.tmc.(interface{ CloseShardHealthPool() }); ok {
		closer.CloseShardHealthPool()
	}
}

func (tm *TabletManager) createKeyspaceShard(ctx context.Context) (*topo.ShardInfo, error) {
	// mutex is needed because we set _shardInfo and _srvKeyspace
	tm.mutex.Lock()
	defer tm.mutex.Unlock()

	tablet := tm.Tablet()
	log.Info("Reading/creating keyspace and shard records", slog.String("keyspace", tablet.Keyspace), slog.String("shard", tablet.Shard))

	// Read the shard, create it if necessary.
	var shardInfo *topo.ShardInfo
	if err := tm.withRetry(ctx, "creating keyspace and shard", func() error {
		var err error
		shardInfo, err = tm.TopoServer.GetOrCreateShard(ctx, tablet.Keyspace, tablet.Shard)
		return err
	}); err != nil {
		return nil, vterrors.Wrap(err, "createKeyspaceShard: cannot GetOrCreateShard shard")
	}

	// Ensure that this tablet comes up with the sidecar database
	// name that is set for the keyspace.
	setSidecarDBName := func() error {
		ks, err := tm.TopoServer.GetKeyspace(ctx, tablet.Keyspace)
		if err != nil {
			return vterrors.Wrap(err, "createKeyspaceShard: cannot GetOrCreateShard shard")
		}
		// If the keyspace exists but this is the first tablet added, then
		// update the keyspace record to the default.
		if ks.SidecarDbName == "" {
			ks.SidecarDbName = sidecar.DefaultName
			getlockctx, cancel := context.WithTimeout(context.Background(), topo.RemoteOperationTimeout)
			defer cancel()
			lockctx, unlock, lockErr := tm.TopoServer.LockKeyspace(getlockctx, tablet.Keyspace, "Setting sidecar database name")
			if lockErr != nil {
				return vterrors.Wrap(lockErr, "createKeyspaceShard: cannot GetOrCreateShard shard")
			}
			err = tm.TopoServer.UpdateKeyspace(lockctx, ks)
			unlock(&lockErr)
			if err != nil {
				return vterrors.Wrap(err, "createKeyspaceShard: cannot GetOrCreateShard shard")
			}
			if lockErr != nil {
				return vterrors.Wrap(lockErr, "createKeyspaceShard: cannot GetOrCreateShard shard")
			}
		}
		// Have the tablet use the sidecar database that's set for the keyspace.
		sidecar.SetName(ks.SidecarDbName)
		return nil
	}
	if err := tm.withRetry(ctx, "setting sidecar database name", setSidecarDBName); err != nil {
		return nil, err
	}

	if err := tm.tmState.RefreshFromTopoInfo(ctx, shardInfo, nil); err != nil {
		return nil, err
	}

	// Rebuild keyspace if this the first tablet in this keyspace/cell
	srvKeyspace, err := tm.TopoServer.GetSrvKeyspace(ctx, tm.tabletAlias.Cell, tablet.Keyspace)
	switch {
	case err == nil:
		if err := tm.tmState.RefreshFromTopoInfo(ctx, nil, srvKeyspace); err != nil {
			return nil, err
		}
	case topo.IsErrType(err, topo.NoNode):
		var rebuildKsCtx context.Context
		rebuildKsCtx, tm._rebuildKeyspaceCancel = context.WithCancel(tm.BatchCtx)
		tm._rebuildKeyspaceDone = make(chan struct{})
		go tm.rebuildKeyspace(rebuildKsCtx, tm._rebuildKeyspaceDone, tablet.Keyspace, rebuildKeyspaceRetryInterval)
	default:
		return nil, vterrors.Wrap(err, "initKeyspaceShardTopo: failed to read SrvKeyspace")
	}

	// Rebuild vschema graph if this is the first tablet in this keyspace/cell.
	srvVSchema, err := tm.TopoServer.GetSrvVSchema(ctx, tm.tabletAlias.Cell)
	switch {
	case err == nil:
		// Check if vschema was rebuilt after the initial creation of the keyspace.
		if _, keyspaceExists := srvVSchema.GetKeyspaces()[tablet.Keyspace]; !keyspaceExists {
			if err := tm.TopoServer.RebuildSrvVSchema(ctx, []string{tm.tabletAlias.Cell}); err != nil {
				return nil, vterrors.Wrap(err, "initKeyspaceShardTopo: failed to RebuildSrvVSchema")
			}
		}
	case topo.IsErrType(err, topo.NoNode):
		// There is no SrvSchema in this cell at all, so we definitely need to rebuild.
		if err := tm.TopoServer.RebuildSrvVSchema(ctx, []string{tm.tabletAlias.Cell}); err != nil {
			return nil, vterrors.Wrap(err, "initKeyspaceShardTopo: failed to RebuildSrvVSchema")
		}
	default:
		return nil, vterrors.Wrap(err, "initKeyspaceShardTopo: failed to read SrvVSchema")
	}
	return shardInfo, nil
}

func (tm *TabletManager) stopRebuildKeyspace() {
	var doneChan <-chan struct{}

	tm.mutex.Lock()
	if tm._rebuildKeyspaceCancel != nil {
		tm._rebuildKeyspaceCancel()
	}
	doneChan = tm._rebuildKeyspaceDone
	tm.mutex.Unlock()

	if doneChan != nil {
		<-doneChan
	}
}

func (tm *TabletManager) rebuildKeyspace(ctx context.Context, done chan<- struct{}, keyspace string, retryInterval time.Duration) {
	var srvKeyspace *topodatapb.SrvKeyspace

	defer func() {
		log.Info("Keyspace rebuilt", slog.String("keyspace", keyspace))
		if ctx.Err() == nil {
			err := tm.tmState.RefreshFromTopoInfo(tm.BatchCtx, nil, srvKeyspace)
			if err != nil {
				log.Error("Error refreshing topo information", slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
			}
		}
		close(done)
	}()

	// RebuildKeyspace will fail until at least one tablet is up for every shard.
	firstTime := true
	var err error
	for {
		if ctx.Err() != nil {
			return
		}
		if !firstTime {
			// If keyspace was rebuilt by someone else, we can just exit.
			srvKeyspace, err = tm.TopoServer.GetSrvKeyspace(ctx, tm.tabletAlias.Cell, keyspace)
			if err == nil || ctx.Err() != nil {
				return
			}
		}
		err = topotools.RebuildKeyspace(ctx, logutil.NewConsoleLogger(), tm.TopoServer, keyspace, []string{tm.tabletAlias.Cell}, false)
		if err == nil {
			srvKeyspace, err = tm.TopoServer.GetSrvKeyspace(ctx, tm.tabletAlias.Cell, keyspace)
			if err == nil || ctx.Err() != nil {
				return
			}
		}
		if firstTime {
			log.Warn("rebuildKeyspace failed, will retry",
				slog.String("keyspace", keyspace),
				slog.Duration("retry_delay", retryInterval),
				slog.Any("error", err),
				slog.String("error_code", vterrors.Code(err).String()),
			)
		}
		firstTime = false
		select {
		case <-ctx.Done():
			return
		case <-time.After(retryInterval):
		}
	}
}

func (tm *TabletManager) checkPrimaryShip(ctx context.Context, si *topo.ShardInfo) error {
	if groupReplicationEnabled() {
		durability, err := tm.shardDurability(ctx)
		if err != nil {
			return err
		}
		if policy.IsGroupReplication(durability) {
			// The group, not the topology, decides which MySQL is writable: a PRIMARY record
			// may be stale. The tablet starts as a REPLICA, and the group replication sync loop
			// promotes it if its MySQL is the primary of its group.
			log.Info("Keyspace uses group replication, starting with the tablet type regardless of the shard record", slog.String("tablet_type", tm.Tablet().Type.String()))
			return nil
		}
	}
	if si.PrimaryAlias != nil && topoproto.TabletAliasEqual(si.PrimaryAlias, tm.tabletAlias) {
		// We're marked as primary in the shard record, which could mean the primary
		// tablet process was just restarted. However, we need to check if a new
		// primary is in the process of taking over. In that case, it will let us
		// know by forcibly updating the old primary's tablet record.
		oldTablet, err := tm.TopoServer.GetTablet(ctx, tm.tabletAlias)
		switch {
		case topo.IsErrType(err, topo.NoNode):
			// There's no existing tablet record, so we can assume
			// no one has left us a message to step down.
			log.Info("Shard primary alias matches, but there is no existing tablet record. Switching to primary with 'Now' as time")
			tm.tmState.UpdateTablet(func(tablet *topodatapb.Tablet) {
				tablet.Type = topodatapb.TabletType_PRIMARY
				// Update the primary term start time (current value is 0) because we
				// assume that we are actually the PRIMARY and in case of a tiebreak,
				// vtgate should prefer us.
				tablet.PrimaryTermStartTime = protoutil.TimeToProto(time.Now())
			})
		case err == nil:
			if oldTablet.Type == topodatapb.TabletType_PRIMARY {
				log.Info("Shard primary alias matches, and existing tablet agrees. Switching to primary with tablet's primary term start time.",
					slog.Time("primary_term_start_time", protoutil.TimeFromProto(oldTablet.PrimaryTermStartTime).UTC()),
				)
				// We're marked as primary in the shard record,
				// and our existing tablet record agrees.
				tm.tmState.UpdateTablet(func(tablet *topodatapb.Tablet) {
					tablet.Type = topodatapb.TabletType_PRIMARY
					tablet.PrimaryTermStartTime = oldTablet.PrimaryTermStartTime
				})
			} else {
				log.Warn("Shard primary alias matches, but existing tablet is not primary. Switching to primary with the shard's primary term start time.",
					slog.String("existing_tablet_type", oldTablet.Type.String()),
					slog.Time("primary_term_start_time", protoutil.TimeFromProto(si.PrimaryTermStartTime).UTC()),
				)
				tm.tmState.UpdateTablet(func(tablet *topodatapb.Tablet) {
					tablet.Type = topodatapb.TabletType_PRIMARY
					tablet.PrimaryTermStartTime = si.PrimaryTermStartTime
				})
			}
		default:
			return vterrors.Wrap(err, "InitTablet failed to read existing tablet record")
		}
	} else {
		oldTablet, err := tm.TopoServer.GetTablet(ctx, tm.tabletAlias)
		switch {
		case topo.IsErrType(err, topo.NoNode):
			// There's no existing tablet record, so there is nothing to do
		case err == nil:
			if oldTablet.Type == topodatapb.TabletType_PRIMARY {
				// Our existing tablet type is primary, but the shard record does not agree.
				// Only take over if our primary_term_start_time is after what is in the shard record
				oldPrimaryTermStartTime := oldTablet.GetPrimaryTermStartTime()
				currentShardTime := si.GetPrimaryTermStartTime()
				if oldPrimaryTermStartTime.After(currentShardTime) {
					log.Info("Shard primary alias does not match, but the tablet's primary term start time is newer. Switching to primary with tablet's primary term start time.",
						slog.Time("primary_term_start_time", protoutil.TimeFromProto(oldTablet.PrimaryTermStartTime).UTC()),
					)
					tm.tmState.UpdateTablet(func(tablet *topodatapb.Tablet) {
						tablet.Type = topodatapb.TabletType_PRIMARY
						tablet.PrimaryTermStartTime = oldTablet.PrimaryTermStartTime
					})
				} else {
					log.Info("Existing tablet type is primary, but the shard record has a different primary with a newer timestamp. Remaining a replica")
				}
			}
		default:
			return vterrors.Wrap(err, "InitTablet failed to read existing tablet record")
		}
	}
	return nil
}

func (tm *TabletManager) checkMysql(ctx context.Context) error {
	appConfig, err := tm.DBConfigs.AppWithDB().MysqlParams()
	if err != nil {
		return err
	}
	if appConfig.Host != "" {
		tm.tmState.UpdateTablet(func(tablet *topodatapb.Tablet) {
			tablet.MysqlHostname = appConfig.Host
			tablet.MysqlPort = int32(appConfig.Port)
		})
	} else {
		// Assume unix socket was specified and try to get the port from mysqld
		tm.tmState.UpdateTablet(func(tablet *topodatapb.Tablet) {
			tablet.MysqlHostname = tablet.Hostname
		})
		mysqlPort, err := tm.MysqlDaemon.GetMysqlPort(ctx)
		if err != nil {
			log.Warn("Cannot get current mysql port, will keep retrying",
				slog.Duration("retry_delay", mysqlPortRetryInterval),
				slog.Any("error", err),
				slog.String("error_code", vterrors.Code(err).String()),
			)
			go tm.findMysqlPort(mysqlPortRetryInterval)
		} else {
			tm.tmState.UpdateTablet(func(tablet *topodatapb.Tablet) {
				tablet.MysqlPort = mysqlPort
			})
		}
	}
	return nil
}

const portCheckTimeout = 5 * time.Second

func (tm *TabletManager) getMysqlPort() (int32, error) {
	ctx, cancel := context.WithTimeout(context.Background(), portCheckTimeout)
	defer cancel()
	return tm.MysqlDaemon.GetMysqlPort(ctx)
}

func (tm *TabletManager) findMysqlPort(retryInterval time.Duration) {
	for {
		time.Sleep(retryInterval)
		mport, err := tm.getMysqlPort()
		if err != nil || mport == 0 {
			continue
		}
		log.Info("Identified mysql port", slog.Int("mysql_port", int(mport)))
		tm.tmState.SetMysqlPort(mport)
		return
	}
}

// redoPreparedTransactionsAndSetReadWrite redoes prepared transactions in read-only mode.
// We turn off super read only mode, and then redo the transactions. Finally, we turn off read-only mode to allow for further traffic.
// It refuses to make an active group replication member that is not the group primary writable.
func (tm *TabletManager) redoPreparedTransactionsAndSetReadWrite(ctx context.Context) error {
	if err := tm.checkGroupAllowsReadWrite(ctx); err != nil {
		return err
	}
	_, err := tm.MysqlDaemon.SetSuperReadOnly(ctx, false)
	if err != nil {
		// Ignore the error if the sever doesn't support super read only variable.
		// We should just redo the preapred transactions before we set it to read-write.
		if sqlErr, ok := errors.AsType[*sqlerror.SQLError](err); ok && sqlErr.Number() == sqlerror.ERUnknownSystemVariable {
			log.Warn("server does not know about super_read_only, continuing anyway...")
		} else {
			return err
		}
	}
	tm.QueryServiceControl.RedoPreparedTransactions()
	err = tm.MysqlDaemon.SetReadOnly(ctx, false)
	return err
}

func (tm *TabletManager) initTablet(ctx context.Context) error {
	tablet := tm.Tablet()
	err := tm.TopoServer.CreateTablet(ctx, tablet)
	switch {
	case err == nil:
		// It worked, we're good.
	case topo.IsErrType(err, topo.NodeExists):
		// The node already exists, will just try to update
		// it. So we read it first.
		oldTablet, err := tm.TopoServer.GetTablet(ctx, tablet.Alias)
		if err != nil {
			return vterrors.Wrap(err, "initTablet failed to read existing tablet record")
		}

		// Sanity check the keyspace and shard
		if oldTablet.Keyspace != tablet.Keyspace || oldTablet.Shard != tablet.Shard {
			return fmt.Errorf("initTablet failed because existing tablet keyspace and shard %v/%v differ from the provided ones %v/%v", oldTablet.Keyspace, oldTablet.Shard, tablet.Keyspace, tablet.Shard)
		}

		// Update ShardReplication in any case, to be sure.  This is
		// meant to fix the case when a Tablet record was created, but
		// then the ShardReplication record was not (because for
		// instance of a startup timeout). Upon running this code
		// again, we want to fix ShardReplication.
		if updateErr := topo.UpdateTabletReplicationData(ctx, tm.TopoServer, tablet); updateErr != nil {
			log.Error("UpdateTabletReplicationData failed",
				slog.String("tablet", topoproto.TabletAliasString(tablet.Alias)),
				slog.Any("error", updateErr),
				slog.String("error_code", vterrors.Code(updateErr).String()),
			)
			return vterrors.Wrap(updateErr, "UpdateTabletReplicationData failed")
		}
		log.Info("Successfully updated tablet replication data", slog.String("tablet", topoproto.TabletAliasString(tablet.Alias)))

		// Then overwrite everything, ignoring version mismatch.
		if err := tm.TopoServer.UpdateTablet(ctx, topo.NewTabletInfo(tablet, nil)); err != nil {
			return vterrors.Wrap(err, "UpdateTablet failed")
		}
	default:
		return vterrors.Wrap(err, "CreateTablet failed")
	}
	return nil
}

func (tm *TabletManager) handleRestore(ctx context.Context, config *tabletenv.TabletConfig) (bool, error) {
	// Sanity check for inconsistent flags
	if tm.Cnf == nil && (restoreFromBackup || restoreWithClone) {
		return false, errors.New("you cannot enable --restore-from-backup or --restore-with-clone without a my.cnf file")
	}
	if restoreFromBackup && restoreWithClone {
		return false, errors.New("--restore-from-backup and --restore-with-clone are mutually exclusive")
	}
	if len(restoreFromBackupAllowedEngines) > 0 && restoreWithClone {
		return false, errors.New("--restore-from-backup-allowed-engines and --restore-with-clone are mutually exclusive")
	}
	if restoreFromBackupTsStr != "" && restoreWithClone {
		return false, errors.New("--restore-from-backup-ts and --restore-with-clone are mutually exclusive")
	}
	if restoreToPos != "" && restoreWithClone {
		return false, errors.New("--restore-to-pos and --restore-with-clone are mutually exclusive")
	}
	if restoreToTimestampStr != "" && restoreWithClone {
		return false, errors.New("--restore-to-timestamp and --restore-with-clone are mutually exclusive")
	}
	if restoreToTimestampStr != "" && restoreToPos != "" {
		return false, errors.New("--restore-to-timestamp and --restore-to-pos are mutually exclusive")
	}

	if !restoreFromBackup && !restoreWithClone {
		return false, nil
	}

	// Restore in the background
	go func() {
		logger := logutil.NewConsoleLogger()
		if err := tm.restoreAtStartup(ctx, logger); err != nil {
			log.Error("Restore at startup failed", slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
			os.Exit(1)
		}

		// Make sure we have the correct privileges for the DBA user before we start the state manager.
		err := tm.waitForDBAGrants(config, mysqlctl.DbaGrantWaitTime)
		if err != nil {
			log.Error("Failed waiting for DBA grants", slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
			os.Exit(1)
		}

		// Open the state manager after restore is done.
		tm.tmState.Open()
	}()

	return true, nil
}

// waitForDBAGrants waits for DBA user to have the required privileges to function properly.
func (tm *TabletManager) waitForDBAGrants(config *tabletenv.TabletConfig, waitTime time.Duration) (err error) {
	// We should close the _waitForGrantsComplete channel in the end to signify that the wait for dba grants has completed.
	defer func() {
		if err == nil {
			close(tm._waitForGrantsComplete)
		}
	}()
	// We don't wait for grants if the tablet is externally managed. Permissions
	// are then the responsibility of the DBA.
	if config == nil || config.DB.HasGlobalSettings() || waitTime == 0 {
		return nil
	}
	return tm.MysqlDaemon.WaitForDBAGrants(context.Background(), waitTime)
}

func (tm *TabletManager) exportStats() {
	tablet := tm.Tablet()
	statsKeyspace.Set(tablet.Keyspace)
	statsShard.Set(tablet.Shard)
	statsTabletType.Set(topoproto.TabletTypeLString(tm.tmState.tablet.Type))
	statsTabletTypeCount.Add(topoproto.TabletTypeLString(tm.tmState.tablet.Type), 1)
	if key.KeyRangeIsPartial(tablet.KeyRange) {
		statsKeyRangeStart.Set(hex.EncodeToString(tablet.KeyRange.Start))
		statsKeyRangeEnd.Set(hex.EncodeToString(tablet.KeyRange.End))
	}
	statsAlias.Set(topoproto.TabletAliasString(tablet.Alias))
	setTabletTagsStats(tablet)
}

// withRetry will exponentially back off and retry a function upon
// failure, until the context is Done(), or the function returned with
// no error. We use this at startup with a context timeout set to the
// value of the init-timeout flag, so we can try to modify the
// topology over a longer period instead of dying right away.
func (tm *TabletManager) withRetry(ctx context.Context, description string, work func() error) error {
	backoff := 1 * time.Second
	for {
		err := work()
		if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}

		log.Warn("operation failed, backing off before retrying",
			slog.String("operation", description),
			slog.Any("error", err),
			slog.String("error_code", vterrors.Code(err).String()),
			slog.Duration("retry_delay", backoff),
		)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
			// Exponential backoff with 1.3 as a factor,
			// and randomized down by at most 20
			// percent. The generated time series looks
			// good.
			f := float64(backoff) * 1.3
			f -= f * 0.2 * rand.Float64()
			backoff = time.Duration(f)
		}
	}
}

// Tablet reads the stored Tablet from the tm.
func (tm *TabletManager) Tablet() *topodatapb.Tablet {
	return tm.tmState.Tablet()
}

// DeniedTables returns the list of currently denied tables.
func (tm *TabletManager) DeniedTables() []string {
	return tm.tmState.DeniedTables()
}

// hookExtraEnv returns the map to pass to local hooks
func (tm *TabletManager) hookExtraEnv() map[string]string {
	tablet := tm.Tablet()

	return map[string]string{
		"TABLET_ALIAS": topoproto.TabletAliasString(tm.tabletAlias),
		"KEYSPACE":     tablet.Keyspace,
		"SHARD":        tablet.Shard,
	}
}

const replicationInitializationPrimaryStatusTimeout = 2 * time.Second

// replicationInitializationLockRetryInterval is the pause between attempts to
// take a held shard lock.
const replicationInitializationLockRetryInterval = 100 * time.Millisecond

// lockReplicationInitialization takes the shard lock without waiting in the
// lock's queue, retrying for replicationInitLockWait while it is
// held. Each attempt has its own topo.RemoteOperationTimeout, and the first
// one always runs to completion, so a slow topology server costs only its
// round trips and is not mistaken for a held lock.
func (tm *TabletManager) lockReplicationInitialization(ctx context.Context) (context.Context, func(*error), error) {
	tablet := tm.Tablet()
	msg := fmt.Sprintf("cannot initialize replication for %s/%s; replication has not been changed", tablet.Keyspace, tablet.Shard)
	deadline := time.Now().Add(replicationInitLockWait)
	// A wait that ran into the caller's deadline would fail initialization
	// instead of deferring it. Leave a budget for the last attempt, which can
	// start just before the deadline below, and one for the fence before a
	// deferral or for the work under the lock.
	if d, ok := ctx.Deadline(); ok && d.Add(-2*topo.RemoteOperationTimeout).Before(deadline) {
		deadline = d.Add(-2 * topo.RemoteOperationTimeout)
	}
	for {
		lockedCtx, unlock, err := tm.TopoServer.LockShard(ctx, tablet.Keyspace, tablet.Shard, "initialize replication",
			topo.WithType(topo.NonBlocking), topo.WithAcquireTimeout(topo.RemoteOperationTimeout))
		switch {
		case err == nil:
			return lockedCtx, unlock, nil
		case ctx.Err() != nil:
			return nil, nil, vterrors.Wrap(ctx.Err(), msg)
		case topo.IsErrType(err, topo.NodeExists) && time.Now().Before(deadline):
			select {
			case <-ctx.Done():
				return nil, nil, vterrors.Wrap(ctx.Err(), msg)
			case <-time.After(replicationInitializationLockRetryInterval):
			}
		case topo.IsErrType(err, topo.NodeExists), topo.IsErrType(err, topo.Timeout):
			err = vterrors.Errorf(vtrpc.Code_DEADLINE_EXCEEDED, "timed out acquiring the shard lock: %v", err)
			return nil, nil, &shardLockUnavailableError{vterrors.Wrap(err, msg)}
		default:
			return nil, nil, vterrors.Wrap(err, msg)
		}
	}
}

// restoreAtStartup restores as --restore-from-backup or --restore-with-clone
// asks. A vttablet that restarts after a restore finds data and does not
// restore again: it then initializes replication only when none is configured,
// as a restore that deferred replication initialization leaves it, and as a
// former primary has it. Configured replication, including one that a
// point-in-time restore disabled, is left alone.
func (tm *TabletManager) restoreAtStartup(ctx context.Context, logger logutil.Logger) (retErr error) {
	// Parse the flags before checking for data, so a bad value fails every
	// start, as on main.
	// Zero date will cause us to use the latest, which is the default
	backupTime := time.Time{}
	restoreToTimestamp := time.Time{}
	if restoreFromBackup {
		// Or if a backup timestamp was specified then we use the last backup taken at or before that time
		if restoreFromBackupTsStr != "" {
			var err error
			backupTime, err = time.Parse(mysqlctl.BackupTimestampFormat, restoreFromBackupTsStr)
			if err != nil {
				return vterrors.Errorf(vtrpc.Code_INVALID_ARGUMENT, "RestoreFromBackup failed: unable to parse the backup timestamp value provided of '%s'", restoreFromBackupTsStr)
			}
		}
		if restoreToTimestampStr != "" {
			var err error
			restoreToTimestamp, err = mysqlctl.ParseRFC3339(restoreToTimestampStr)
			if err != nil {
				return vterrors.Errorf(vtrpc.Code_INVALID_ARGUMENT, "RestoreFromBackup failed: unable to parse the --restore-to-timestamp value provided of '%s': %v", restoreToTimestampStr, err)
			}
		}
	}
	if restoreToPos == "" && restoreToTimestampStr == "" {
		restore, err := mysqlctl.ShouldRestore(ctx, logger, tm.Cnf, tm.MysqlDaemon, topoproto.TabletDbName(tm.Tablet()), false)
		if err == nil && !restore {
			// Start has returned, so the tablet may serve RPCs already: hold
			// the action lock, as a restore does.
			if err := tm.lock(ctx); err != nil {
				return err
			}
			// As a restore does, run the hook after unlocking, with this
			// branch's error.
			startTime := time.Now()
			defer func() { tm.invokeRestoreDoneHook(startTime, retErr, "") }()
			defer tm.unlock()
			// Without the status, replication may be configured: do not
			// initialize.
			statusCtx, cancel := context.WithTimeout(ctx, topo.RemoteOperationTimeout)
			_, err := tm.MysqlDaemon.ReplicationStatus(statusCtx)
			cancel()
			if err == nil {
				logger.Info("Replication is configured, leaving it as it is")
				return nil
			}
			if !errors.Is(err, mysql.ErrNotReplica) {
				return vterrors.Wrap(err, "cannot read the replication status")
			}
			if _, err := tm.initializeReplicationUnlessShardLocked(ctx, logger, tm.Tablet().Type, nil); err != nil {
				return vterrors.Wrap(err, "failed to initialize replication")
			}
			return nil
		}
	}
	switch {
	case restoreFromBackup:
		// restoreFromBackup will just be a regular action
		// (same as if it was triggered remotely)
		if err := tm.RestoreBackup(ctx, logger, waitForBackupInterval, false /* deleteBeforeRestore */, backupTime, restoreToTimestamp, restoreToPos, restoreFromBackupAllowedEngines, mysqlShutdownTimeout); err != nil {
			return vterrors.Wrap(err, "RestoreFromBackup failed")
		}
	case restoreWithClone:
		if err := tm.restoreFromClone(ctx, logger, false /*deleteBeforeRestore*/); err != nil {
			return vterrors.Wrap(err, "restoreFromClone failed")
		}
	}
	return nil
}

// replicationInitWatchInterval is the wait between checks of a deferred
// replication initialization.
const replicationInitWatchInterval = time.Second

// initializeReplicationUnlessShardLocked initializes replication unless the
// shard lock is unavailable. In that case replication is left unchanged, a
// former primary is fenced, and non-primary types do not serve queries until
// replication runs from the shard primary: VTOrc, a reparent or an operator
// starts it. After a restore, restored is the restored position, otherwise nil:
// the replica then serves only once replication applies past it, as a restore
// that initializes replication waits for.
func (tm *TabletManager) initializeReplicationUnlessShardLocked(ctx context.Context, logger logutil.Logger, tabletType topodatapb.TabletType, restored *replication.Position) (string, error) {
	primaryPos, err := tm.initializeReplication(ctx, tabletType)
	if _, ok := errors.AsType[*shardLockUnavailableError](err); ok {
		// A commit waiting for semi-sync acknowledgements would keep a former
		// primary writable, and VTOrc's repair would hold the shard lock behind
		// it. The fence releases the commit, which recovery's errant GTID check
		// then rejects, and makes the tablet reject writes. A failed fence fails
		// initialization, as under the lock: that check misses a commit that a
		// later repoint releases.
		fenceCtx, cancel := context.WithTimeout(ctx, topo.RemoteOperationTimeout)
		fenced, fenceErr := tm.fenceFormerPrimary(fenceCtx)
		cancel()
		if fenceErr != nil {
			return "", vterrors.Wrapf(fenceErr, "cannot fence a former primary before deferring replication initialization (%v)", err)
		}
		if fenced {
			logger.Info("fenced a former primary before deferring replication initialization")
		}
		logger.Warn("deferring replication initialization, staying out of rotation until replication runs from the shard primary", slog.Any("error", err))
		id := tm.tmState.deferReplicationInit(ctx, err, restored)
		tm.tmState.goWatch(func(ctx context.Context) { tm.watchReplicationInit(ctx, id) })
		return "", nil
	}
	return primaryPos, err
}

// watchReplicationInit checks the deferred replication initialization id until
// it ends or ctx is done.
func (tm *TabletManager) watchReplicationInit(ctx context.Context, id uint64) {
	var lastErr string
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(replicationInitWatchInterval):
		}
		ended, err := tm.admitDeferredReplicationInit(ctx, id)
		if ended || ctx.Err() != nil {
			// A canceled check says nothing about replication.
			return
		}
		if err == nil {
			continue
		}
		key := err.Error()
		if errant, ok := errors.AsType[*errantGTIDsError](err); ok {
			// The positions in the message change with every transaction.
			key = errant.errant
		}
		if key == lastErr {
			continue
		}
		lastErr = key
		tm.tmState.setReplicationInitError(ctx, id, err)
		log.Info("Deferred replication initialization is waiting", slog.Any("error", err))
	}
}

// admitDeferredReplicationInit ends the deferred replication initialization id
// if the tablet is the primary, or if replication runs from the shard primary,
// and reports whether id is no longer pending. It changes no replication and
// takes no lock: whatever started replication, VTOrc, a reparent or an
// operator, chose and checked its source. The error says why the replica still
// waits.
//
// Admission is a one-time check of a sample: replication can stop or change
// source right after it. From then on, the replica's health check and
// reparents govern it, as for a replica that never deferred.
func (tm *TabletManager) admitDeferredReplicationInit(ctx context.Context, id uint64) (bool, error) {
	// A primary does not replicate. The type is checked under the same lock
	// as the deferral, so a primary demoted since is not admitted.
	if tm.tmState.endReplicationInit(ctx, id, true) || !tm.tmState.isPendingReplicationInit(id) {
		// Ended here, or by a later deferral or a restore.
		return true, nil
	}
	tablet := tm.Tablet()
	switch tablet.Type {
	case topodatapb.TabletType_RESTORE:
		return false, vterrors.New(vtrpc.Code_UNAVAILABLE, "waiting for the restore to finish")
	case topodatapb.TabletType_BACKUP:
		return false, vterrors.New(vtrpc.Code_UNAVAILABLE, "waiting for the backup to finish")
	}
	ctx, cancel := context.WithTimeout(ctx, topo.RemoteOperationTimeout)
	defer cancel()
	status, err := tm.MysqlDaemon.ReplicationStatus(ctx)
	if errors.Is(err, mysql.ErrNotReplica) {
		return false, vterrors.New(vtrpc.Code_UNAVAILABLE, "replication is not configured")
	}
	if err != nil {
		return false, err
	}
	// IOHealthy would also accept a receiver that is still connecting.
	if !status.Running() {
		return false, vterrors.New(vtrpc.Code_UNAVAILABLE, "replication is not running")
	}
	primary, err := topotools.GetShardPrimaryForTablet(ctx, tm.TopoServer, tablet)
	if err != nil {
		return false, err
	}
	if status.SourceHost != primary.MysqlHostname || status.SourcePort != primary.MysqlPort {
		return false, vterrors.Errorf(vtrpc.Code_UNAVAILABLE, "replication runs from %s, not from the shard primary %s (%s)",
			netutil.JoinHostPort(status.SourceHost, status.SourcePort), topoproto.TabletAliasString(primary.Alias), netutil.JoinHostPort(primary.MysqlHostname, primary.MysqlPort))
	}
	// Initialization would also have refused errant GTIDs.
	primaryStatus, err := tm.checkNoErrantGTIDs(ctx, primary.Tablet)
	if err != nil {
		return false, err
	}
	// A restore that initializes replication waits until replication applies
	// past the restored position, unless the primary is still there.
	if restored := tm.tmState.replicationInitRestoredPosition(id); restored != nil && status.Position.Equal(*restored) {
		primaryPos, err := replication.DecodePosition(primaryStatus.Position)
		if err != nil {
			return false, err
		}
		if !primaryPos.Equal(*restored) {
			return false, vterrors.New(vtrpc.Code_UNAVAILABLE, "waiting for replication to apply past the restored position")
		}
	}
	// This ends only this deferral, and not while a restore or a backup that
	// started after the checks above runs.
	if tm.tmState.endReplicationInit(ctx, id, false) {
		log.Info("Replication runs from the shard primary; the replica returns to rotation")
	}
	return !tm.tmState.isPendingReplicationInit(id), nil
}

// replicaSemiSyncAction returns the semi-sync action that the shard's
// durability policy requires for this tablet as a tabletType replica of
// primary.
func (tm *TabletManager) replicaSemiSyncAction(ctx context.Context, primary *topodatapb.Tablet, tabletType topodatapb.TabletType) (SemiSyncAction, error) {
	tablet := tm.Tablet()
	durabilityName, err := tm.TopoServer.GetShardDurability(ctx, tablet.Keyspace, tablet.Shard)
	if err != nil {
		return SemiSyncActionNone, vterrors.Wrapf(err, "cannot read the durability policy of shard %v/%v", tablet.Keyspace, tablet.Shard)
	}
	log.Info("Getting a new durability policy", slog.String("durability_policy", durabilityName))
	durability, err := policy.GetDurabilityPolicy(durabilityName)
	if err != nil {
		return SemiSyncActionNone, vterrors.Wrapf(err, "cannot get durability policy %v", durabilityName)
	}
	// The policy depends on the type this tablet replicates as.
	tablet.Type = tabletType
	return tm.convertBoolToSemiSyncAction(ctx, policy.IsReplicaSemiSync(durability, primary, tablet))
}

// checkNoErrantGTIDs returns the status of primary after checking that this
// tablet has executed no transaction that primary lacks. A tablet with such an
// errant GTID must not enter the replication graph.
func (tm *TabletManager) checkNoErrantGTIDs(ctx context.Context, primary *topodatapb.Tablet) (*replicationdatapb.PrimaryStatus, error) {
	replicaPos, err := tm.MysqlDaemon.PrimaryPosition(ctx)
	if err != nil {
		return nil, err
	}

	// Bound the probe so a dead primary does not keep the shard lock held.
	statusCtx, statusCancel := context.WithTimeout(ctx, replicationInitializationPrimaryStatusTimeout)
	primaryStatus, err := tm.tmc.PrimaryStatus(statusCtx, primary)
	statusCancel()
	if err != nil {
		return nil, err
	}
	primaryPosition, err := replication.DecodePosition(primaryStatus.Position)
	if err != nil {
		return nil, err
	}
	primarySid, err := replication.ParseSID(primaryStatus.ServerUuid)
	if err != nil {
		return nil, err
	}
	errantGtid, err := replication.ErrantGTIDsOnReplica(replicaPos, primaryPosition, primarySid)
	if err != nil {
		return nil, err
	}
	if errantGtid != "" {
		return nil, &errantGTIDsError{
			errant: errantGtid,
			error:  vterrors.New(vtrpc.Code_FAILED_PRECONDITION, fmt.Sprintf("Errant GTID detected - %s; Primary GTID - %s, Replica GTID - %s", errantGtid, primaryPosition, replicaPos.String())),
		}
	}
	return primaryStatus, nil
}

// errantGTIDsError reports GTIDs that this tablet has executed and the primary
// lacks.
type errantGTIDsError struct {
	errant string
	error
}

func (e *errantGTIDsError) Cause() error { return e.error }

// fenceRevertTimeout bounds fenceFormerPrimary's revert after a failure, which
// runs after the caller's deadline when that deadline caused the failure.
const fenceRevertTimeout = 2 * time.Second

// fenceFormerPrimary fences writes on a mysqld with source-side semi-sync
// enabled, as a former primary has. Its commits waiting for acknowledgements
// reach gtid_executed only once released, so when it returns true the caller
// must repeat its errant GTID check. The applier's commits can wait too, so
// a caller that stops replication must fence first.
func (tm *TabletManager) fenceFormerPrimary(ctx context.Context) (_ bool, err error) {
	source, replica, err := tm.MysqlDaemon.ReadSemiSyncEnabled(ctx)
	if err != nil || !source {
		return false, err
	}
	defer func() {
		if err == nil {
			return
		}
		// Re-enable source-side semi-sync, so that the next attempt fences
		// again instead of validating while released commits may still be
		// finishing.
		revertCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), fenceRevertTimeout)
		defer cancel()
		if revertErr := tm.MysqlDaemon.SetSemiSyncEnabled(revertCtx, true, replica); revertErr != nil {
			log.Warn("Failed to re-enable source-side semi-sync after a failed fence", slog.Any("error", revertErr))
		}
	}()
	// Release the waiting commits first: enabling super_read_only waits for
	// commits in progress, and they would never finish.
	log.Info("Disabling source-side semi-sync and enabling super_read_only before replicating")
	if err := tm.MysqlDaemon.SetSemiSyncEnabled(ctx, false, replica); err != nil {
		return false, err
	}
	// Enabling super_read_only waits for the released commits to finish and
	// rejects new ones.
	if _, err := tm.MysqlDaemon.SetSuperReadOnly(ctx, true); err != nil {
		if sqlErr, ok := errors.AsType[*sqlerror.SQLError](err); !ok || sqlErr.Number() != sqlerror.ERUnknownSystemVariable {
			return false, err
		}
		log.Warn("server does not know about super_read_only, continuing anyway...")
	}
	return true, nil
}

// initializeReplication is used to initialize the replication when the tablet starts.
// It returns the current primary tablet for use externally
func (tm *TabletManager) initializeReplication(ctx context.Context, tabletType topodatapb.TabletType) (_ string, err error) {
	// If active reparents are disabled, we do not touch replication.
	// There is nothing to do
	if mysqlctl.DisableActiveReparents {
		return "", nil
	}

	// If the desired tablet type is primary, then we shouldn't be setting our replication source.
	// So there is nothing to do.
	if tabletType == topodatapb.TabletType_PRIMARY {
		return "", nil
	}

	if groupReplicationEnabled() {
		// A voting member of a group joins the group instead of replicating from the primary.
		voter, err := tm.isGroupReplicationVoter(ctx)
		if err != nil {
			return "", err
		}
		if voter {
			tm.initializeGroupReplication(ctx)
			return "", nil
		}
		// A tablet that is not a voter replicates asynchronously from the primary, unless its
		// MySQL is still an active member of a group: configuring the default channel would
		// break it, and removing a member from its group is VTOrc's decision.
		status, err := tm.groupReplicationStatus(ctx)
		if err != nil {
			return "", err
		}
		if mysql.IsGroupMemberActive(status) {
			log.Warn("MySQL is an active group replication member, but the tablet is not a voter of its shard's group: leaving its replication as it is",
				slog.String("group", status.GroupName),
				slog.String("state", status.MemberState),
				slog.String("role", status.MemberRole))
			return "", nil
		}
	}

	// Avoid contending with shard operations when no receiver will be started.
	tablet := tm.Tablet()
	si, err := tm.TopoServer.GetShard(ctx, tablet.Keyspace, tablet.Shard)
	if err != nil {
		return "", vterrors.Wrap(err, "cannot read shard")
	}
	if si.PrimaryAlias == nil {
		log.Warn("cannot start replication during initialization: shard has no primary.", slog.String("keyspace", tablet.Keyspace), slog.String("shard", tablet.Shard))
		return "", nil
	}
	if topoproto.TabletAliasEqual(si.PrimaryAlias, tablet.Alias) {
		log.Warn("cannot start replication during initialization: primary in shard record still points to this tablet.")
		return "", nil
	}
	ctx, unlock, err := tm.lockReplicationInitialization(ctx)
	if err != nil {
		return "", err
	}
	defer unlock(&err)
	ctx, cancel := context.WithTimeout(ctx, topo.RemoteOperationTimeout)
	defer cancel()
	return tm.initializeReplicationLocked(ctx, tabletType)
}

// initializeReplicationLocked runs with the shard lock held from source selection
// through receiver startup, so it cannot undo a reparent's receiver revocation.
func (tm *TabletManager) initializeReplicationLocked(ctx context.Context, tabletType topodatapb.TabletType) (string, error) {
	tablet := tm.Tablet()
	// Read the shard to find the current primary, and its location.
	si, err := tm.TopoServer.GetShard(ctx, tablet.Keyspace, tablet.Shard)
	if err != nil {
		return "", vterrors.Wrap(err, "cannot read shard")
	}
	if si.PrimaryAlias == nil {
		// There's no primary. This is fine, since there might be no primary currently
		log.Warn("cannot start replication during initialization: shard has no primary.", slog.String("keyspace", tablet.Keyspace), slog.String("shard", tablet.Shard))
		return "", nil
	}
	if topoproto.TabletAliasEqual(si.PrimaryAlias, tablet.Alias) {
		// We used to be the primary before we got restarted,
		// and no other primary has been elected in the meantime.
		// There isn't anything to do here either.
		log.Warn("cannot start replication during initialization: primary in shard record still points to this tablet.")
		return "", nil
	}
	// Fence a former primary as soon as the shard record names another
	// primary, before reading it or its status, as a deferral does: the
	// fence releases a commit waiting for acknowledgements, which the errant
	// GTID checks below then see, and with source-side semi-sync on, the
	// applier's commit can itself wait until the fence disables it.
	if _, err := tm.fenceFormerPrimary(ctx); err != nil {
		return "", err
	}
	currentPrimary, err := tm.TopoServer.GetTablet(ctx, si.PrimaryAlias)
	if err != nil {
		return "", vterrors.Wrapf(err, "cannot read primary tablet %v", si.PrimaryAlias)
	}

	// If using semi-sync, we need to enable it before connecting to primary.
	semiSyncAction, err := tm.replicaSemiSyncAction(ctx, currentPrimary.Tablet, tabletType)
	if err != nil {
		return "", err
	}

	// Set primary and start replication.
	if currentPrimary.MysqlHostname == "" {
		log.Warn("primary tablet in the shard record does not have mysql hostname specified, possibly because that tablet has been shut down.")
		return "", nil
	}

	if _, err := tm.checkNoErrantGTIDs(ctx, currentPrimary.Tablet); err != nil {
		return "", err
	}

	// Check again once nothing else can commit: STOP REPLICA waits for the
	// applier's transaction in progress.
	if err := tm.MysqlDaemon.StopReplication(ctx, tm.hookExtraEnv()); err != nil {
		return "", vterrors.Wrap(err, "failed to stop replication")
	}
	primaryStatus, err := tm.checkNoErrantGTIDs(ctx, currentPrimary.Tablet)
	if err != nil {
		return "", err
	}
	// Check the lock after the waits above, just before acknowledging and
	// connecting to the source. It is not a fencing token: the lock lease
	// can still expire after it.
	if err := topo.CheckShardLocked(ctx, tablet.Keyspace, tablet.Shard); err != nil {
		return "", err
	}
	// Change semi-sync only after validating the source, but before the
	// receiver connects to it.
	if err := tm.fixSemiSync(ctx, tabletType, semiSyncAction); err != nil {
		return "", err
	}
	if err := tm.setReplicationSourceRecoverable(ctx, currentPrimary.MysqlHostname, currentPrimary.MysqlPort, 0, false, true); err != nil {
		return "", vterrors.Wrap(err, "failed to configure replication source")
	}
	// A former group member keeps the offline_mode that Group Replication's OFFLINE_MODE exit
	// state action set: it is now an asynchronous replica of the shard primary.
	if groupReplicationEnabled() {
		if err := tm.liftOfflineMode(ctx, "MySQL replicates from the shard primary"); err != nil {
			return "", err
		}
	}

	return primaryStatus.Position, nil
}

// initializeGroupReplication makes the tablet's MySQL join its shard's group when the tablet
// starts. It never bootstraps a group: two tablets that start at the same time could each create
// one. It only starts a join when another tablet of the shard reports an active member of the
// shard's group. If it does not join, for example because no other member is reachable yet, the
// group replication sync loop retries it.
func (tm *TabletManager) initializeGroupReplication(ctx context.Context) {
	status, err := tm.groupReplicationStatus(ctx)
	if err == nil && !mysql.IsGroupMemberActive(status) {
		if err := tm.checkLegitimateGroupToJoin(ctx); err != nil {
			log.Warn("Not joining the group replication group during initialization, the group replication sync loop will retry", slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
			return
		}
	}
	if _, err := tm.startGroupReplicationLocked(ctx, false /* bootstrap */, nil); err != nil {
		log.Warn("Cannot join the group replication group during initialization, the group replication sync loop will retry", slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
	}
}
