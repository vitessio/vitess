/*
   Copyright 2014 Outbrain Inc.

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

package config

import (
	"time"

	"github.com/spf13/pflag"

	"vitess.io/vitess/go/viperutil"
	vtorcdatapb "vitess.io/vitess/go/vt/proto/vtorcdata"
	"vitess.io/vitess/go/vt/servenv"
)

// DefaultKeyspaceTopoConfig is the default topo-based VTOrc config for a keyspace.
var DefaultKeyspaceTopoConfig = &vtorcdatapb.Keyspace{
	DisableEmergencyReparent: false,
}

var configurationLoaded = make(chan bool)

const (
	HealthPollSeconds                     = 1
	AuditPageSize                         = 20
	DebugMetricsIntervalSeconds           = 10
	StaleInstanceCoordinatesExpireSeconds = 60
	DiscoveryQueueCapacity                = 100000
	UnseenInstanceForgetHours             = 240 // Number of hours after which an unseen instance is forgotten
)

var (
	cell = viperutil.Configure(
		"cell",
		viperutil.Options[string]{
			FlagName: "cell",
			Default:  "",
			Dynamic:  true,
		},
	)

	instancePollTime = viperutil.Configure(
		"instance-poll-time",
		viperutil.Options[time.Duration]{
			FlagName: "instance-poll-time",
			Default:  5 * time.Second,
			Dynamic:  true,
		},
	)

	preventCrossCellFailover = viperutil.Configure(
		"prevent-cross-cell-failover",
		viperutil.Options[bool]{
			FlagName: "prevent-cross-cell-failover",
			Default:  false,
			Dynamic:  true,
		},
	)

	discoveryWorkers = viperutil.Configure(
		"discovery-workers",
		viperutil.Options[int]{
			FlagName: "discovery-workers",
			Default:  300,
			Dynamic:  false,
		},
	)

	sqliteDataFile = viperutil.Configure(
		"sqlite-data-file",
		viperutil.Options[string]{
			FlagName: "sqlite-data-file",
			Default:  "file::memory:?mode=memory&cache=shared",
			Dynamic:  false,
		},
	)

	reasonableReplicationLag = viperutil.Configure(
		"reasonable-replication-lag",
		viperutil.Options[time.Duration]{
			FlagName: "reasonable-replication-lag",
			Default:  10 * time.Second,
			Dynamic:  true,
		},
	)

	auditFileLocation = viperutil.Configure(
		"audit-file-location",
		viperutil.Options[string]{
			FlagName: "audit-file-location",
			Default:  "",
			Dynamic:  false,
		},
	)

	auditToBackend = viperutil.Configure(
		"audit-to-backend",
		viperutil.Options[bool]{
			FlagName: "audit-to-backend",
			Default:  false,
			Dynamic:  true,
		},
	)

	auditToSyslog = viperutil.Configure(
		"audit-to-syslog",
		viperutil.Options[bool]{
			FlagName: "audit-to-syslog",
			Default:  false,
			Dynamic:  true,
		},
	)

	auditPurgeDuration = viperutil.Configure(
		"audit-purge-duration",
		viperutil.Options[time.Duration]{
			FlagName: "audit-purge-duration",
			Default:  7 * 24 * time.Hour,
			Dynamic:  true,
		},
	)

	backendReadConcurrency = viperutil.Configure(
		"backend-read-concurrency",
		viperutil.Options[int64]{
			FlagName: "backend-read-concurrency",
			Default:  32,
			Dynamic:  false,
		},
	)

	backendWriteConcurrency = viperutil.Configure(
		"backend-write-concurrency",
		viperutil.Options[int64]{
			FlagName: "backend-write-concurrency",
			Default:  24,
			Dynamic:  false,
		},
	)

	waitReplicasTimeout = viperutil.Configure(
		"wait-replicas-timeout",
		viperutil.Options[time.Duration]{
			FlagName: "wait-replicas-timeout",
			Default:  30 * time.Second,
			Dynamic:  true,
		},
	)

	tolerableReplicationLag = viperutil.Configure(
		"tolerable-replication-lag",
		viperutil.Options[time.Duration]{
			FlagName: "tolerable-replication-lag",
			Default:  0 * time.Second,
			Dynamic:  true,
		},
	)

	topoInformationRefreshDuration = viperutil.Configure(
		"topo-information-refresh-duration",
		viperutil.Options[time.Duration]{
			FlagName: "topo-information-refresh-duration",
			Default:  15 * time.Second,
			Dynamic:  true,
		},
	)

	recoveryPollDuration = viperutil.Configure(
		"recovery-poll-duration",
		viperutil.Options[time.Duration]{
			FlagName: "recovery-poll-duration",
			Default:  1 * time.Second,
			Dynamic:  true,
		},
	)

	ersEnabled = viperutil.Configure(
		"allow-emergency-reparent",
		viperutil.Options[bool]{
			FlagName: "allow-emergency-reparent",
			Default:  true,
			Dynamic:  true,
		},
	)

	// emergencyReparentRequirePrimaryPosition makes ERS require the last stored primary position.
	// It applies only to MySQL GTID shards with a semi-sync durability policy.
	emergencyReparentRequirePrimaryPosition = viperutil.Configure(
		"emergency-reparent-require-primary-position",
		viperutil.Options[bool]{
			FlagName: "emergency-reparent-require-primary-position",
			Default:  false,
			Dynamic:  true,
		},
	)

	allowRecovery = viperutil.Configure(
		"allow-recovery",
		viperutil.Options[bool]{
			FlagName: "allow-recovery",
			Default:  true,
			Dynamic:  true,
		},
	)

	convertTabletsWithErrantGTIDs = viperutil.Configure(
		"change-tablets-with-errant-gtid-to-drained",
		viperutil.Options[bool]{
			FlagName: "change-tablets-with-errant-gtid-to-drained",
			Default:  false,
			Dynamic:  true,
		},
	)

	enablePrimaryDiskStalledRecovery = viperutil.Configure(
		"enable-primary-disk-stalled-recovery",
		viperutil.Options[bool]{
			FlagName: "enable-primary-disk-stalled-recovery",
			Default:  false,
			Dynamic:  true,
		},
	)

	ersOnTabletUnreachable = viperutil.Configure(
		"emergency-reparent-on-primary-tablet-unreachable",
		viperutil.Options[bool]{
			FlagName: "emergency-reparent-on-primary-tablet-unreachable",
			Default:  false,
			Dynamic:  true,
		},
	)

	shardTabletHealthFailureThreshold = viperutil.Configure(
		"shard-tablet-health-failure-threshold",
		viperutil.Options[int]{
			FlagName: "shard-tablet-health-failure-threshold",
			Default:  3,
			Dynamic:  true,
		},
	)

	shardTabletHealthFreshness = viperutil.Configure(
		"shard-tablet-health-freshness",
		viperutil.Options[time.Duration]{
			FlagName: "shard-tablet-health-freshness",
			Default:  15 * time.Second,
			Dynamic:  true,
		},
	)

	shardQuorumFraction = viperutil.Configure(
		"shard-tablet-health-quorum-fraction",
		viperutil.Options[float64]{
			FlagName: "shard-tablet-health-quorum-fraction",
			Default:  1.0,
			Dynamic:  true,
		},
	)

	shardQuorumMinObservers = viperutil.Configure(
		"shard-tablet-health-quorum-min-observers",
		viperutil.Options[int]{
			FlagName: "shard-tablet-health-quorum-min-observers",
			Default:  1,
			Dynamic:  true,
		},
	)

	groupReplicationFailoverGracePeriod = viperutil.Configure(
		"group-replication-failover-grace-period",
		viperutil.Options[time.Duration]{
			FlagName: "group-replication-failover-grace-period",
			Default:  30 * time.Second,
			Dynamic:  true,
		},
	)

	groupReplicationVoterReplacementGracePeriod = viperutil.Configure(
		"group-replication-voter-replacement-grace-period",
		viperutil.Options[time.Duration]{
			FlagName: "group-replication-voter-replacement-grace-period",
			Default:  time.Minute,
			Dynamic:  true,
		},
	)
)

func init() {
	servenv.OnParseFor("vtorc", registerFlags)
}

// registerFlags registers the flags required by VTOrc
func registerFlags(fs *pflag.FlagSet) {
	fs.Int("discovery-workers", discoveryWorkers.Default(), "Number of workers used for tablet discovery")
	fs.String("cell", cell.Default(), "cell to use (required)")
	fs.String("sqlite-data-file", sqliteDataFile.Default(), "SQLite Datafile to use as VTOrc's database")
	fs.Duration("instance-poll-time", instancePollTime.Default(), "Timer duration on which VTOrc refreshes MySQL information")
	fs.Duration("reasonable-replication-lag", reasonableReplicationLag.Default(), "Maximum replication lag on replicas which is deemed to be acceptable")
	fs.String("audit-file-location", auditFileLocation.Default(), "File location where the audit logs are to be stored")
	fs.Bool("audit-to-backend", auditToBackend.Default(), "Whether to store the audit log in the VTOrc database")
	fs.Bool("audit-to-syslog", auditToSyslog.Default(), "Whether to store the audit log in the syslog")
	fs.Duration("audit-purge-duration", auditPurgeDuration.Default(), "Duration for which audit logs are held before being purged. Should be in multiples of days")
	fs.Int64("backend-read-concurrency", backendReadConcurrency.Default(), "Maximum concurrency for reads to the backend")
	fs.Int64("backend-write-concurrency", backendWriteConcurrency.Default(), "Maximum concurrency for writes to the backend")
	fs.Bool("prevent-cross-cell-failover", preventCrossCellFailover.Default(), "Prevent VTOrc from promoting a primary in a different cell than the current primary in case of a failover")
	fs.Duration("wait-replicas-timeout", waitReplicasTimeout.Default(), "Duration for which to wait for replica's to respond when issuing RPCs")
	fs.Duration("tolerable-replication-lag", tolerableReplicationLag.Default(), "Amount of replication lag that is considered acceptable for a tablet to be eligible for promotion when Vitess makes the choice of a new primary in PRS")
	fs.Duration("topo-information-refresh-duration", topoInformationRefreshDuration.Default(), "Timer duration on which VTOrc refreshes the keyspace and vttablet records from the topology server")
	fs.Duration("recovery-poll-duration", recoveryPollDuration.Default(), "Timer duration on which VTOrc polls its database to run a recovery")
	fs.Bool("allow-emergency-reparent", ersEnabled.Default(), "Whether VTOrc should be allowed to run emergency reparent operation when it detects a dead primary")
	fs.Bool("emergency-reparent-require-primary-position", emergencyReparentRequirePrimaryPosition.Default(), "Whether VTOrc should require the last stored primary GTID position when it runs an emergency reparent. Applies only to MySQL GTID shards with a semi-sync durability policy. VTOrc skips the requirement and logs a warning when it has no stored GTID set for the failed primary, for example after a restart")
	fs.Bool("allow-recovery", allowRecovery.Default(), "Whether VTOrc should be allowed to run recovery actions")
	fs.Bool("change-tablets-with-errant-gtid-to-drained", convertTabletsWithErrantGTIDs.Default(), "Whether VTOrc should be changing the type of tablets with errant GTIDs to DRAINED")
	fs.Bool("enable-primary-disk-stalled-recovery", enablePrimaryDiskStalledRecovery.Default(), "Whether VTOrc should detect a stalled disk on the primary and failover")
	fs.Bool("emergency-reparent-on-primary-tablet-unreachable", ersOnTabletUnreachable.Default(), "Whether VTOrc should run an emergency reparent when the primary vttablet is unreachable by VTOrc and confirmed down by a quorum of the shard's replicas")
	fs.Int("shard-tablet-health-failure-threshold", shardTabletHealthFailureThreshold.Default(), "Consecutive shard-peer ping failures before an observer considers a peer down")
	fs.Duration("shard-tablet-health-freshness", shardTabletHealthFreshness.Default(), "Maximum age of an observer's shard-peer report for it to count toward quorum. Must exceed --instance-poll-time (ideally 2-3x), since reports only refresh when VTOrc polls each observer")
	fs.Float64("shard-tablet-health-quorum-fraction", shardQuorumFraction.Default(), "Required fraction of 'down' votes among eligible observers to declare the primary unreachable (1.0 = unanimous). Values below 1.0 make detection more tolerant of partial agreement, but give up the guarantee that a single fresh 'up' report vetoes the failover")
	fs.Int("shard-tablet-health-quorum-min-observers", shardQuorumMinObservers.Default(), "Minimum number of eligible observers required before a quorum-based emergency reparent may run; at 1, a single-observer shard relies on that observer plus VTOrc's own check")
	fs.Duration("group-replication-failover-grace-period", groupReplicationFailoverGracePeriod.Default(), "How long VTOrc waits for a shard's MySQL replication group to elect a new primary on its own, when the primary fails and other tablets are active group members, before it runs an emergency reparent")
	fs.Duration("group-replication-voter-replacement-grace-period", groupReplicationVoterReplacementGracePeriod.Default(), "How long a voting member of a shard's MySQL replication group must be unreachable, and no longer be an active member of the group, before VTOrc gives its seat to another tablet")

	viperutil.BindFlags(
		fs,
		cell,
		instancePollTime,
		preventCrossCellFailover,
		discoveryWorkers,
		sqliteDataFile,
		reasonableReplicationLag,
		auditFileLocation,
		auditToBackend,
		auditToSyslog,
		auditPurgeDuration,
		backendReadConcurrency,
		backendWriteConcurrency,
		waitReplicasTimeout,
		tolerableReplicationLag,
		topoInformationRefreshDuration,
		recoveryPollDuration,
		ersEnabled,
		emergencyReparentRequirePrimaryPosition,
		allowRecovery,
		convertTabletsWithErrantGTIDs,
		enablePrimaryDiskStalledRecovery,
		ersOnTabletUnreachable,
		shardTabletHealthFailureThreshold,
		shardTabletHealthFreshness,
		shardQuorumFraction,
		shardQuorumMinObservers,
		groupReplicationFailoverGracePeriod,
		groupReplicationVoterReplacementGracePeriod,
	)
}

// GetCell is a getter function.
func GetCell() string {
	return cell.Get()
}

// GetInstancePollTime is a getter function.
func GetInstancePollTime() time.Duration {
	return instancePollTime.Get()
}

// SetInstancePollTime is a setter function.
func SetInstancePollTime(v time.Duration) {
	instancePollTime.Set(v)
}

// GetInstancePollSeconds gets the instance poll time but in seconds.
func GetInstancePollSeconds() uint {
	return uint(instancePollTime.Get() / time.Second)
}

// GetPreventCrossCellFailover is a getter function.
func GetPreventCrossCellFailover() bool {
	return preventCrossCellFailover.Get()
}

// GetDiscoveryWorkers is a getter function.
func GetDiscoveryWorkers() uint {
	return uint(discoveryWorkers.Get())
}

// GetSQLiteDataFile is a getter function.
func GetSQLiteDataFile() string {
	return sqliteDataFile.Get()
}

// SetSQLiteDataFile sets the SQLite data file path. This should only be used from tests.
func SetSQLiteDataFile(v string) {
	sqliteDataFile.Set(v)
}

// GetReasonableReplicationLagSeconds gets the reasonable replication lag but in seconds.
func GetReasonableReplicationLagSeconds() int64 {
	return int64(reasonableReplicationLag.Get() / time.Second)
}

// GetAuditFileLocation is a getter function.
func GetAuditFileLocation() string {
	return auditFileLocation.Get()
}

// SetAuditFileLocation is a setter function.
func SetAuditFileLocation(v string) {
	auditFileLocation.Set(v)
}

// GetAuditToSyslog is a getter function.
func GetAuditToSyslog() bool {
	return auditToSyslog.Get()
}

// SetAuditToSyslog is a setter function.
func SetAuditToSyslog(v bool) {
	auditToSyslog.Set(v)
}

// GetAuditToBackend is a getter function.
func GetAuditToBackend() bool {
	return auditToBackend.Get()
}

// SetAuditToBackend is a setter function.
func SetAuditToBackend(v bool) {
	auditToBackend.Set(v)
}

// GetAuditPurgeDays gets the audit purge duration but in days.
func GetAuditPurgeDays() int64 {
	return int64(auditPurgeDuration.Get() / (24 * time.Hour))
}

// SetAuditPurgeDays sets the audit purge duration.
func SetAuditPurgeDays(days int64) {
	auditPurgeDuration.Set(time.Duration(days) * 24 * time.Hour)
}

// GetBackendReadConcurrency returns the max backend read concurrency.
func GetBackendReadConcurrency() int64 {
	return backendReadConcurrency.Get()
}

// GetBackendWriteConcurrency returns the max backend write concurrency.
func GetBackendWriteConcurrency() int64 {
	return backendWriteConcurrency.Get()
}

// GetWaitReplicasTimeout is a getter function.
func GetWaitReplicasTimeout() time.Duration {
	return waitReplicasTimeout.Get()
}

// GetTolerableReplicationLag is a getter function.
func GetTolerableReplicationLag() time.Duration {
	return tolerableReplicationLag.Get()
}

// GetTopoInformationRefreshDuration is a getter function.
func GetTopoInformationRefreshDuration() time.Duration {
	return topoInformationRefreshDuration.Get()
}

// GetRecoveryPollDuration is a getter function.
func GetRecoveryPollDuration() time.Duration {
	return recoveryPollDuration.Get()
}

// ERSEnabled reports whether VTOrc is allowed to run ERS or not.
func ERSEnabled() bool {
	return ersEnabled.Get()
}

// EmergencyReparentRequirePrimaryPosition reports whether ERS requires the last stored primary position.
func EmergencyReparentRequirePrimaryPosition() bool {
	return emergencyReparentRequirePrimaryPosition.Get()
}

// SetERSEnabled sets the value for the ersEnabled variable. This should only be used from tests.
func SetERSEnabled(val bool) {
	ersEnabled.Set(val)
}

// SetEmergencyReparentRequirePrimaryPosition sets the flag value. This should only be used from tests.
func SetEmergencyReparentRequirePrimaryPosition(val bool) {
	emergencyReparentRequirePrimaryPosition.Set(val)
}

// GetAllowRecovery is a getter function.
func GetAllowRecovery() bool {
	return allowRecovery.Get()
}

// ConvertTabletWithErrantGTIDs reports whether VTOrc is allowed to change the tablet type of tablets with errant GTIDs to DRAINED.
func ConvertTabletWithErrantGTIDs() bool {
	return convertTabletsWithErrantGTIDs.Get()
}

// SetConvertTabletWithErrantGTIDs sets the value for the convertTabletWithErrantGTIDs variable. This should only be used from tests.
func SetConvertTabletWithErrantGTIDs(val bool) {
	convertTabletsWithErrantGTIDs.Set(val)
}

// GetStalledDiskPrimaryRecovery reports whether VTOrc is allowed to check for and recovery stalled disk problems.
func GetStalledDiskPrimaryRecovery() bool {
	return enablePrimaryDiskStalledRecovery.Get()
}

// ERSOnTabletUnreachableEnabled reports whether quorum-confirmed ERS for an unreachable
// primary vttablet is enabled.
func ERSOnTabletUnreachableEnabled() bool {
	return ersOnTabletUnreachable.Get()
}

// SetERSOnTabletUnreachable sets the value for the ersOnTabletUnreachable variable. This should only be used from tests.
func SetERSOnTabletUnreachable(val bool) {
	ersOnTabletUnreachable.Set(val)
}

// GetShardTabletHealthFailureThreshold returns the consecutive-failure count after which an
// observer considers a shard peer down.
func GetShardTabletHealthFailureThreshold() int {
	return shardTabletHealthFailureThreshold.Get()
}

// GetShardTabletHealthFreshness returns the max age of an observer report for it to vote.
func GetShardTabletHealthFreshness() time.Duration {
	return shardTabletHealthFreshness.Get()
}

// GetShardQuorumFraction returns the required fraction of down votes among eligible observers.
func GetShardQuorumFraction() float64 {
	return shardQuorumFraction.Get()
}

// GetShardQuorumMinObservers returns the minimum eligible observers required to act.
func GetShardQuorumMinObservers() int {
	return shardQuorumMinObservers.Get()
}

// GetGroupReplicationFailoverGracePeriod returns how long VTOrc waits for a replication group to
// elect a new primary on its own before it falls back to an emergency reparent.
func GetGroupReplicationFailoverGracePeriod() time.Duration {
	return groupReplicationFailoverGracePeriod.Get()
}

// SetGroupReplicationFailoverGracePeriod sets the value for the groupReplicationFailoverGracePeriod variable. This should only be used from tests.
func SetGroupReplicationFailoverGracePeriod(v time.Duration) {
	groupReplicationFailoverGracePeriod.Set(v)
}

// GetGroupReplicationVoterReplacementGracePeriod returns how long a voting member of a replication
// group must have failed before VTOrc gives its seat to another tablet.
func GetGroupReplicationVoterReplacementGracePeriod() time.Duration {
	return groupReplicationVoterReplacementGracePeriod.Get()
}

// SetGroupReplicationVoterReplacementGracePeriod sets the value for the groupReplicationVoterReplacementGracePeriod variable. This should only be used from tests.
func SetGroupReplicationVoterReplacementGracePeriod(v time.Duration) {
	groupReplicationVoterReplacementGracePeriod.Set(v)
}

// MarkConfigurationLoaded is called once configuration has first been loaded.
// Listeners on ConfigurationLoaded will get a notification
func MarkConfigurationLoaded() {
	go func() {
		for {
			configurationLoaded <- true
		}
	}()
	// wait for it
	<-configurationLoaded
}

// WaitForConfigurationToBeLoaded does just that. It will return after
// the configuration file has been read off disk.
func WaitForConfigurationToBeLoaded() {
	<-configurationLoaded
}
