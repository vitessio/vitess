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

package inst

import (
	"database/sql"
	"regexp"
	"sync"
	"time"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/vtorc/util"
)

const (
	staleDiscoveryStateTTL      = 10 * time.Minute
	discoveryStatePruneInterval = staleDiscoveryStateTTL
)

var ioErrorRetryRegexp = regexp.MustCompile(`(This was attempt )\d+(/\d+)|(retries: )\d+`)

type instanceState struct {
	hostname                           string
	port                               int
	tabletType                         topodatapb.TabletType
	cell                               string
	serverID                           uint
	serverUUID                         string
	version                            string
	versionComment                     string
	readOnly                           bool
	binlogFormat                       string
	binlogRowImage                     string
	logBinEnabled                      bool
	logReplicationUpdatesEnabled       bool
	sourceHost                         string
	sourcePort                         int
	sourceUUID                         string
	ancestryUUID                       string
	replicaNetTimeout                  int32
	heartbeatInterval                  float64
	replicationSQLThreadRunning        bool
	replicationIOThreadRunning         bool
	replicationSQLThreadState          ReplicationThreadState
	replicationIOThreadState           ReplicationThreadState
	hasReplicationFilters              bool
	gtidMode                           string
	supportsOracleGTID                 bool
	usingOracleGTID                    bool
	isDetached                         bool
	lastSQLError                       string
	lastIOError                        string
	lagValid                           bool
	lagExceedsThreshold                bool
	rawLagExceedsThreshold             bool
	sqlDelay                           uint32
	gtidErrant                         string
	replicationDepth                   uint
	isCoPrimary                        bool
	hasReplicationCredentials          bool
	semiSyncPrimaryEnabled             bool
	semiSyncReplicaEnabled             bool
	semiSyncPrimaryTimeout             uint64
	semiSyncPrimaryWaitForReplicaCount uint
	semiSyncPrimaryStatus              bool
	semiSyncPrimaryClients             uint
	semiSyncReplicaStatus              bool
	semiSyncBlocked                    bool
	allowTLS                           bool
}

type discoveryRecord struct {
	state      instanceState
	recordedAt time.Time
}

var (
	discoveryStateMu          sync.Mutex
	discoveryStateByAlias     = make(map[string]discoveryRecord)
	lastDiscoveryStatePruneAt time.Time
)

func RecordDiscovery(alias *topodatapb.TabletAlias, aliasStr string, instance *Instance, lagThreshold int64) bool {
	return recordDiscoveryAt(alias, aliasStr, instance, lagThreshold, time.Now())
}

func recordDiscoveryAt(alias *topodatapb.TabletAlias, aliasStr string, instance *Instance, lagThreshold int64, now time.Time) bool {
	if aliasStr == "" && alias != nil {
		aliasStr = topoproto.TabletAliasString(alias)
	}

	if aliasStr == "" {
		return instance != nil
	}

	var state instanceState
	if instance != nil {
		state = newInstanceState(instance, lagThreshold)
	}

	discoveryStateMu.Lock()
	defer discoveryStateMu.Unlock()

	if alias != nil && InstanceIsForgotten(alias) {
		delete(discoveryStateByAlias, aliasStr)
		return false
	}

	prev, seen := discoveryStateByAlias[aliasStr]
	expired := seen && now.Sub(prev.recordedAt) > staleDiscoveryStateTTL

	if instance == nil {
		delete(discoveryStateByAlias, aliasStr)
		return seen && !expired
	}

	discoveryStateByAlias[aliasStr] = discoveryRecord{
		state:      state,
		recordedAt: now,
	}

	maybePruneStaleDiscoveryStatesLocked(now)

	return !seen || expired || prev.state != state
}

func ClearDiscovery(aliasStr string) {
	if aliasStr == "" {
		return
	}

	discoveryStateMu.Lock()
	defer discoveryStateMu.Unlock()

	delete(discoveryStateByAlias, aliasStr)
}

func ResetDiscoveryStateForTest() {
	discoveryStateMu.Lock()
	defer discoveryStateMu.Unlock()

	discoveryStateByAlias = make(map[string]discoveryRecord)
	lastDiscoveryStatePruneAt = time.Time{}
}

func maybePruneStaleDiscoveryStatesLocked(now time.Time) {
	if !lastDiscoveryStatePruneAt.IsZero() && now.Sub(lastDiscoveryStatePruneAt) < discoveryStatePruneInterval {
		return
	}

	pruneStaleDiscoveryStatesLocked(now)
}

func pruneStaleDiscoveryStatesLocked(now time.Time) {
	lastDiscoveryStatePruneAt = now

	for alias, rec := range discoveryStateByAlias {
		if now.Sub(rec.recordedAt) > staleDiscoveryStateTTL {
			delete(discoveryStateByAlias, alias)
		}
	}
}

func newInstanceState(instance *Instance, lagThreshold int64) instanceState {
	return instanceState{
		hostname:                           instance.Hostname,
		port:                               instance.Port,
		tabletType:                         instance.TabletType,
		cell:                               instance.Cell,
		serverID:                           instance.ServerID,
		serverUUID:                         instance.ServerUUID,
		version:                            instance.Version,
		versionComment:                     instance.VersionComment,
		readOnly:                           instance.ReadOnly,
		binlogFormat:                       instance.BinlogFormat,
		binlogRowImage:                     instance.BinlogRowImage,
		logBinEnabled:                      instance.LogBinEnabled,
		logReplicationUpdatesEnabled:       instance.LogReplicationUpdatesEnabled,
		sourceHost:                         instance.SourceHost,
		sourcePort:                         instance.SourcePort,
		sourceUUID:                         instance.SourceUUID,
		ancestryUUID:                       instance.AncestryUUID,
		replicaNetTimeout:                  instance.ReplicaNetTimeout,
		heartbeatInterval:                  instance.HeartbeatInterval,
		replicationSQLThreadRunning:        instance.ReplicationSQLThreadRuning,
		replicationIOThreadRunning:         instance.ReplicationIOThreadRuning,
		replicationSQLThreadState:          instance.ReplicationSQLThreadState,
		replicationIOThreadState:           instance.ReplicationIOThreadState,
		hasReplicationFilters:              instance.HasReplicationFilters,
		gtidMode:                           instance.GTIDMode,
		supportsOracleGTID:                 instance.SupportsOracleGTID,
		usingOracleGTID:                    instance.UsingOracleGTID,
		isDetached:                         instance.IsDetached,
		lastSQLError:                       instance.LastSQLError,
		lastIOError:                        normalizeIOError(instance.LastIOError),
		lagValid:                           instance.SecondsBehindPrimary.Valid,
		lagExceedsThreshold:                lagExceedsThreshold(instance.SecondsBehindPrimary, instance.SQLDelay, lagThreshold),
		rawLagExceedsThreshold:             rawLagExceedsThreshold(instance.SecondsBehindPrimary, lagThreshold),
		sqlDelay:                           instance.SQLDelay,
		gtidErrant:                         instance.GtidErrant,
		replicationDepth:                   instance.ReplicationDepth,
		isCoPrimary:                        instance.IsCoPrimary,
		hasReplicationCredentials:          instance.HasReplicationCredentials,
		semiSyncPrimaryEnabled:             instance.SemiSyncPrimaryEnabled,
		semiSyncReplicaEnabled:             instance.SemiSyncReplicaEnabled,
		semiSyncPrimaryTimeout:             instance.SemiSyncPrimaryTimeout,
		semiSyncPrimaryWaitForReplicaCount: instance.SemiSyncPrimaryWaitForReplicaCount,
		semiSyncPrimaryStatus:              instance.SemiSyncPrimaryStatus,
		semiSyncPrimaryClients:             instance.SemiSyncPrimaryClients,
		semiSyncReplicaStatus:              instance.SemiSyncReplicaStatus,
		semiSyncBlocked:                    instance.SemiSyncBlocked,
		allowTLS:                           instance.AllowTLS,
	}
}

func normalizeIOError(errMsg string) string {
	if errMsg == "" {
		return ""
	}

	return ioErrorRetryRegexp.ReplaceAllString(errMsg, "${1}${3}#${2}")
}

func lagExceedsThreshold(lag sql.NullInt64, sqlDelay uint32, lagThreshold int64) bool {
	if !lag.Valid {
		return false
	}

	return util.AbsInt64(lag.Int64-int64(sqlDelay)) > lagThreshold
}

func rawLagExceedsThreshold(lag sql.NullInt64, lagThreshold int64) bool {
	if !lag.Valid {
		return false
	}

	return lag.Int64 > lagThreshold
}
