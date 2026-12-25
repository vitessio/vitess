/*
Copyright 2024 The Vitess Authors.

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

package vttablet

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"vitess.io/vitess/go/vt/log"
)

// maxParallelReplicationWorkers bounds --vreplication-parallel-replication-workers
// and its per-workflow override. Each worker holds two MySQL connections per
// stream (double-buffered apply), plus the stream's main connection, so an
// unbounded value would let a single workflow exhaust the target's
// max_connections.
const maxParallelReplicationWorkers = 64

// warnParallelReplicationWorkersCap rate-limits the flag-clamp warning to once
// per process; GetVReplicationConfigDefaults can be called per workflow.
var warnParallelReplicationWorkersCap sync.Once

/*
  This file contains the model for all the configuration parameters for VReplication workflows. It also provides methods to
  initialize the default configuration and to override the default configuration with user-provided values. The overrides
  are stored in the `config` sub-document of the `options` attribute in `_vt.vreplication` and merged with the defaults
  when the workflow is initialized.
*/

// VReplicationConfig has the all the configuration parameters for VReplication workflows, both applicable on the
// target (vreplication)and the source (vstreamer) side.
type VReplicationConfig struct {
	// Config parameters applicable to the target side (vreplication)
	ExperimentalFlags          int64
	NetReadTimeout             int
	NetWriteTimeout            int
	CopyPhaseDuration          time.Duration
	RetryDelay                 time.Duration
	MaxTimeToRetryError        time.Duration
	RelayLogMaxSize            int
	RelayLogMaxItems           int
	ReplicaLagTolerance        time.Duration
	HeartbeatUpdateInterval    int
	StoreCompressedGTID        bool
	ParallelInsertWorkers      int
	ParallelReplicationWorkers int
	TabletTypesStr             string
	MaxRowJSONBytes            int64

	// Config parameters applicable to the source side (vstreamer)
	// The coresponding Override fields are used to determine if the user has provided a value for the parameter so
	// that they can be sent in the VStreamer API calls to the source.
	VStreamPacketSize                      int
	VStreamPacketSizeOverride              bool
	VStreamDynamicPacketSize               bool
	VStreamDynamicPacketSizeOverride       bool
	VStreamBinlogRotationThreshold         int64
	VStreamBinlogRotationThresholdOverride bool
	VStreamMemoryBounds                    bool
	VStreamMemoryBoundsOverride            bool

	// Overrides is a map of user-provided configuration values that override the default configuration.
	Overrides map[string]string
}

var configMutex sync.Mutex

// DefaultVReplicationConfig has the default values for VReplicationConfig initialized from the vttablet flags
// when the workflow is initialized.
var DefaultVReplicationConfig *VReplicationConfig

// GetVReplicationConfigDefaults returns the default VReplicationConfig. If `useCached` is true, it returns the previously
// loaded configuration. Otherwise it reloads the configuration from the vttablet flags. useCached is set to false
// when the vttablet flags are updated in unit tests.
func GetVReplicationConfigDefaults(useCached bool) *VReplicationConfig {
	configMutex.Lock()
	defer configMutex.Unlock()
	if useCached && DefaultVReplicationConfig != nil {
		return DefaultVReplicationConfig
	}
	DefaultVReplicationConfig = &VReplicationConfig{
		ExperimentalFlags:          vreplicationExperimentalFlags,
		NetReadTimeout:             vreplicationNetReadTimeout,
		NetWriteTimeout:            vreplicationNetWriteTimeout,
		CopyPhaseDuration:          vreplicationCopyPhaseDuration,
		RetryDelay:                 vreplicationRetryDelay,
		MaxTimeToRetryError:        vreplicationMaxTimeToRetryError,
		RelayLogMaxSize:            vreplicationRelayLogMaxSize,
		RelayLogMaxItems:           vreplicationRelayLogMaxItems,
		ReplicaLagTolerance:        vreplicationReplicaLagTolerance,
		HeartbeatUpdateInterval:    vreplicationHeartbeatUpdateInterval,
		StoreCompressedGTID:        vreplicationStoreCompressedGTID,
		ParallelInsertWorkers:      vreplicationParallelInsertWorkers,
		ParallelReplicationWorkers: cappedParallelReplicationWorkers(vreplicationParallelReplicationWorkers),
		TabletTypesStr:             vreplicationTabletTypesStr,
		MaxRowJSONBytes:            vreplicationMaxRowJSONBytes,

		VStreamPacketSizeOverride:              false,
		VStreamPacketSize:                      VStreamerDefaultPacketSize,
		VStreamDynamicPacketSizeOverride:       false,
		VStreamDynamicPacketSize:               VStreamerUseDynamicPacketSize,
		VStreamBinlogRotationThresholdOverride: false,
		VStreamBinlogRotationThreshold:         VStreamerBinlogRotationThreshold,
		VStreamMemoryBoundsOverride:            false,
		VStreamMemoryBounds:                    VStreamerMemoryBounds,

		Overrides: make(map[string]string),
	}
	return DefaultVReplicationConfig
}

// InitVReplicationConfigDefaults initializes the default VReplicationConfig in an idempotent way.
func InitVReplicationConfigDefaults() *VReplicationConfig {
	return GetVReplicationConfigDefaults(true)
}

// GetDefaultVReplicationConfig returns a copy of the default VReplicationConfig.
func GetDefaultVReplicationConfig() *VReplicationConfig {
	c := &VReplicationConfig{}
	defaultConfig := GetVReplicationConfigDefaults(true)
	*c = *defaultConfig
	return c
}

// NewVReplicationConfig creates a new VReplicationConfig by merging the default configuration with the user-provided
// overrides. It returns an error if the user-provided values are invalid.
func NewVReplicationConfig(overrides map[string]string) (*VReplicationConfig, error) {
	c := GetDefaultVReplicationConfig()
	c.Overrides = maps.Clone(overrides)
	var errors []string
	getError := func(k, v string) string {
		return fmt.Sprintf("invalid value for %s: %s", k, v)
	}
	// Iterate keys in sorted order so the resulting config is deterministic
	// when the caller supplies both the hyphen and underscore variants of the
	// same setting (e.g. `vstream-packet-size` and `vstream_packet_size`).
	// Go map iteration is intentionally randomized; without sorting, last-
	// write-wins would produce different results across runs of the same
	// vttablet. ASCII '-' (0x2D) < '_' (0x5F), so hyphen variants are
	// applied first and underscore variants override — matching the
	// "UseEffectiveValues" behaviour exercised by the test suite.
	keys := make([]string, 0, len(overrides))
	for k := range overrides {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		v := overrides[k]
		if v == "" {
			continue
		}
		switch k {
		case "vreplication-experimental-flags":
			value, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				errors = append(errors, getError(k, v))
			} else {
				c.ExperimentalFlags = value
			}
		case "vreplication-net-read-timeout":
			value, err := strconv.Atoi(v)
			if err != nil {
				errors = append(errors, getError(k, v))
			} else {
				c.NetReadTimeout = value
			}
		case "vreplication-net-write-timeout":
			value, err := strconv.Atoi(v)
			if err != nil {
				errors = append(errors, getError(k, v))
			} else {
				c.NetWriteTimeout = value
			}
		case "vreplication-copy-phase-duration":
			value, err := time.ParseDuration(v)
			if err != nil {
				errors = append(errors, getError(k, v))
			} else {
				c.CopyPhaseDuration = value
			}
		case "vreplication-retry-delay":
			value, err := time.ParseDuration(v)
			if err != nil {
				errors = append(errors, getError(k, v))
			} else {
				c.RetryDelay = value
			}
		case "vreplication-max-time-to-retry-on-error":
			value, err := time.ParseDuration(v)
			if err != nil {
				errors = append(errors, getError(k, v))
			} else {
				c.MaxTimeToRetryError = value
			}
		case "relay-log-max-size", "relay_log_max_size":
			value, err := strconv.Atoi(v)
			if err != nil {
				errors = append(errors, getError(k, v))
			} else {
				c.RelayLogMaxSize = value
			}
		case "relay-log-max-items", "relay_log_max_items":
			value, err := strconv.Atoi(v)
			if err != nil {
				errors = append(errors, getError(k, v))
			} else {
				c.RelayLogMaxItems = value
			}
		case "vreplication-parallel-replication-workers":
			value, err := strconv.Atoi(v)
			if err != nil {
				errors = append(errors, getError(k, v))
			} else if value < 0 {
				// Negative values are never meaningful; the flag help text
				// documents "<= 1 to disable parallelism" so 0 and 1 both
				// fall through to the serial applier path.
				errors = append(errors, fmt.Sprintf("invalid value for %s: %d (must be >= 0; 0 or 1 disables parallel apply)", k, value))
			} else if value > maxParallelReplicationWorkers {
				errors = append(errors, fmt.Sprintf("invalid value for %s: %d (must be at most %d; each worker holds two MySQL connections per stream)", k, value, maxParallelReplicationWorkers))
			} else {
				c.ParallelReplicationWorkers = value
			}
		case "vreplication-replica-lag-tolerance":
			value, err := time.ParseDuration(v)
			if err != nil {
				errors = append(errors, getError(k, v))
			} else {
				c.ReplicaLagTolerance = value
			}
		case "vreplication-heartbeat-update-interval":
			value, err := strconv.Atoi(v)
			if err != nil {
				errors = append(errors, getError(k, v))
			} else {
				c.HeartbeatUpdateInterval = value
			}
		case "vreplication-store-compressed-gtid":
			value, err := strconv.ParseBool(v)
			if err != nil {
				errors = append(errors, getError(k, v))
			} else {
				c.StoreCompressedGTID = value
			}
		case "vreplication-parallel-insert-workers":
			value, err := strconv.Atoi(v)
			if err != nil {
				errors = append(errors, getError(k, v))
			} else {
				c.ParallelInsertWorkers = value
			}
		case "vstream-packet-size", "vstream_packet_size":
			value, err := strconv.Atoi(v)
			if err != nil {
				errors = append(errors, getError(k, v))
			} else {
				c.VStreamPacketSizeOverride = true
				c.VStreamPacketSize = value
			}
		case "vstream-dynamic-packet-size", "vstream_dynamic_packet_size":
			value, err := strconv.ParseBool(v)
			if err != nil {
				errors = append(errors, getError(k, v))
			} else {
				c.VStreamDynamicPacketSizeOverride = true
				c.VStreamDynamicPacketSize = value
			}
		case "vstream_binlog_rotation_threshold":
			value, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				errors = append(errors, getError(k, v))
			} else {
				c.VStreamBinlogRotationThresholdOverride = true
				c.VStreamBinlogRotationThreshold = value
			}
		case "vstream-memory-bounds", "vstream_memory_bounds":
			value, err := strconv.ParseBool(v)
			if err != nil {
				errors = append(errors, getError(k, v))
			} else {
				c.VStreamMemoryBoundsOverride = true
				c.VStreamMemoryBounds = value
			}
		case "max-row-json-bytes":
			value, err := strconv.ParseInt(v, 10, 64)
			if err != nil || value < 0 {
				errors = append(errors, getError(k, v))
			} else {
				c.MaxRowJSONBytes = value
			}
		default:
			errors = append(errors, "unknown vreplication config flag: "+k)
		}
	}
	if len(errors) > 0 {
		return c, fmt.Errorf("%s", strings.Join(errors, ", "))
	}
	return c, nil
}

// SourceOverrides returns only the vstreamer-side overrides that can be sent to source tablets.
func (c VReplicationConfig) SourceOverrides() map[string]string {
	sourceOverrides := make(map[string]string)
	for _, key := range []string{
		"vreplication-experimental-flags",
		"vreplication-net-read-timeout",
		"vreplication-net-write-timeout",
		"vreplication-copy-phase-duration",
	} {
		if value, ok := c.Overrides[key]; ok && value != "" {
			sourceOverrides[key] = value
		}
	}
	if c.VStreamPacketSizeOverride {
		sourceOverrides["vstream-packet-size"] = strconv.Itoa(c.VStreamPacketSize)
	}
	if c.VStreamDynamicPacketSizeOverride {
		sourceOverrides["vstream-dynamic-packet-size"] = strconv.FormatBool(c.VStreamDynamicPacketSize)
	}
	if c.VStreamBinlogRotationThresholdOverride {
		sourceOverrides["vstream_binlog_rotation_threshold"] = strconv.FormatInt(c.VStreamBinlogRotationThreshold, 10)
	}
	if c.VStreamMemoryBoundsOverride {
		sourceOverrides["vstream-memory-bounds"] = strconv.FormatBool(c.VStreamMemoryBounds)
	}
	return sourceOverrides
}

// Map returns a map of the VReplicationConfig: the keys are the flag names and the values are string representations.
// Used in tests to compare the expected and actual configuration values and in validations to check if the user-provided
// keys are one of those that are supported.
func (c VReplicationConfig) Map() map[string]string {
	return map[string]string{
		"vreplication-experimental-flags":           strconv.FormatInt(c.ExperimentalFlags, 10),
		"vreplication-net-read-timeout":             strconv.Itoa(c.NetReadTimeout),
		"vreplication-net-write-timeout":            strconv.Itoa(c.NetWriteTimeout),
		"vreplication-copy-phase-duration":          c.CopyPhaseDuration.String(),
		"vreplication-retry-delay":                  c.RetryDelay.String(),
		"vreplication-max-time-to-retry-on-error":   c.MaxTimeToRetryError.String(),
		"relay-log-max-size":                        strconv.Itoa(c.RelayLogMaxSize),
		"relay_log_max_size":                        strconv.Itoa(c.RelayLogMaxSize),
		"relay-log-max-items":                       strconv.Itoa(c.RelayLogMaxItems),
		"relay_log_max_items":                       strconv.Itoa(c.RelayLogMaxItems),
		"vreplication-replica-lag-tolerance":        c.ReplicaLagTolerance.String(),
		"vreplication-heartbeat-update-interval":    strconv.Itoa(c.HeartbeatUpdateInterval),
		"vreplication-store-compressed-gtid":        strconv.FormatBool(c.StoreCompressedGTID),
		"vreplication-parallel-insert-workers":      strconv.Itoa(c.ParallelInsertWorkers),
		"vreplication-parallel-replication-workers": strconv.Itoa(c.ParallelReplicationWorkers),
		"vstream-packet-size":                       strconv.Itoa(c.VStreamPacketSize),
		"vstream_packet_size":                       strconv.Itoa(c.VStreamPacketSize),
		"vstream-dynamic-packet-size":               strconv.FormatBool(c.VStreamDynamicPacketSize),
		"vstream_dynamic_packet_size":               strconv.FormatBool(c.VStreamDynamicPacketSize),
		"vstream_binlog_rotation_threshold":         strconv.FormatInt(c.VStreamBinlogRotationThreshold, 10),
		"vstream-memory-bounds":                     strconv.FormatBool(c.VStreamMemoryBounds),
		"vstream_memory_bounds":                     strconv.FormatBool(c.VStreamMemoryBounds),
		"max-row-json-bytes":                        strconv.FormatInt(c.MaxRowJSONBytes, 10),
	}
}

func (c VReplicationConfig) String() string {
	s, _ := json.Marshal(c.Map())
	return string(s)
}

// cappedParallelReplicationWorkers clamps the tablet-wide flag value to
// maxParallelReplicationWorkers, warning once per process. The per-workflow
// override rejects out-of-range values outright (it has an error path); the
// flag is clamped instead so an over-eager value degrades gracefully rather
// than failing tablet startup.
func cappedParallelReplicationWorkers(value int) int {
	if value <= maxParallelReplicationWorkers {
		return value
	}
	warnParallelReplicationWorkersCap.Do(func() {
		log.Warn("--vreplication-parallel-replication-workers exceeds the maximum; capping",
			slog.Int("requested", value),
			slog.Int("max", maxParallelReplicationWorkers),
		)
	})
	return maxParallelReplicationWorkers
}
