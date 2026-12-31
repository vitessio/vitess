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
	"io"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/spf13/pflag"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewVReplicationConfig(t *testing.T) {
	InitVReplicationConfigDefaults()
	tests := []struct {
		name    string
		config  map[string]string
		wantErr int
		want    *VReplicationConfig
	}{
		{
			name: "Valid values",
			config: map[string]string{
				"vreplication-experimental-flags":         "3",
				"vreplication-net-read-timeout":           "100",
				"vreplication-net-write-timeout":          "200",
				"vreplication-copy-phase-duration":        "2h",
				"vreplication-retry-delay":                "10s",
				"vreplication-max-time-to-retry-on-error": "1h",
				"relay-log-max-size":                      "500000",
				"relay-log-max-items":                     "10000",
				"vreplication-replica-lag-tolerance":      "2m",
				"vreplication-heartbeat-update-interval":  "2",
				"vreplication-store-compressed-gtid":      "true",
				"vreplication-parallel-insert-workers":    "4",
				"vstream-packet-size":                     "1024",
				"vstream_packet_size":                     "1024",
				"vstream-dynamic-packet-size":             "false",
				"vstream_dynamic_packet_size":             "false",
				"vstream_binlog_rotation_threshold":       "2048",
				"vstream-memory-bounds":                   "false",
				"vstream_memory_bounds":                   "false",
			},
			wantErr: 0,
			want: &VReplicationConfig{
				ExperimentalFlags:                      3,
				NetReadTimeout:                         100,
				NetWriteTimeout:                        200,
				CopyPhaseDuration:                      2 * time.Hour,
				RetryDelay:                             10 * time.Second,
				MaxTimeToRetryError:                    1 * time.Hour,
				RelayLogMaxSize:                        500000,
				RelayLogMaxItems:                       10000,
				ReplicaLagTolerance:                    2 * time.Minute,
				HeartbeatUpdateInterval:                2,
				StoreCompressedGTID:                    true,
				ParallelInsertWorkers:                  4,
				ParallelReplicationWorkers:             1, // flag default
				VStreamPacketSize:                      1024,
				VStreamDynamicPacketSize:               false,
				VStreamBinlogRotationThreshold:         2048,
				TabletTypesStr:                         DefaultVReplicationConfig.TabletTypesStr,
				VStreamPacketSizeOverride:              true,
				VStreamDynamicPacketSizeOverride:       true,
				VStreamBinlogRotationThresholdOverride: true,
				VStreamMemoryBounds:                    false,
				VStreamMemoryBoundsOverride:            true,
			},
		},
		{
			name: "Invalid values",
			config: map[string]string{
				"vreplication-experimental-flags":         "invalid",
				"vreplication-net-read-timeout":           "100.0",
				"vreplication-net-write-timeout":          "invalid",
				"vreplication-copy-phase-duration":        "invalid",
				"vreplication-retry-delay":                "invalid",
				"vreplication-max-time-to-retry-on-error": "invalid",
				"relay-log-max-size":                      "invalid",
				"relay-log-max-items":                     "invalid",
				"vreplication-replica-lag-tolerance":      "invalid",
				"vreplication-heartbeat-update-interval":  "invalid",
				"vreplication-store-compressed-gtid":      "nottrue",
				"vreplication-parallel-insert-workers":    "invalid",
				"vstream-packet-size":                     "invalid",
				"vstream_packet_size":                     "invalid",
				"vstream-dynamic-packet-size":             "waar",
				"vstream_dynamic_packet_size":             "waar",
				"vstream_binlog_rotation_threshold":       "invalid",
				"vstream-memory-bounds":                   "waar",
				"vstream_memory_bounds":                   "waar",
			},
			wantErr: 19,
		},
		{
			name: "Partial values",
			config: map[string]string{
				"vreplication-experimental-flags":    "5",
				"vreplication-net-read-timeout":      "150",
				"vstream-dynamic-packet-size":        strconv.FormatBool(!DefaultVReplicationConfig.VStreamDynamicPacketSize),
				"vreplication-store-compressed-gtid": strconv.FormatBool(!DefaultVReplicationConfig.StoreCompressedGTID),
			},
			wantErr: 0,
			want: &VReplicationConfig{
				ExperimentalFlags:                5,
				NetReadTimeout:                   150,
				NetWriteTimeout:                  DefaultVReplicationConfig.NetWriteTimeout,
				CopyPhaseDuration:                DefaultVReplicationConfig.CopyPhaseDuration,
				RetryDelay:                       DefaultVReplicationConfig.RetryDelay,
				MaxTimeToRetryError:              DefaultVReplicationConfig.MaxTimeToRetryError,
				RelayLogMaxSize:                  DefaultVReplicationConfig.RelayLogMaxSize,
				RelayLogMaxItems:                 DefaultVReplicationConfig.RelayLogMaxItems,
				ReplicaLagTolerance:              DefaultVReplicationConfig.ReplicaLagTolerance,
				HeartbeatUpdateInterval:          DefaultVReplicationConfig.HeartbeatUpdateInterval,
				StoreCompressedGTID:              !DefaultVReplicationConfig.StoreCompressedGTID,
				ParallelInsertWorkers:            DefaultVReplicationConfig.ParallelInsertWorkers,
				ParallelReplicationWorkers:       DefaultVReplicationConfig.ParallelReplicationWorkers,
				VStreamPacketSize:                DefaultVReplicationConfig.VStreamPacketSize,
				VStreamDynamicPacketSize:         !DefaultVReplicationConfig.VStreamDynamicPacketSize,
				VStreamBinlogRotationThreshold:   DefaultVReplicationConfig.VStreamBinlogRotationThreshold,
				VStreamMemoryBounds:              DefaultVReplicationConfig.VStreamMemoryBounds,
				VStreamDynamicPacketSizeOverride: true,
				TabletTypesStr:                   DefaultVReplicationConfig.TabletTypesStr,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			InitVReplicationConfigDefaults()
			got, err := NewVReplicationConfig(tt.config)
			if tt.wantErr == 0 {
				require.Equalf(t, tt.config, got.Overrides,
					"NewVReplicationConfig() overrides got = %v, want %v", got.Overrides, tt.config)
			}
			assert.Falsef(t, tt.wantErr > 0 && err == nil || tt.wantErr == 0 && err != nil,
				"NewVReplicationConfig() got num errors = %v, want %v", err, tt.wantErr)
			if tt.wantErr > 0 && err != nil {
				errors := strings.Split(err.Error(), ", ")
				assert.Lenf(t, errors, tt.wantErr, "NewVReplicationConfig() got num errors = %v, want %v", len(errors), tt.wantErr)
			}
			if tt.want == nil {
				require.Equalf(t, DefaultVReplicationConfig.Map(), got.Map(),
					"NewVReplicationConfig() Map got = %v, want %v", got.Map(), DefaultVReplicationConfig.Map())
			} else {
				tt.want.Overrides = tt.config
				require.Equal(t, tt.want.Map(), got.Map(),
					"NewVReplicationConfig() Map got = %v, want %v", got.Map(), tt.want.Map())
			}
		})
	}
}

func TestVReplicationConfigSourceOverrides(t *testing.T) {
	config, err := NewVReplicationConfig(map[string]string{
		"vreplication-parallel-replication-workers": "4",
		"vreplication-parallel-insert-workers":      "8",
		"vstream-packet-size":                       "1024",
		"vstream_dynamic_packet_size":               "false",
		"vstream_binlog_rotation_threshold":         "2048",
	})
	require.NoError(t, err)

	require.Equal(t, map[string]string{
		"vstream-packet-size":               "1024",
		"vstream-dynamic-packet-size":       "false",
		"vstream_binlog_rotation_threshold": "2048",
	}, config.SourceOverrides())
}

func TestVReplicationConfigSourceOverridesUseEffectiveValues(t *testing.T) {
	config, err := NewVReplicationConfig(map[string]string{
		"vstream-packet-size": "1024",
		"vstream_packet_size": "2048",
	})
	require.NoError(t, err)

	require.Equal(t, map[string]string{
		"vstream-packet-size": "2048",
	}, config.SourceOverrides())
}

// TestVReplicationConfigRejectsInvalidParallelWorkers verifies that
// negative worker counts are rejected at config-parse time. 0 is allowed
// (documented as "disable parallel apply"); see
// TestVReplicationConfigAcceptsZeroParallelReplicationWorkers below.
func TestVReplicationConfigRejectsInvalidParallelWorkers(t *testing.T) {
	for _, bad := range []string{"-1", "-5"} {
		t.Run(bad, func(t *testing.T) {
			_, err := NewVReplicationConfig(map[string]string{
				"vreplication-parallel-replication-workers": bad,
			})
			require.Error(t, err, "expected error for invalid value %q", bad)
			require.Contains(t, err.Error(), "vreplication-parallel-replication-workers")
			require.Contains(t, err.Error(), "must be >= 0")
		})
	}
}

func TestVReplicationConfigAcceptsZeroParallelReplicationWorkers(t *testing.T) {
	config, err := NewVReplicationConfig(map[string]string{
		"vreplication-parallel-replication-workers": "0",
	})
	require.NoError(t, err)
	require.Equal(t, 0, config.ParallelReplicationWorkers)
}

func TestVReplicationConfigSourceOverridesIncludeSourceConsumedWorkflowKeys(t *testing.T) {
	config, err := NewVReplicationConfig(map[string]string{
		"vreplication-experimental-flags":           "3",
		"vreplication-net-read-timeout":             "123",
		"vreplication-net-write-timeout":            "456",
		"vreplication-copy-phase-duration":          "2h",
		"vreplication-parallel-replication-workers": "4",
		"vreplication-parallel-insert-workers":      "8",
		"vstream-packet-size":                       "1024",
		"vstream_dynamic_packet_size":               "false",
		"vstream_binlog_rotation_threshold":         "2048",
		"vstream_memory_bounds":                     "false",
	})
	require.NoError(t, err)

	require.Equal(t, map[string]string{
		"vreplication-experimental-flags":   "3",
		"vreplication-net-read-timeout":     "123",
		"vreplication-net-write-timeout":    "456",
		"vreplication-copy-phase-duration":  "2h",
		"vstream-packet-size":               "1024",
		"vstream-dynamic-packet-size":       "false",
		"vstream_binlog_rotation_threshold": "2048",
		"vstream-memory-bounds":             "false",
	}, config.SourceOverrides())

	// Every key in Map(), the allowlist that vtctldclient validates
	// --config-overrides against, must be classified here as either
	// source-side (forwarded to the source tablets) or target-only. A key added
	// later fails this check until it is classified, so a source-side key can't
	// be accepted and stored but never reach the vstreamer.
	sourceKeys := map[string]string{ // accepted key -> key sent to the source
		"vreplication-experimental-flags":   "vreplication-experimental-flags",
		"vreplication-net-read-timeout":     "vreplication-net-read-timeout",
		"vreplication-net-write-timeout":    "vreplication-net-write-timeout",
		"vreplication-copy-phase-duration":  "vreplication-copy-phase-duration",
		"vstream-packet-size":               "vstream-packet-size",
		"vstream_packet_size":               "vstream-packet-size",
		"vstream-dynamic-packet-size":       "vstream-dynamic-packet-size",
		"vstream_dynamic_packet_size":       "vstream-dynamic-packet-size",
		"vstream_binlog_rotation_threshold": "vstream_binlog_rotation_threshold",
		"vstream-memory-bounds":             "vstream-memory-bounds",
		"vstream_memory_bounds":             "vstream-memory-bounds",
	}
	targetOnlyKeys := []string{
		"vreplication-retry-delay",
		"vreplication-max-time-to-retry-on-error",
		"relay-log-max-size",
		"relay_log_max_size",
		"relay-log-max-items",
		"relay_log_max_items",
		"vreplication-replica-lag-tolerance",
		"vreplication-heartbeat-update-interval",
		"vreplication-store-compressed-gtid",
		"vreplication-parallel-insert-workers",
		"vreplication-parallel-replication-workers",
		"max-row-json-bytes",
	}
	defaultConfig, err := NewVReplicationConfig(nil)
	require.NoError(t, err)
	defaults := defaultConfig.Map()
	for key, value := range defaults {
		keyConfig, err := NewVReplicationConfig(map[string]string{key: value})
		require.NoError(t, err, key)
		sentKey, isSourceKey := sourceKeys[key]
		isTargetOnlyKey := slices.Contains(targetOnlyKeys, key)
		require.NotEqual(t, isSourceKey, isTargetOnlyKey,
			"override key %q must be classified as exactly one of source-side or target-only", key)
		if isSourceKey {
			require.Equal(t, map[string]string{sentKey: value}, keyConfig.SourceOverrides(), key)
		} else {
			require.Empty(t, keyConfig.SourceOverrides(), key)
		}
	}
	require.Len(t, defaults, len(sourceKeys)+len(targetOnlyKeys), "a classified key is no longer accepted")
}

// TestVStreamMemoryBoundsOverride pins the override's key in Map(): vtctldclient's ParseConfigOverrides
// rejects any key that Map() does not list, so without it the documented
// `Workflow update --config-overrides vstream-memory-bounds=false` fails in the client.
func TestVStreamMemoryBoundsOverride(t *testing.T) {
	InitVReplicationConfigDefaults()

	cfg, err := NewVReplicationConfig(map[string]string{"vstream-memory-bounds": "false"})
	require.NoError(t, err)
	require.False(t, cfg.VStreamMemoryBounds)
	require.True(t, cfg.VStreamMemoryBoundsOverride)
	require.Equal(t, "false", cfg.Map()["vstream-memory-bounds"])

	defaults := GetDefaultVReplicationConfig()
	require.Equal(t, strconv.FormatBool(VStreamerMemoryBounds), defaults.Map()["vstream-memory-bounds"])
	require.False(t, defaults.VStreamMemoryBoundsOverride)

	t.Run("invalid value returns error", func(t *testing.T) {
		_, err := NewVReplicationConfig(map[string]string{"vstream-memory-bounds": "maybe"})
		require.ErrorContains(t, err, "vstream-memory-bounds")
	})
}

func TestMaxRowJSONBytesOverride(t *testing.T) {
	InitVReplicationConfigDefaults()
	cfg, err := NewVReplicationConfig(map[string]string{"max-row-json-bytes": "1048576"})
	require.NoError(t, err)
	require.Equal(t, int64(1048576), cfg.MaxRowJSONBytes)
	m := cfg.Map()
	require.Equal(t, "1048576", m["max-row-json-bytes"])
	require.NotContains(t, m, "max_row_json_bytes")

	t.Run("zero preserves default", func(t *testing.T) {
		cfg, err := NewVReplicationConfig(map[string]string{"max-row-json-bytes": "0"})
		require.NoError(t, err)
		require.Equal(t, int64(0), cfg.MaxRowJSONBytes)
	})
	t.Run("invalid value returns error", func(t *testing.T) {
		_, err := NewVReplicationConfig(map[string]string{"max-row-json-bytes": "notanumber"})
		require.Error(t, err)
		require.ErrorContains(t, err, "invalid value for max-row-json-bytes")
	})
	t.Run("negative value returns error", func(t *testing.T) {
		_, err := NewVReplicationConfig(map[string]string{"max-row-json-bytes": "-1"})
		require.Error(t, err)
		require.ErrorContains(t, err, "invalid value for max-row-json-bytes")
	})
	t.Run("underscore key returns error", func(t *testing.T) {
		_, err := NewVReplicationConfig(map[string]string{"max_row_json_bytes": "1048576"})
		require.Error(t, err)
		require.ErrorContains(t, err, "unknown vreplication config flag: max_row_json_bytes")
	})
}

func TestVReplicationMaxRowJSONBytesFlagRejectsNegative(t *testing.T) {
	fs := pflag.NewFlagSet("test", pflag.ContinueOnError)
	fs.SetOutput(io.Discard)
	registerFlags(fs)

	err := fs.Parse([]string{"--vreplication-max-row-json-bytes=-1"})
	require.Error(t, err)
	require.ErrorContains(t, err, "must be non-negative")
}

// TestVReplicationConfigCapsParallelReplicationWorkers pins the upper bound:
// the per-workflow override rejects values above the cap, and the tablet-wide
// flag value is clamped (each worker holds two MySQL connections per
// workflow, so an unbounded value could exhaust the target's max_connections).
func TestVReplicationConfigCapsParallelReplicationWorkers(t *testing.T) {
	_, err := NewVReplicationConfig(map[string]string{
		"vreplication-parallel-replication-workers": "65",
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "must be at most 64")

	require.Equal(t, 64, cappedParallelReplicationWorkers(1000))
	require.Equal(t, 4, cappedParallelReplicationWorkers(4))
}
