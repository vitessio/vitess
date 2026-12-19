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

package tabletserver

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/spf13/pflag"

	"vitess.io/vitess/go/protoutil"
	"vitess.io/vitess/go/vt/mysqlctl"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/maintained"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/maintained/checksum"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/base"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/throttlerapp"
)

// maintainedStateFlags are the maintained-state engine's settings. The engine
// exists only when enabled is set: with it off there is no engine, no stats,
// no debug handler and no log line.
type maintainedStateFlags struct {
	enabled bool
	cfg     maintained.Config
	// checksumTables are the tables whose checksums are kept.
	checksumTables []string
	// keyspace is the tablet's keyspace: a checksum table qualified with
	// another keyspace is not kept.
	keyspace string
	// checkpoints turns checkpoints on, in cfg.CheckpointDir if set, or
	// else in the tablet's directory (see checkpointDir).
	checkpoints bool
}

// checkpointDir returns where the tablet with the given uid keeps its
// maintained-state checkpoints, or "" if checkpoints are off. The default
// is in the tablet's directory, on the volume that holds MySQL's data in
// the usual layout: the checkpoints are lost when that is, as the data they
// describe is.
func (f maintainedStateFlags) checkpointDir(uid uint32) string {
	switch {
	case f.cfg.CheckpointDir != "":
		return f.cfg.CheckpointDir
	case f.checkpoints:
		return filepath.Join(mysqlctl.TabletDir(uid), "maintained-state")
	}
	return ""
}

// SetMaintainedStateCheckpointDirForTesting sets --maintained-state-checkpoint-dir
// and returns a function that restores it.
func SetMaintainedStateCheckpointDirForTesting(dir string) func() {
	old := maintainedState.cfg.CheckpointDir
	maintainedState.cfg.CheckpointDir = dir
	return func() { maintainedState.cfg.CheckpointDir = old }
}

// RemoveMaintainedStateCheckpoints removes the tablet's maintained-state
// checkpoints. The tablet manager calls it before it restores MySQL's data
// from a backup, which the checkpoints wouldn't describe.
func RemoveMaintainedStateCheckpoints(uid uint32) error {
	dir := maintainedState.checkpointDir(uid)
	if err := maintained.RemoveCheckpoints(dir); err != nil {
		return vterrors.Wrapf(err, "removing maintained-state checkpoints in %s", dir)
	}
	return nil
}

var maintainedState = maintainedStateFlags{cfg: maintained.DefaultConfig()}

func init() {
	servenv.OnParseFor("vttablet", registerMaintainedStateFlags)
}

func registerMaintainedStateFlags(fs *pflag.FlagSet) {
	fs.BoolVar(&maintainedState.enabled, "maintained-state", maintainedState.enabled, "Keep maintained-state instances (such as table checksums) current from the binlog stream. Experimental.")
	fs.BoolVar(&maintainedState.checkpoints, "maintained-state-checkpoints", maintainedState.checkpoints, "Write each maintained-state value, with its GTID position, to a file every --maintained-state-checkpoint-interval and as the engine stops. After a restart or a tablet type change, a value continues from its checkpoint through the binlog instead of being seeded, if MySQL has executed the checkpoint's position and still has the binlogs after it. A restore from a backup removes the checkpoints. Files go in the tablet's directory, or in --maintained-state-checkpoint-dir.")
	fs.StringVar(&maintainedState.cfg.CheckpointDir, "maintained-state-checkpoint-dir", maintainedState.cfg.CheckpointDir, "Where maintained-state checkpoints are written; setting it turns them on. Use a directory on the volume that holds MySQL's data. Default: maintained-state in the tablet's directory, with --maintained-state-checkpoints.")
	fs.DurationVar(&maintainedState.cfg.CheckpointInterval, "maintained-state-checkpoint-interval", maintainedState.cfg.CheckpointInterval, "How often maintained-state values are written to --maintained-state-checkpoint-dir.")
	fs.DurationVar(&maintainedState.cfg.LockWaitTimeout, "maintained-state-lock-wait-timeout", maintainedState.cfg.LockWaitTimeout, "How long a maintained-state seed waits for its table lock. At least 1s.")
	fs.IntVar(&maintainedState.cfg.MaxConcurrentSeeds, "maintained-state-max-concurrent-seeds", maintainedState.cfg.MaxConcurrentSeeds, "How many maintained-state seeds may run at once. At least 1.")
	fs.DurationVar(&maintainedState.cfg.RefreshInterval, "maintained-state-refresh-interval", maintainedState.cfg.RefreshInterval, "How often each maintained-state value is seeded anew while it keeps serving, to replace a value that stopped matching its table without the binlog showing it, such as after a write with sql_log_bin off. A refresh that finds the value differed is counted in MaintainedStateRefreshes and logged. 0 disables.")
	fs.IntVar(&maintainedState.cfg.SeedChunkBuffer, "maintained-state-seed-chunk-buffer", maintainedState.cfg.SeedChunkBuffer, "Memory, in bytes, that chunked maintained-state seeds may use to buffer row changes while they read a chunk, so that the chunk can be brought up to date without restarting the binlog stream. One budget for all of the tablet's seeds, however many tables seed at once. A chunk whose buffer runs out takes a locked snapshot or restarts the stream instead. 0 turns the buffer off.")
	fs.DurationVar(&maintainedState.cfg.SeedStreamWait, "maintained-state-seed-stream-wait", maintainedState.cfg.SeedStreamWait, "How long a lock-free chunk of a maintained-state seed may wait for the binlog stream to catch up with its snapshot, which it holds open meanwhile. It stops waiting sooner if the stream makes no progress for --maintained-state-lock-wait-timeout. A chunk that stops waiting takes a locked snapshot instead. At least --maintained-state-lock-wait-timeout.")
	fs.DurationVar(&maintainedState.cfg.SeedChunkDuration, "maintained-state-seed-chunk-duration", maintainedState.cfg.SeedChunkDuration, "How long a maintained-state seed may hold one consistent snapshot, which holds back InnoDB purge. A table with a primary key is read in chunks, each from its own snapshot held about this long, if Vitess can order the key's leading column as MySQL does: an integer, decimal, date or time, binary, or UTF-8 or ASCII text column. 0 reads every table from one snapshot.")
	fs.BoolVar(&maintainedState.cfg.LockChunks, "maintained-state-seed-lock-chunks", maintainedState.cfg.LockChunks, "Take every chunk's snapshot of a chunked maintained-state seed under a brief table lock, as the first chunk's is. By default the later chunks take their snapshots without a lock, and use the binlog stream to bring rows changed meanwhile back to the snapshot's position.")
	fs.StringSliceVar(&maintainedState.checksumTables, "maintained-checksum-tables", maintainedState.checksumTables, "Tables of the tablet's database whose row checksums are kept current, comparable between a primary and its replicas at one GTID position. Write keyspace.table to keep a table's checksum only on the tablets of that keyspace; a table without a keyspace is kept on every tablet. Write table:width to also keep a checksum per range of width values of the table's leading primary key column, which must be an integer column. Write table:#n instead to keep n hash buckets (2 to 4096), by a hash of the primary key, for a key of any type: a mismatch then names buckets, but finding their rows takes a scan of the table. Requires --maintained-state.")
}

// parseChecksumTable parses a --maintained-checksum-tables entry: a table
// name, optionally qualified as keyspace.table and followed by :width to
// keep buckets of that width, or by :#n to keep n hash buckets. It returns the entry's keyspace, or "" if it
// names none.
func parseChecksumTable(entry string) (checksum.Spec, string, error) {
	name, width, ok := strings.Cut(entry, ":")
	keyspace, table, qualified := strings.Cut(strings.TrimSpace(name), ".")
	if !qualified {
		keyspace, table = "", keyspace
	}
	spec := checksum.Spec{Table: strings.TrimSpace(table)}
	if spec.Table == "" || (qualified && strings.TrimSpace(keyspace) == "") {
		return spec, "", vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "--maintained-checksum-tables: %q has no table name, or an empty keyspace", entry)
	}
	if n, hashed := strings.CutPrefix(strings.TrimSpace(width), "#"); ok && hashed {
		h, err := strconv.ParseUint(n, 10, 64)
		if err != nil || h < 2 || h > checksum.MaxBuckets {
			return spec, "", vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "--maintained-checksum-tables: %q: the number of hash buckets must be 2 to %d", entry, checksum.MaxBuckets)
		}
		spec.HashBuckets = h
	} else if ok {
		w, err := strconv.ParseUint(strings.TrimSpace(width), 10, 64)
		if err != nil || w == 0 {
			return spec, "", vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "--maintained-checksum-tables: %q: the bucket width must be a positive integer", entry)
		}
		spec.BucketWidth = w
	}
	return spec, strings.TrimSpace(keyspace), nil
}

// maintainedEngine is the part of the maintained-state engine the state
// manager drives.
type maintainedEngine interface {
	Open(tabletType topodatapb.TabletType)
	Close()
}

// initMaintainedState builds the maintained-state engine if it is enabled. It
// runs from InitDBConfig, once the database settings are known, and fails it
// if the settings are invalid.
func (tsv *TabletServer) initMaintainedState(flags maintainedStateFlags) error {
	if !flags.enabled {
		if len(flags.checksumTables) > 0 {
			return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "--maintained-checksum-tables requires --maintained-state")
		}
		return nil
	}
	if tsv.maintained != nil {
		return nil
	}
	if flags.cfg.CheckpointDir = flags.checkpointDir(tsv.alias.GetUid()); flags.cfg.CheckpointDir != "" {
		// Owner only: a checkpoint holds hashes of the table's rows.
		if err := os.MkdirAll(flags.cfg.CheckpointDir, 0o700); err != nil {
			return vterrors.Wrap(err, "maintained-state checkpoint directory")
		}
	}
	e, err := maintained.NewEngine(flags.cfg, tsv.vstreamer, tsv.config.DB.FilteredWithDB(), tsv.config.DB.DBName, tsv.env.Parser())
	if err != nil {
		return vterrors.Wrap(err, "maintained-state")
	}
	e.ExportStats(tsv.exporter)
	e.SetCollationEnv(tsv.env.CollationEnv())
	e.SetThrottler(throttle.NewBackgroundClient(tsv.lagThrottler, throttlerapp.MaintainedStateName, base.UndefinedScope))
	e.Register(checksum.NewMaintainer())
	for _, entry := range flags.checksumTables {
		if entry = strings.TrimSpace(entry); entry == "" {
			continue
		}
		spec, ks, err := parseChecksumTable(entry)
		if err != nil {
			return err
		}
		if ks != "" && ks != flags.keyspace {
			continue
		}
		if err := e.Add(spec); err != nil {
			return vterrors.Wrapf(err, "maintained-state: checksum of %s", spec.Table)
		}
	}
	tsv.maintained = e
	tsv.sm.maintained = e
	tsv.exporter.HandleFunc("/debug/maintained", e.ServeStatus)
	tsv.exporter.HandleFunc("/debug/maintained/capture", e.ServeCapture)
	return nil
}

// MaintainedCapture is part of the Controller interface: it returns a
// maintained-state instance's value at a GTID position, as JSON.
func (tsv *TabletServer) MaintainedCapture(ctx context.Context, req *tabletmanagerdatapb.MaintainedCaptureRequest) (*tabletmanagerdatapb.MaintainedCaptureResponse, error) {
	if tsv.maintained == nil {
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "maintained state is off on this tablet (--maintained-state)")
	}
	timeout, _, err := protoutil.DurationFromProto(req.Timeout)
	if err == nil && timeout < 0 {
		err = vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "%v is negative", timeout)
	}
	if err != nil {
		return nil, vterrors.Wrap(vterrors.New(vtrpcpb.Code_INVALID_ARGUMENT, err.Error()), "timeout")
	}
	c, err := tsv.maintained.Capture(ctx, req.Key, req.Position, timeout)
	if err != nil {
		return nil, err
	}
	value, err := json.Marshal(c.Value)
	if err != nil {
		return nil, vterrors.Wrapf(err, "instance %s", c.Key)
	}
	return &tabletmanagerdatapb.MaintainedCaptureResponse{Key: c.Key, Position: c.Position, Value: value}, nil
}
