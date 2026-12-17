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

package maintained

import (
	"context"
	"encoding/json"
	"errors"
	"hash/crc32"
	"io/fs"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"time"

	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/vt/log"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vterrors"
)

// A checkpoint is an instance's value and position, written to a file in
// Config.CheckpointDir every Config.CheckpointInterval and when the engine
// closes, so that after a restart, or a change of tablet type, the instance
// continues from it rather than being seeded anew: a seed of a large table
// takes long, and on a primary holds back purge.
//
// The file is the tablet's own, not a sidecar table: a replica can't write
// to MySQL, and a primary's writes would replicate. A checkpoint is used
// only by the first seed after the engine opens or the instance is added,
// and only if its maintainer decodes it for the instance's spec and MySQL
// has executed its position and still has the binlogs from it on. The
// stream then continues from that position. A checkpoint is a correct value
// at its position whenever it was written, so one left behind, say by a
// write that raced Remove, is at worst stale, and costs a longer catch-up.

// CheckpointMaintainer is a Maintainer whose values can be checkpointed.
type CheckpointMaintainer interface {
	Maintainer
	// Encode returns v, a value of spec, as bytes that Decode turns back
	// into an equal value. It encodes committed changes only.
	Encode(spec Spec, v Value) ([]byte, error)
	// Decode returns the value data encodes, or an error if data isn't a
	// value of spec as the maintainer keeps it now, such as after spec's
	// options changed.
	Decode(spec Spec, data []byte) (Value, error)
}

// Checkpoint results, the label of MaintainedStateCheckpoints.
const (
	checkpointWritten  = "written"
	checkpointResumed  = "resumed"
	checkpointRejected = "rejected"
	checkpointFailed   = "failed"
)

const checkpointVersion = 1

// checkpointFile is a checkpoint's contents.
type checkpointFile struct {
	Version   int       `json:"version"`
	Database  string    `json:"database"`
	Key       string    `json:"key"`
	Position  string    `json:"position"`
	WrittenAt time.Time `json:"written_at"`
	Value     []byte    `json:"value"`
	// CRC is the CRC-32C of Value, to tell a damaged file.
	CRC uint32 `json:"crc"`
}

var crcTable = crc32.MakeTable(crc32.Castagnoli)

func (e *Engine) checkpointPath(key Key) string {
	return filepath.Join(e.cfg.CheckpointDir, url.PathEscape(e.dbName)+"."+url.PathEscape(key.Kind)+"."+url.PathEscape(key.Table)+".checkpoint")
}

// writeCheckpoints writes a checkpoint of every serving instance whose
// position moved since its last one.
func (e *Engine) writeCheckpoints() {
	if e.cfg.CheckpointDir == "" {
		return
	}
	e.mu.Lock()
	ins := make([]*instance, 0, len(e.instances))
	for _, in := range e.instances {
		ins = append(ins, in)
	}
	e.mu.Unlock()
	for _, in := range ins {
		e.writeCheckpoint(in)
	}
}

func (e *Engine) writeCheckpoint(in *instance) {
	cm, ok := in.maint.(CheckpointMaintainer)
	if !ok {
		return
	}
	key := in.spec.Key()
	in.mu.Lock()
	if !in.servingLocked() || in.pos.Equal(in.checkpointPos) {
		in.mu.Unlock()
		return
	}
	data, err := cm.Encode(in.spec, in.value)
	pos := in.pos
	in.mu.Unlock()
	if err == nil {
		err = e.writeCheckpointFile(key, pos, data)
	}
	if err != nil {
		e.stats.checkpointed(checkpointFailed)
		log.Warn("Maintained-state checkpoint failed", slog.String("instance", key.String()), slog.Any("error", err))
		return
	}
	in.mu.Lock()
	in.checkpointPos = pos
	in.mu.Unlock()
	e.stats.checkpointed(checkpointWritten)
}

// removeCheckpoint removes key's checkpoint, if any: its instance was
// removed.
func (e *Engine) removeCheckpoint(key Key) {
	if e.cfg.CheckpointDir == "" {
		return
	}
	if err := os.Remove(e.checkpointPath(key)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		log.Warn("Maintained-state checkpoint not removed", slog.String("instance", key.String()), slog.Any("error", err))
	}
}

// writeCheckpointFile writes the file whole, or leaves the last one.
func (e *Engine) writeCheckpointFile(key Key, pos replication.Position, data []byte) error {
	b, err := json.Marshal(checkpointFile{
		Version:   checkpointVersion,
		Database:  e.dbName,
		Key:       key.String(),
		Position:  replication.EncodePosition(pos),
		WrittenAt: time.Now().UTC(),
		Value:     data,
		CRC:       crc32.Checksum(data, crcTable),
	})
	if err != nil {
		return err
	}
	if err := os.MkdirAll(e.cfg.CheckpointDir, 0o700); err != nil {
		return err
	}
	path := e.checkpointPath(key)
	f, err := os.CreateTemp(e.cfg.CheckpointDir, filepath.Base(path)+".*.tmp")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// resume returns the value and position of in's checkpoint, or false if it
// has none that can be used.
func (e *Engine) resume(ctx context.Context, in *instance) (Value, replication.Position, bool) {
	cm, ok := in.maint.(CheckpointMaintainer)
	if !ok || e.cfg.CheckpointDir == "" {
		return nil, replication.Position{}, false
	}
	key := in.spec.Key()
	v, pos, err := e.readCheckpoint(ctx, cm, in.spec)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil, replication.Position{}, false
	case err != nil:
		e.stats.checkpointed(checkpointRejected)
		log.Info("Maintained-state checkpoint not used; seeding", slog.String("instance", key.String()), slog.Any("reason", err))
		return nil, replication.Position{}, false
	}
	e.stats.checkpointed(checkpointResumed)
	log.Info("Maintained-state instance resumed from its checkpoint", slog.String("instance", key.String()), slog.String("position", replication.EncodePosition(pos)))
	in.mu.Lock()
	in.checkpointPos = pos
	in.mu.Unlock()
	return v, pos, true
}

func (e *Engine) readCheckpoint(ctx context.Context, cm CheckpointMaintainer, spec Spec) (Value, replication.Position, error) {
	key := spec.Key()
	b, err := os.ReadFile(e.checkpointPath(key))
	if err != nil {
		return nil, replication.Position{}, err
	}
	var f checkpointFile
	if err := json.Unmarshal(b, &f); err != nil {
		return nil, replication.Position{}, vterrors.Wrap(err, "unreadable checkpoint")
	}
	switch {
	case f.Version != checkpointVersion:
		return nil, replication.Position{}, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "checkpoint version %d", f.Version)
	case f.Database != e.dbName || f.Key != key.String():
		return nil, replication.Position{}, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "checkpoint of %s in %s", f.Key, f.Database)
	case crc32.Checksum(f.Value, crcTable) != f.CRC:
		return nil, replication.Position{}, vterrors.New(vtrpcpb.Code_DATA_LOSS, "damaged checkpoint")
	}
	pos, err := replication.DecodePosition(f.Position)
	if err != nil {
		return nil, replication.Position{}, err
	}
	executed, purged, err := e.binlogPositions(ctx)
	if err != nil {
		return nil, replication.Position{}, err
	}
	switch {
	case !executed.AtLeast(pos):
		// Such as after MySQL was restored from an older backup.
		return nil, replication.Position{}, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "MySQL has not executed the checkpoint's position %s", f.Position)
	case !pos.AtLeast(purged):
		// The binlog from the checkpoint on is gone: the stream couldn't
		// start there.
		return nil, replication.Position{}, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "MySQL has purged binlogs past the checkpoint's position %s", f.Position)
	}
	v, err := cm.Decode(spec, f.Value)
	if err != nil {
		return nil, replication.Position{}, err
	}
	return v, pos, nil
}

// binlogPositions returns MySQL's @@global.gtid_executed and
// @@global.gtid_purged.
func (e *Engine) binlogPositions(ctx context.Context) (executed, purged replication.Position, err error) {
	conn, err := e.cp.Connect(ctx)
	if err != nil {
		return executed, purged, err
	}
	defer conn.Close()
	qr, err := conn.ExecuteFetch("select @@global.gtid_executed, @@global.gtid_purged", 1, false)
	if err != nil {
		return executed, purged, err
	}
	var sets [2]replication.GTIDSet
	for i := range sets {
		if sets[i], err = replication.ParseMysql56GTIDSet(qr.Rows[0][i].ToString()); err != nil {
			return executed, purged, err
		}
	}
	return replication.Position{GTIDSet: sets[0]}, replication.Position{GTIDSet: sets[1]}, nil
}

// checkpointLoop writes checkpoints every CheckpointInterval until ctx is
// done.
func (e *Engine) checkpointLoop(ctx context.Context) {
	t := time.NewTicker(e.cfg.CheckpointInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			e.writeCheckpoints()
		}
	}
}
