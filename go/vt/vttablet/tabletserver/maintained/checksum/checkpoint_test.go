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

package checksum

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vttablet/rowhash"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/maintained"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/vstreamer/testenv"
)

// seedCounter counts a Maintainer's seeds, chunks included.
type seedCounter struct {
	*Maintainer
	seeds atomic.Int64
}

func (s *seedCounter) Seed(ctx context.Context, spec maintained.Spec, src *maintained.SeedSource) (maintained.Value, error) {
	s.seeds.Add(1)
	return s.Maintainer.Seed(ctx, spec, src)
}

func newCheckpointEngine(t *testing.T, m maintained.Maintainer, dir string) *maintained.Engine {
	t.Helper()
	cfg := testConfig()
	cfg.SeedChunkDuration, cfg.SeedBatchRows = time.Nanosecond, 50
	cfg.CheckpointDir, cfg.CheckpointInterval = dir, time.Hour
	e, err := maintained.NewEngine(cfg, &tapStreamer{}, env.TabletEnv.Config().DB.FilteredWithDB(), testenv.DBName, sqlparser.NewTestParser())
	require.NoError(t, err)
	e.Register(m)
	e.Open(topodatapb.TabletType_PRIMARY)
	t.Cleanup(e.Close)
	return e
}

// TestChecksumCheckpointRoundTrip: a value decoded from its encoding is the
// same value, buckets included, and Decode refuses another hash version's,
// table's or bucket width's.
func TestChecksumCheckpointRoundTrip(t *testing.T) {
	exec(t, "create table cck (id bigint primary key, v varchar(20), n int)",
		"insert into cck with recursive s(n) as (select 1 union all select n + 1 from s where n < 300) select n, concat('v', n), n % 7 from s")
	t.Cleanup(func() { exec(t, "drop table if exists cck") })
	m := NewMaintainer()
	for _, spec := range []Spec{{Table: "cck"}, {Table: "cck", BucketWidth: 50}, {Table: "cck", HashBuckets: 16}} {
		v, _ := freshValue(t, m, spec)
		data, err := m.Encode(spec, v)
		require.NoError(t, err)
		got, err := m.Decode(spec, data)
		require.NoError(t, err)
		assert.Equal(t, v.Snapshot(), got.Snapshot())

		_, err = m.Decode(Spec{Table: "other", BucketWidth: spec.BucketWidth}, data)
		require.ErrorContains(t, err, "a checkpoint of table cck")
		_, err = m.Decode(Spec{Table: "cck", BucketWidth: 7, HashBuckets: spec.HashBuckets}, data)
		require.ErrorContains(t, err, "bucket width")
		_, err = m.Decode(Spec{Table: "cck", BucketWidth: spec.BucketWidth, HashBuckets: 8}, data)
		require.ErrorContains(t, err, "hash buckets")

		var c map[string]any
		require.NoError(t, json.Unmarshal(data, &c))
		assert.EqualValues(t, rowhash.Version, c["hash_version"])
		c["hash_version"] = rowhash.Version + 1
		other, err := json.Marshal(c)
		require.NoError(t, err)
		_, err = m.Decode(spec, other)
		require.ErrorContains(t, err, "hash version")
	}
}

// TestChecksumCheckpointResume: a bucketed checksum, seeded in chunks,
// continues in a new engine from the checkpoint the old one wrote as it
// closed, without a seed, through writes made while no engine ran and
// writes that go on as it catches up: it equals a fresh seed after.
func TestChecksumCheckpointResume(t *testing.T) {
	exec(t, "create table ccp (id bigint primary key, v varchar(20))",
		"insert into ccp with recursive s(n) as (select 1 union all select n + 1 from s where n < 500) select n, 'x' from s")
	t.Cleanup(func() { exec(t, "drop table if exists ccp") })
	dir := t.TempDir()
	spec := Spec{Table: "ccp", BucketWidth: 100}

	m1 := &seedCounter{Maintainer: NewMaintainer()}
	e1 := newCheckpointEngine(t, m1, dir)
	require.NoError(t, e1.Add(spec))
	waitServing(t, e1, spec.Key())
	finalCheck(t, e1, m1.Maintainer, spec)
	require.Greater(t, m1.seeds.Load(), int64(1), "seeded in chunks")
	e1.Close()

	exec(t, "insert into ccp values (1000, 'new')", "update ccp set v = 'changed' where id = 250", "delete from ccp where id = 420")

	w := startWriters(t, 2, nil, func(rng *rand.Rand, worker int, conn *mysql.Conn) error {
		id := 1 + rng.IntN(600)
		return execTxn(conn, fmt.Sprintf("insert into ccp values (%d, 'w%d') on duplicate key update v = values(v)", id, worker))
	})
	m2 := &seedCounter{Maintainer: NewMaintainer()}
	e2 := newCheckpointEngine(t, m2, dir)
	require.NoError(t, e2.Add(spec))
	waitServing(t, e2, spec.Key())
	time.Sleep(100 * time.Millisecond)
	w.stop()
	require.Positive(t, w.n.Load())
	finalCheck(t, e2, m2.Maintainer, spec)
	assert.Zero(t, m2.seeds.Load(), "resumed, not seeded")
}
