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
	"errors"
	"log/slog"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/vt/dbconfigs"
	"vitess.io/vitess/go/vt/log"
	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/throttlerapp"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/vstreamer"
)

// Streamer is the part of the vstreamer engine the maintained-state engine
// uses.
type Streamer interface {
	StreamInProcess(ctx context.Context, startPos replication.Position, filter *binlogdatapb.Filter,
		throttlerApp throttlerapp.Name, send vstreamer.InProcessSendFunc, options *binlogdatapb.VStreamOptions) error
}

// Config holds the engine's settings. Validate checks them.
type Config struct {
	// LockWaitTimeout bounds how long a seed waits for its table lock.
	LockWaitTimeout time.Duration
	// MaxConcurrentSeeds bounds how many seeds run at once.
	MaxConcurrentSeeds int
	// MinRetryDelay and MaxRetryDelay bound the backoff between failed seeds
	// and between failed stream attempts.
	MinRetryDelay time.Duration
	MaxRetryDelay time.Duration
	// MaxStreamFailures is how many stream attempts in a row may fail
	// without applying anything before every instance is reseeded, in case
	// the stream can't continue from their position (purged binlogs, say).
	MaxStreamFailures int
	// StableAfter is how long a seeded value must keep serving for its
	// invalidation to be reseeded at once. A value invalidated sooner is a
	// quick invalidation: its next seed waits MinRetryDelay, doubling with
	// each quick invalidation in a row, up to MaxReseedDelay. Each seed locks
	// the table briefly and scans it, so a workload that keeps invalidating a
	// value (say, a session that logs MINIMAL row images) must not keep
	// reseeding it.
	StableAfter time.Duration
	// MaxReseedDelay bounds the wait after a quick invalidation.
	MaxReseedDelay time.Duration
	// RefreshInterval, if set, is how often each instance is seeded anew
	// while it serves, to replace a value that stopped matching its table
	// without the binlog showing it (see refresh.go).
	RefreshInterval time.Duration
	// CheckpointDir, if set, is where the engine writes checkpoints of its
	// instances, every CheckpointInterval and when it closes, to continue
	// from after a restart rather than seed anew (see checkpoint.go).
	CheckpointDir      string
	CheckpointInterval time.Duration
	// SeedChunkDuration bounds how long a seed holds one consistent
	// snapshot, which holds back InnoDB purge while it lasts. A seed of an
	// instance whose maintainer is a ChunkMaintainer, of a table whose
	// primary key leads with a column Go orders as MySQL does (see
	// keyForColumn), reads its table in chunks, each from its own snapshot,
	// held for about this long (see chunk.go).
	// Zero seeds every table from one snapshot.
	SeedChunkDuration time.Duration
	// SeedBatchRows is how many rows each query of a chunked seed reads.
	SeedBatchRows int
	// SeedChunkBuffer bounds the memory, in bytes, of the row changes that
	// chunked seeds buffer while they read a chunk, to bring the chunk up to
	// date without restarting the stream. It is one budget for all of the
	// engine's seeds. A chunk whose buffer runs out of it takes a locked
	// snapshot or restarts the stream; zero restarts it for every chunk.
	SeedChunkBuffer int
	// SeedStreamWait bounds how long a lock-free chunk waits for the stream
	// to pass its snapshot's high position, while its snapshot is open. The
	// chunk gives up sooner if the stream makes no progress for
	// LockWaitTimeout, and then takes a locked snapshot.
	SeedStreamWait time.Duration
	// LockChunks makes every chunk of a chunked seed take its snapshot
	// under a table lock, as the first does. By default the later chunks
	// take lock-free snapshots (see lockfree.go).
	LockChunks bool
}

// DefaultConfig returns the default settings.
func DefaultConfig() Config {
	return Config{
		LockWaitTimeout:    2 * time.Second,
		MaxConcurrentSeeds: 1,
		MinRetryDelay:      time.Second,
		MaxRetryDelay:      5 * time.Minute,
		MaxStreamFailures:  5,
		StableAfter:        10 * time.Minute,
		MaxReseedDelay:     time.Hour,
		SeedChunkDuration:  10 * time.Second,
		SeedBatchRows:      10000,
		SeedChunkBuffer:    64 << 20,
		SeedStreamWait:     30 * time.Second,
		CheckpointInterval: 5 * time.Minute,
	}
}

// Validate reports the first invalid setting.
func (c Config) Validate() error {
	switch {
	case c.LockWaitTimeout < time.Second:
		return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "lock wait timeout %v is below 1s", c.LockWaitTimeout)
	case c.MaxConcurrentSeeds < 1:
		return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "max concurrent seeds %d is below 1", c.MaxConcurrentSeeds)
	case c.MinRetryDelay <= 0 || c.MaxRetryDelay < c.MinRetryDelay:
		return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "retry delays %v..%v are invalid", c.MinRetryDelay, c.MaxRetryDelay)
	case c.MaxStreamFailures < 1:
		return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "max stream failures %d is below 1", c.MaxStreamFailures)
	case c.StableAfter <= 0:
		return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "stable-after %v is not positive", c.StableAfter)
	case c.MaxReseedDelay < c.MinRetryDelay:
		return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "max reseed delay %v is below the min retry delay %v", c.MaxReseedDelay, c.MinRetryDelay)
	case c.SeedChunkDuration < 0:
		return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "seed chunk duration %v is negative", c.SeedChunkDuration)
	case c.CheckpointDir != "" && c.CheckpointInterval <= 0:
		return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "checkpoint interval %v is not positive", c.CheckpointInterval)
	case c.RefreshInterval < 0:
		return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "refresh interval %v is negative", c.RefreshInterval)
	case c.SeedStreamWait < c.LockWaitTimeout:
		return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "seed stream wait %v is below the lock wait timeout %v", c.SeedStreamWait, c.LockWaitTimeout)
	case c.SeedChunkBuffer < 0:
		return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "seed chunk buffer %d is negative", c.SeedChunkBuffer)
	case c.SeedChunkDuration > 0 && c.SeedBatchRows < 2:
		return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "seed batch rows %d is below 2", c.SeedBatchRows)
	}
	return nil
}

// Engine keeps maintained-state instances on one tablet.
type Engine struct {
	cfg      Config
	streamer Streamer
	cp       dbconfigs.Connector
	dbName   string
	parser   *sqlparser.Parser

	mu          sync.Mutex
	maintainers map[string]Maintainer
	// mysqlUUID is MySQL's @@server_uuid, cached for checkpoints from
	// the first time they need it after Open.
	mysqlUUID  string
	instances  map[Key]*instance
	open       bool
	tabletType topodatapb.TabletType
	ctx        context.Context
	cancel     context.CancelFunc
	wake       chan struct{}
	seedSem    chan struct{}
	// bufBudget is the memory all seeds' chunk buffers share.
	bufBudget *bufferBudget
	wg        sync.WaitGroup
	stats     *engineStats

	// throttler, if set, is checked before each seed, as throttleApp.
	throttler   *throttle.Client
	throttleApp throttlerapp.Name
	collEnv     *collations.Environment
	// refreshing counts the refreshes in progress.
	refreshing atomic.Int64
}

// NewEngine returns a closed engine. cp connects to the tablet's database,
// named dbName, for seeds.
func NewEngine(cfg Config, streamer Streamer, cp dbconfigs.Connector, dbName string, parser *sqlparser.Parser) (*Engine, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &Engine{
		cfg:         cfg,
		streamer:    streamer,
		cp:          cp,
		dbName:      dbName,
		parser:      parser,
		maintainers: make(map[string]Maintainer),
		instances:   make(map[Key]*instance),
		wake:        make(chan struct{}, 1),
		seedSem:     make(chan struct{}, cfg.MaxConcurrentSeeds),
		bufBudget:   newBufferBudget(cfg.SeedChunkBuffer),
		throttleApp: throttlerapp.MaintainedStateName,
		collEnv:     collations.MySQL8(),
	}, nil
}

// SetCollationEnv sets the collations a chunked seed orders text keys with:
// the tablet's. The default is MySQL 8's. Call it before Open.
func (e *Engine) SetCollationEnv(env *collations.Environment) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.collEnv = env
}

// SetThrottler makes every seed wait until c's throttler lets it start, as
// Online DDL and VReplication do: a seed holds a consistent snapshot, which
// holds back InnoDB purge, and reads its table in full. Call it before Open.
func (e *Engine) SetThrottler(c *throttle.Client) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.throttler = c
}

// waitThrottler returns once the throttler lets a seed of in start, or ctx
// is done. While it waits, in's status says so.
func (e *Engine) waitThrottler(ctx context.Context, in *instance) error {
	for waited := false; ; waited = true {
		e.mu.Lock()
		c, app := e.throttler, e.throttleApp
		e.mu.Unlock()
		if c == nil {
			return nil
		}
		if _, ok := c.ThrottleCheckOKOrWaitAppName(ctx, app); ok {
			if waited {
				in.setThrottled(false)
			}
			return nil
		}
		if err := ctx.Err(); err != nil {
			in.setThrottled(false)
			return err
		}
		if !waited {
			in.setThrottled(true)
			e.stats.seedThrottled()
		}
	}
}

// Register adds a maintainer. Register it before adding its instances.
func (e *Engine) Register(m Maintainer) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.maintainers[m.Kind()] = m
}

// Open starts the engine for a tablet of type tabletType. Instances whose
// maintainer runs on that type are seeded and kept. If the engine is already
// open for another tablet type, Open closes it first, so every instance is
// reseeded for the new type.
func (e *Engine) Open(tabletType topodatapb.TabletType) {
	e.mu.Lock()
	if e.open && e.tabletType == tabletType {
		e.mu.Unlock()
		return
	}
	reopen := e.open
	e.mu.Unlock()
	if reopen {
		e.Close()
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	if e.open {
		return
	}
	e.open = true
	e.tabletType = tabletType
	e.mysqlUUID = ""
	e.ctx, e.cancel = context.WithCancel(context.Background())
	for _, in := range e.instances {
		in.mu.Lock()
		in.state, in.reason = StateSeeding, ReasonSeeding
		in.failures, in.nextAttempt = 0, time.Time{}
		in.invalidatedAt = time.Time{}
		in.tryCheckpoint = true
		in.mu.Unlock()
	}
	e.wg.Go(e.run)
	if e.cfg.CheckpointDir != "" {
		ctx := e.ctx
		e.wg.Go(func() { e.checkpointLoop(ctx) })
	}
	e.signal()
}

// Close stops the engine: it cancels seeds and the stream, and waits for them.
// Instances are kept, without values, for the next Open.
func (e *Engine) Close() {
	e.mu.Lock()
	if !e.open {
		e.mu.Unlock()
		return
	}
	e.open = false
	e.cancel()
	e.mu.Unlock()
	e.wg.Wait()
	// The stream has stopped: the values are as they will be when the
	// engine opens again, from these checkpoints.
	e.writeCheckpoints()

	e.mu.Lock()
	defer e.mu.Unlock()
	for _, in := range e.instances {
		in.mu.Lock()
		e.dropRefreshLocked(in, "")
		in.invalidateLocked(ReasonClosed)
		in.mu.Unlock()
	}
}

// Add admits an instance. It is seeded in the background.
func (e *Engine) Add(spec Spec) error {
	key := spec.Key()
	if key.Kind == "" || key.Table == "" {
		return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "instance key %q needs a kind and a table", key)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	m, ok := e.maintainers[key.Kind]
	if !ok {
		return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "no maintainer of kind %q", key.Kind)
	}
	if _, ok := e.instances[key]; ok {
		return vterrors.Errorf(vtrpcpb.Code_ALREADY_EXISTS, "instance %s already exists", key)
	}
	in := newInstance(spec, m, e.dbName, e.signal)
	in.stats = e.stats
	in.tryCheckpoint = true
	e.instances[key] = in
	e.signal()
	return nil
}

// Remove drops an instance, cancelling its seed if one is running.
func (e *Engine) Remove(key Key) {
	e.mu.Lock()
	defer e.mu.Unlock()
	in, ok := e.instances[key]
	if !ok {
		return
	}
	delete(e.instances, key)
	in.mu.Lock()
	cancel := in.seedCancel
	e.dropRefreshLocked(in, "")
	in.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	in.stop(ReasonRemoved)
	e.removeCheckpoint(key)
	e.signal()
}

func (e *Engine) get(key Key) (*instance, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	in, ok := e.instances[key]
	if !ok {
		return nil, vterrors.Errorf(vtrpcpb.Code_NOT_FOUND, "no instance %s", key)
	}
	return in, nil
}

// AppliedPosition returns the position an instance's value reflects.
func (e *Engine) AppliedPosition(key Key) (replication.Position, error) {
	in, err := e.get(key)
	if err != nil {
		return replication.Position{}, err
	}
	return in.appliedPosition()
}

// WaitPosition returns once an instance's value reflects pos. It returns an
// error if the instance stops serving or ctx is done first.
func (e *Engine) WaitPosition(ctx context.Context, key Key, pos replication.Position) error {
	in, err := e.get(key)
	if err != nil {
		return err
	}
	return in.waitPosition(ctx, pos)
}

// CaptureAt returns an instance's value at the first position that contains
// pos, waiting for it if need be. If the value is already past pos, it returns
// the current value and position: two captures are comparable only if their
// positions are equal.
func (e *Engine) CaptureAt(ctx context.Context, key Key, pos replication.Position) (Capture, error) {
	in, err := e.get(key)
	if err != nil {
		return Capture{}, err
	}
	return in.captureAt(ctx, pos)
}

// Status describes every instance, sorted by key.
func (e *Engine) Status() []Status {
	e.mu.Lock()
	ins := make([]*instance, 0, len(e.instances))
	for _, in := range e.instances {
		ins = append(ins, in)
	}
	e.mu.Unlock()
	out := make([]Status, 0, len(ins))
	for _, in := range ins {
		out = append(out, in.status())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}

// signal wakes the run loop. Callers may hold e.mu.
func (e *Engine) signal() {
	select {
	case e.wake <- struct{}{}:
	default:
	}
}

// run is the engine's loop. It starts seeds that are due, and keeps one
// stream running for the serving instances, restarting it whenever their set
// changes.
func (e *Engine) run() {
	ctx := e.ctx
	var (
		streamCancel context.CancelFunc
		streamDone   chan error
		streaming    []member
		failures     int
		retryAt      time.Time
	)
	stopStream := func() {
		if streamCancel != nil {
			streamCancel()
			<-streamDone
			streamCancel, streamDone, streaming = nil, nil, nil
		}
	}
	defer stopStream()

	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for {
		next := e.startDueSeeds(ctx)

		members := e.streamMembers()
		switch {
		case len(members) == 0:
			stopStream()
		case joined(members, streaming) && !time.Now().Before(retryAt):
			// A member the stream doesn't have yet: restart from the least
			// position, which is at most the newcomer's. A member that left
			// needs no restart; it ignores the stream.
			stopStream()
			if start, ok := e.startPosition(instances(members)); ok {
				streamCtx, cancel := context.WithCancel(ctx)
				done := make(chan error, 1)
				go func() { done <- e.stream(streamCtx, start, members) }()
				streamCancel, streamDone, streaming = cancel, done, members
			} else {
				// startPosition invalidated members; look again.
				e.signal()
			}
		}

		if !retryAt.IsZero() && (next.IsZero() || retryAt.Before(next)) {
			next = retryAt
		}
		wait := time.Hour
		if !next.IsZero() {
			wait = max(time.Until(next), time.Millisecond)
		}
		timer.Reset(wait)

		select {
		case <-ctx.Done():
			return
		case <-e.wake:
		case <-timer.C:
		case err := <-streamDone:
			streamCancel, streamDone = nil, nil
			stopped := streaming
			streaming = nil
			if ctx.Err() != nil {
				return
			}
			e.stats.streamRestarted()
			applied := false
			for _, m := range stopped {
				m.in.streamRestarted(m.epoch)
				applied = applied || m.in.takeApplied()
			}
			if applied {
				failures = 0
			}
			failures++
			log.Warn("Maintained-state stream ended", slog.Any("error", err), slog.Int("failures", failures))
			switch {
			case binlogsPurged(err):
				// No retry can continue from the members' position: reseed
				// them now, rather than after MaxStreamFailures attempts.
				for _, m := range stopped {
					m.in.invalidateAt(m.epoch, ReasonBinlogsPurged)
				}
				failures = 0
			case failures >= e.cfg.MaxStreamFailures:
				for _, m := range stopped {
					m.in.invalidateAt(m.epoch, ReasonStreamError)
				}
				failures = 0
			}
			retryAt = time.Now().Add(e.backoff(failures))
		}
	}
}

// missingTableRecheck bounds the wait between looks for a missing table.
const missingTableRecheck = 30 * time.Second

// binlogsPurged reports whether a stream failed because the server can't
// send the binary logs from the stream's start position: MySQL error 1236,
// which it returns when they were purged, or when the position has
// transactions the server lacks. Either way no retry from that position can
// succeed.
func binlogsPurged(err error) bool {
	sqlErr, ok := asError[*sqlerror.SQLError](err)
	return ok && sqlErr.Number() == sqlerror.ERMasterFatalReadingBinlog
}

// member is a serving instance as of one install.
type member struct {
	in    *instance
	epoch uint64
}

// streamMembers returns the instances that take part in the stream, sorted by
// key.
func (e *Engine) streamMembers() []member {
	e.mu.Lock()
	defer e.mu.Unlock()
	var out []member
	for _, in := range e.instances {
		in.mu.Lock()
		if in.streamingLocked() {
			out = append(out, member{in: in, epoch: in.epoch})
		}
		if r := in.refresh; r != nil {
			r.mu.Lock()
			if r.streamingLocked() {
				out = append(out, member{in: r, epoch: r.epoch})
			}
			r.mu.Unlock()
		}
		in.mu.Unlock()
	}
	sort.Slice(out, func(i, j int) bool { return out[i].in.spec.Key().String() < out[j].in.spec.Key().String() })
	return out
}

func instances(ms []member) []*instance {
	out := make([]*instance, len(ms))
	for i, m := range ms {
		out[i] = m.in
	}
	return out
}

// joined reports whether members has an instance, or an install of one, that
// streaming lacks.
func joined(members, streaming []member) bool {
	for _, in := range members {
		if !slices.Contains(streaming, in) {
			return true
		}
	}
	return false
}

// startPosition returns the position to stream from: the least of the
// members' positions, so that no member misses a transaction. Members ahead of
// it skip what they already have. A member whose position is not comparable
// with the least is invalidated, since no single stream can continue both.
func (e *Engine) startPosition(members []*instance) (replication.Position, bool) {
	// A member in a chunked seed has two positions: its value's and its
	// newest chunk's.
	var positions []replication.Position
	var owners []*instance
	for _, in := range members {
		in.mu.Lock()
		for _, p := range in.streamPositionsLocked() {
			positions = append(positions, p)
			owners = append(owners, in)
		}
		in.mu.Unlock()
	}
	least := -1
	for i, p := range positions {
		if p.IsZero() {
			// Never stream from an empty position: that would be a full
			// copy, not a continuation.
			owners[i].invalidate(ReasonPositionGap)
			return replication.Position{}, false
		}
		if least < 0 || positions[least].AtLeast(p) {
			least = i
		}
	}
	ok := true
	for i, p := range positions {
		if !p.AtLeast(positions[least]) {
			owners[i].invalidate(ReasonPositionGap)
			ok = false
		}
	}
	return positions[least], ok
}

func (e *Engine) backoff(failures int) time.Duration {
	return doubling(e.cfg.MinRetryDelay, e.cfg.MaxRetryDelay, failures)
}

// doubling returns lo doubled n-1 times, at most hi.
func doubling(lo, hi time.Duration, n int) time.Duration {
	d := lo
	for i := 1; i < n && d < hi; i++ {
		d *= 2
	}
	return min(d, hi)
}

// scheduleReseedLocked decides when an instance invalidated while serving is
// next seeded: at once if its value had served StableAfter, else after a
// delay that doubles with each quick invalidation in a row.
func (e *Engine) scheduleReseedLocked(in *instance) {
	if in.invalidatedAt.IsZero() {
		return
	}
	at, served := in.invalidatedAt, in.servedFor
	in.invalidatedAt, in.servedFor = time.Time{}, 0
	if served >= e.cfg.StableAfter {
		in.quickInvalidations = 0
		return
	}
	in.quickInvalidations++
	next := at.Add(doubling(e.cfg.MinRetryDelay, e.cfg.MaxReseedDelay, in.quickInvalidations))
	if next.After(in.nextAttempt) {
		in.nextAttempt = next
	}
	e.stats.reseedDelayed()
}

// startDueSeeds starts a seed for each instance that needs one and whose
// backoff has passed. It returns when the next seed falls due, or zero.
func (e *Engine) startDueSeeds(ctx context.Context) time.Time {
	e.mu.Lock()
	defer e.mu.Unlock()
	var next time.Time
	now := time.Now()
	soonest := func(t time.Time) {
		if next.IsZero() || t.Before(next) {
			next = t
		}
	}
	for _, in := range e.instances {
		in.mu.Lock()
		e.scheduleReseedLocked(in)
		ours := slices.Contains(in.maint.TabletTypes(), e.tabletType)
		due := (in.state == StateSeeding || in.state == StateInvalid) && !in.seeding && ours
		if due && now.Before(in.nextAttempt) {
			soonest(in.nextAttempt)
			due = false
		}
		if due {
			e.startSeedLocked(ctx, in)
		}
		if (e.cfg.RefreshInterval > 0 || in.refresh != nil || in.refreshNow) && ours {
			e.maybeRefreshLocked(ctx, in, now, soonest)
		}
		in.mu.Unlock()
	}
	return next
}

// startSeedLocked starts a seed of in. Callers hold in.mu.
func (e *Engine) startSeedLocked(ctx context.Context, in *instance) {
	seedCtx, cancel := context.WithCancel(ctx)
	in.seeding, in.seedCancel = true, cancel
	e.wg.Go(func() { e.seed(seedCtx, cancel, in) })
}

// maybeRefreshLocked starts in's refresh if it is due, or the refresh's seed,
// or drops a refresh whose seed failed. Callers hold e.mu and in.mu.
func (e *Engine) maybeRefreshLocked(ctx context.Context, in *instance, now time.Time, soonest func(time.Time)) {
	r := in.refresh
	if r == nil {
		if !in.servingLocked() {
			return
		}
		if !in.refreshNow {
			if e.cfg.RefreshInterval <= 0 {
				return
			}
			if due := e.refreshDueLocked(in); now.Before(due) {
				soonest(due)
				return
			}
		}
		e.startRefreshLocked(in, now)
		r = in.refresh
	}
	r.mu.Lock()
	switch {
	case r.state == StateSeeding && !r.seeding:
		e.startSeedLocked(ctx, r)
		r.mu.Unlock()
	case r.state == StateInvalid && !r.seeding:
		// Its seed failed, or it lost its value: try again next interval.
		r.mu.Unlock()
		e.dropRefreshLocked(in, refreshFailed)
		if e.cfg.RefreshInterval > 0 {
			soonest(e.refreshDueLocked(in))
		}
	default:
		r.mu.Unlock()
	}
}

// seed seeds one instance, then wakes the loop so the stream picks it up.
func (e *Engine) seed(ctx context.Context, cancel context.CancelFunc, in *instance) {
	defer cancel()
	v, pos, err := e.seedInstance(ctx, in)

	// Clear the seeding mark and install in one critical section: in
	// between, the loop would see an instance that is neither seeding nor
	// serving, and start a second seed whose older value could replace one
	// the stream has moved past.
	in.mu.Lock()
	in.seeding, in.seedCancel = false, nil
	if err == nil {
		in.failures, in.lastErr = 0, ""
		// A chunked seed installed its value itself.
		if v != nil && in.installLocked(v, pos) {
			e.stats.seeded()
		}
	}
	quiet := false
	var stopped *copyStoppedError
	switch {
	case errors.As(err, &stopped):
		// The instance was invalidated during a chunked seed, and keeps
		// that reason. Seed again after a backoff, as after a failure.
		in.failures++
		delay := e.backoff(in.failures)
		if in.reason == ReasonUnsupported {
			delay = e.cfg.MaxReseedDelay
		} else {
			in.lastErr = err.Error()
		}
		in.nextAttempt = time.Now().Add(delay)
	case err != nil:
		// A chunked seed that failed leaves no partial value.
		in.dropCopyLocked()
		in.value = nil
		reason, delay := seedFailureReason(err), e.backoff(in.failures+1)
		switch reason {
		case ReasonTableMissing:
			// Looking is cheap: the table lock fails at once. Look often
			// enough to pick up a table soon after it is created, as
			// MoveTables and Reshard create theirs.
			delay = doubling(e.cfg.MinRetryDelay, min(e.cfg.MaxRetryDelay, missingTableRecheck), in.failures+1)
		case ReasonUnsupported:
			delay = e.cfg.MaxReseedDelay
		}
		// A missing table or an unsupported one fails the same way until
		// something changes: count and log only its first failure.
		quiet = reason != ReasonSeedFailed && in.reason == reason && in.lastErr == err.Error()
		if reason == ReasonCopy {
			// Go and MySQL order the table's keys differently: read it
			// from one snapshot from now on.
			in.wholeSeeds = true
			delay = e.cfg.MinRetryDelay
		}
		in.failures++
		in.lastErr = err.Error()
		in.nextAttempt = time.Now().Add(delay)
		if in.state != StateStopped {
			in.state, in.reason = StateInvalid, reason
		}
	}
	if err != nil {
		in.broadcastLocked()
	}
	in.mu.Unlock()

	if err != nil && !quiet && !errors.Is(err, context.Canceled) {
		e.stats.seedFailed()
		log.Warn("Maintained-state seed failed", slog.String("instance", in.spec.Key().String()), slog.Any("error", err))
	}
	if in.refreshOf != nil && err == nil {
		// On an idle shard, the two may already be at the same position,
		// and no transaction would come to finish the refresh.
		e.resolveRefresh(in.refreshOf)
	}
	e.signal()
}
