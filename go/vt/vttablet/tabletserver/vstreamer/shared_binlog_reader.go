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

package vstreamer

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/spf13/pflag"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/vt/binlog"
	"vitess.io/vitess/go/vt/dbconfigs"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/utils"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/throttlerapp"
)

// A tablet's vstreams each read the binary log over a connection of their
// own, and each parses every event in it. With --vstream-shared-binlog-reader,
// the vstreams that replicate and check the throttler with the same app name
// share one connection: a reader sends each event to every vstream that has
// joined it. The app names are the few constants that callers of Engine.Stream
// pass, with or without vtgate-vstream, so they bound the number of readers.
//
// A vstream joins the reader when its position contains the reader's and is
// at most sharedReaderJoinAhead transactions ahead of it, and skips the
// transactions it already has. Otherwise, as when it is behind the reader, or
// far ahead of a reader that started at an older position, it reads over a
// connection of its own, and tries again at the start of a transaction, at
// most every sharedReaderJoinInterval.
//
// The reader goes at the pace of its slowest vstream that takes events, so a
// throttled vstream slows every vstream on the reader. Each app has its own
// reader so that a throttler rule for one doesn't slow another's vstreams.
// When the reader has waited sharedReaderStallTimeout for room in a vstream's
// buffer, and another vstream waited for events at its last two checks, half
// the timeout apart, it detaches that vstream together with every vstream that
// has events to take and took none for the timeout. They end with an error
// that their clients retry.
// Detaching vstreams that are only slower would detach the slowest one again
// and again whenever the reader is behind the binary log.

var sharedBinlogReader = false

const (
	// sharedReaderBuffer is the number of events each vstream's channel holds.
	// The events are shared, so the buffers don't multiply memory by the
	// number of vstreams.
	sharedReaderBuffer = 64
	// sharedReaderJoinAhead is the most transactions a vstream can be ahead of
	// the reader and join it, which bounds how many transactions it waits for
	// the reader to read.
	sharedReaderJoinAhead = 100
)

var (
	// sharedReaderStallTimeout is how long the reader waits for room in the
	// buffers of the vstreams that take no event while other vstreams wait for
	// events, before it detaches the slow ones.
	sharedReaderStallTimeout = 10 * time.Second
	// sharedReaderJoinInterval is how often a vstream that reads over its own
	// connection tries to join the reader.
	sharedReaderJoinInterval = time.Second
)

func init() {
	servenv.OnParseFor("vtcombo", registerSharedBinlogReaderFlags)
	servenv.OnParseFor("vttablet", registerSharedBinlogReaderFlags)
}

func registerSharedBinlogReaderFlags(fs *pflag.FlagSet) {
	utils.SetFlagBoolVar(fs, &sharedBinlogReader, "vstream-shared-binlog-reader", sharedBinlogReader,
		"Experimental: let the vstreams that replicate from this tablet share one binary log "+
			"connection per throttler app, rather than each open its own, once they reach the "+
			"same position or are just ahead of it. "+
			"Requires MySQL GTIDs.")
}

// sharedReaderClock is the base of the monotonic times of subscriptions.
var sharedReaderClock = time.Now()

// sharedReaderNow returns the monotonic nanoseconds since sharedReaderClock.
func sharedReaderNow() int64 {
	return int64(time.Since(sharedReaderClock))
}

// errSharedReaderDetached ends a vstream that fell behind the shared reader.
var errSharedReaderDetached = vterrors.Errorf(vtrpcpb.Code_UNAVAILABLE,
	"vstream fell behind the shared binary log reader; "+
		"retry to read the binary log over a connection of its own")

// binlogHub runs a tablet's shared binary log readers.
type binlogHub struct {
	subscribers *stats.Gauge
	detached    *stats.Counter

	mu sync.Mutex
	// readers has the running reader of each throttler app.
	readers map[throttlerapp.Name]*sharedReader
}

// sharedReader reads the binary log for its subscriptions.
type sharedReader struct {
	// app is the throttler app name of every subscription.
	app    throttlerapp.Name
	cancel context.CancelFunc

	// The fields below are guarded by binlogHub.mu.

	// pos is the start position and the GTIDs of the transactions read since.
	pos         replication.Position
	format      mysql.BinlogFormat
	formatEvent mysql.BinlogEvent
	// subs is replaced, never changed, so that the reader can use it
	// without the lock.
	subs []*subscription
}

// subscription is a vstream's place in a sharedReader.
type subscription struct {
	reader *sharedReader
	events chan mysql.BinlogEvent
	errs   chan error
	// done is closed when the vstream leaves.
	done chan struct{}
	// waiting is set while the vstream waits for an event.
	waiting atomic.Bool
	// lastTake is when the vstream last took an event, or joined, as
	// monotonic nanoseconds since sharedReaderClock.
	lastTake atomic.Int64

	// The fields below are used by the reader goroutine only.

	// skip holds the transactions the vstream had when it joined, until the
	// reader is past them.
	skip     replication.Position
	skipping bool
}

// eventKind says how the reader sends an event to subscriptions.
type eventKind int

const (
	// controlEvent is not part of a transaction, and every subscription gets it.
	controlEvent eventKind = iota
	// gtidEvent starts a transaction.
	gtidEvent
	// transactionEvent is part of the transaction of the last gtidEvent.
	transactionEvent
)

// canShare reports whether a vstream at pos can use the shared reader.
func canShare(pos replication.Position) bool {
	_, ok := pos.GTIDSet.(replication.Mysql56GTIDSet)
	return ok
}

// subscribe joins app's shared reader, and starts it at pos if it isn't
// running. It returns nil if the vstream can't join the reader yet.
func (h *binlogHub) subscribe(cp dbconfigs.Connector, app throttlerapp.Name,
	pos replication.Position,
) (*subscription, error) {
	h.mu.Lock()
	if reader := h.readers[app]; reader != nil {
		defer h.mu.Unlock()
		return h.join(reader, pos), nil
	}
	h.mu.Unlock()

	// Connect without the lock, which streams that end need.
	conn, err := binlog.NewBinlogConnection(cp)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	events, errs, err := conn.StartBinlogDumpFromPosition(ctx, "", pos)
	if err != nil {
		cancel()
		conn.Close()
		return nil, err
	}

	h.mu.Lock()
	if reader := h.readers[app]; reader != nil {
		// Another vstream started a reader meanwhile.
		sub := h.join(reader, pos)
		h.mu.Unlock()
		cancel()
		conn.Close()
		return sub, nil
	}
	defer h.mu.Unlock()
	reader := &sharedReader{app: app, cancel: cancel, pos: copyPosition(pos)}
	h.readers[app] = reader
	go func() {
		defer conn.Close()
		h.run(ctx, reader, events, errs)
	}()
	return h.add(reader, pos), nil
}

// join adds a subscription at pos to a running reader, or returns nil if pos
// lacks transactions the reader read, or has more than sharedReaderJoinAhead
// that it hasn't. Until the reader has a FORMAT_DESCRIPTION_EVENT, it can
// still fail on its start position, as when it was purged, so only a vstream
// at that position, which would fail the same way, joins it. The caller holds
// h.mu.
func (h *binlogHub) join(reader *sharedReader, pos replication.Position) *subscription {
	if !pos.AtLeast(reader.pos) {
		return nil
	}
	set, ok := pos.GTIDSet.(replication.Mysql56GTIDSet)
	if !ok {
		return nil
	}
	readerSet, ok := reader.pos.GTIDSet.(replication.Mysql56GTIDSet)
	if !ok {
		return nil
	}
	ahead := set.Difference(readerSet).Count()
	if ahead > sharedReaderJoinAhead {
		return nil
	}
	if reader.formatEvent == nil && ahead > 0 {
		return nil
	}
	return h.add(reader, pos)
}

// add adds a subscription at pos to reader. The caller holds h.mu.
func (h *binlogHub) add(reader *sharedReader, pos replication.Position) *subscription {
	sub := &subscription{
		reader: reader,
		events: make(chan mysql.BinlogEvent, sharedReaderBuffer),
		errs:   make(chan error, 1),
		done:   make(chan struct{}),
		skip:   copyPosition(pos),
		// The transaction the reader is in, if any, is in pos.
		skipping: true,
	}
	if reader.formatEvent != nil {
		sub.events <- reader.formatEvent
	}
	sub.lastTake.Store(sharedReaderNow())
	reader.subs = append(slices.Clip(reader.subs), sub)
	h.subscribers.Add(1)
	return sub
}

// unsubscribe leaves sub's shared reader, and stops it if it was the last
// subscription.
func (h *binlogHub) unsubscribe(sub *subscription) {
	h.mu.Lock()
	defer h.mu.Unlock()
	close(sub.done)
	reader := sub.reader
	if !h.remove(reader, sub) {
		// Detached, or the reader failed.
		return
	}
	if len(reader.subs) == 0 {
		reader.cancel()
		h.forget(reader)
	}
}

// forget lets the next vstream of reader's app start a new reader, unless one
// did already. The caller holds h.mu.
func (h *binlogHub) forget(reader *sharedReader) {
	if h.readers[reader.app] == reader {
		delete(h.readers, reader.app)
	}
}

// remove removes sub from reader, and reports whether it was there. The
// caller holds h.mu.
func (h *binlogHub) remove(reader *sharedReader, sub *subscription) bool {
	i := slices.Index(reader.subs, sub)
	if i < 0 {
		return false
	}
	reader.subs = slices.Delete(slices.Clone(reader.subs), i, i+1)
	h.subscribers.Add(-1)
	return true
}

// run reads events and sends them to the subscriptions, until the last one
// leaves or the connection fails.
func (h *binlogHub) run(ctx context.Context, reader *sharedReader,
	events <-chan mysql.BinlogEvent, errs <-chan error,
) {
	for {
		var ev mysql.BinlogEvent
		var ok bool
		select {
		case ev, ok = <-events:
			if !ok {
				var err error
				select {
				case err = <-errs:
				default:
				}
				h.fail(reader, err)
				return
			}
		case err := <-errs:
			h.fail(reader, err)
			return
		case <-ctx.Done():
			return
		}
		subs, kind, gtid, err := h.track(reader, ev)
		if err != nil {
			h.fail(reader, err)
			return
		}
		h.fanOut(ctx, reader, subs, ev, kind, gtid)
	}
}

// track updates the reader's format and position with ev, and returns the
// subscriptions to send it to and how.
func (h *binlogHub) track(reader *sharedReader, ev mysql.BinlogEvent,
) ([]*subscription, eventKind, replication.GTID, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !ev.IsValid() {
		return nil, 0, nil, vterrors.Errorf(vtrpcpb.Code_INTERNAL,
			"shared binary log reader: invalid event")
	}
	if ev.IsFormatDescription() {
		format, err := ev.Format()
		if err != nil {
			return nil, 0, nil, vterrors.Wrap(err,
				"shared binary log reader: can't parse FORMAT_DESCRIPTION_EVENT")
		}
		reader.format = format
		reader.formatEvent = ev
		return reader.subs, controlEvent, nil, nil
	}
	if reader.format.IsZero() {
		return reader.subs, controlEvent, nil, nil
	}
	switch {
	case ev.IsGTID():
		stripped, _, err := ev.StripChecksum(reader.format)
		if err != nil {
			return nil, 0, nil, vterrors.Wrap(err, "shared binary log reader: can't strip checksum")
		}
		gtid, _, _, _, err := stripped.GTID(reader.format)
		if err != nil {
			return nil, 0, nil, vterrors.Wrap(err, "shared binary log reader: can't parse GTID event")
		}
		reader.pos = replication.AppendGTIDInPlace(reader.pos, gtid)
		return reader.subs, gtidEvent, gtid, nil
	case ev.IsRotate(), ev.IsPreviousGTIDs(), ev.IsStop():
		return reader.subs, controlEvent, nil, nil
	default:
		return reader.subs, transactionEvent, nil, nil
	}
}

// fanOut sends ev to the subscriptions that want it. Only the reader's
// goroutine changes reader.pos, so it reads it without the lock.
func (h *binlogHub) fanOut(ctx context.Context, reader *sharedReader, subs []*subscription,
	ev mysql.BinlogEvent, kind eventKind, gtid replication.GTID,
) {
	var blocked []*subscription
	for _, sub := range subs {
		if !sub.wants(kind, gtid, reader.pos) {
			continue
		}
		select {
		case sub.events <- ev:
		case <-sub.done:
		default:
			blocked = append(blocked, sub)
		}
	}
	if len(blocked) == 0 {
		return
	}
	// Every blocked buffer was full just now, so one that is still full
	// after two ticks took no event for the stall timeout.
	ticker := time.NewTicker(sharedReaderStallTimeout / 2)
	defer ticker.Stop()
	// starved counts the ticks in a row at which another subscription waited.
	starved := 0
	for _, sub := range blocked {
		if !h.sendOrDetach(ctx, reader, sub, ev, ticker, &starved) {
			return
		}
	}
}

// sendOrDetach sends ev to a subscription whose buffer is full, or detaches
// it once another subscription waited at two ticks in a row. It reports false
// when the reader ends.
func (h *binlogHub) sendOrDetach(ctx context.Context, reader *sharedReader, sub *subscription,
	ev mysql.BinlogEvent, ticker *time.Ticker, starved *int,
) bool {
	for {
		if *starved >= 2 {
			// Room wins over ticks that passed for an earlier subscription.
			select {
			case sub.events <- ev:
				return true
			default:
			}
			if h.detachStuck(reader, sub) {
				return true
			}
			*starved = 0
		}
		select {
		case sub.events <- ev:
			return true
		case <-sub.done:
			return true
		case <-ctx.Done():
			return false
		case <-ticker.C:
			if h.othersWait(reader, sub) {
				*starved++
			} else {
				*starved = 0
			}
		}
	}
}

// othersWait reports whether a subscription other than sub waits for events.
func (h *binlogHub) othersWait(reader *sharedReader, sub *subscription) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.ContainsFunc(reader.subs, func(other *subscription) bool {
		return other != sub && other.waitsForEvents()
	})
}

// waitsForEvents reports whether the vstream took every event it was sent and
// waits for the next one.
func (sub *subscription) waitsForEvents() bool {
	return sub.waiting.Load() && len(sub.events) == 0
}

// wants reports whether the subscription gets an event of kind. readerPos
// includes gtid, for a gtidEvent.
func (sub *subscription) wants(kind eventKind, gtid replication.GTID,
	readerPos replication.Position,
) bool {
	switch kind {
	case gtidEvent:
		if sub.skip.IsZero() {
			sub.skipping = false
			return true
		}
		sub.skipping = sub.skip.GTIDSet.ContainsGTID(gtid)
		if readerPos.AtLeast(sub.skip) {
			// No later transaction is in it.
			sub.skip = replication.Position{}
		}
		return !sub.skipping
	case transactionEvent:
		return !sub.skipping
	default:
		return true
	}
}

// detachStuck detaches sub, which took no event for the stall timeout, if
// another subscription waits for events, and with it every subscription that
// has events to take and took none for the stall timeout, so that the
// vstreams that stall together are detached together. It reports whether sub
// is gone. When no other subscription waits, as when all are throttled, the
// reader waits.
func (h *binlogHub) detachStuck(reader *sharedReader, sub *subscription) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !slices.Contains(reader.subs, sub) {
		// Detached with an earlier subscription.
		return true
	}
	// Look at each subscription once: one that leaves meanwhile stops
	// waiting, and must not then look stuck.
	stalledBefore := sharedReaderNow() - int64(sharedReaderStallTimeout)
	waiting := false
	stuck := []*subscription{sub}
	for _, other := range reader.subs {
		if other == sub {
			continue
		}
		switch {
		case other.waitsForEvents():
			waiting = true
		case other.lastTake.Load() <= stalledBefore:
			stuck = append(stuck, other)
		}
	}
	if !waiting {
		return false
	}
	for _, other := range stuck {
		h.remove(reader, other)
		h.detached.Add(1)
		other.errs <- errSharedReaderDetached
	}
	return true
}

// fail ends the reader and every subscription with err.
func (h *binlogHub) fail(reader *sharedReader, err error) {
	if err == nil {
		err = vterrors.Errorf(vtrpcpb.Code_ABORTED,
			"unexpected server EOF while the shared reader read the binary log")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, sub := range reader.subs {
		sub.errs <- err
	}
	h.subscribers.Add(-int64(len(reader.subs)))
	reader.subs = nil
	reader.cancel()
	h.forget(reader)
}

// copyPosition returns a copy of a MySQL 5.6 GTID position that shares no
// memory with it, so that either can be updated in place.
func copyPosition(pos replication.Position) replication.Position {
	set, ok := pos.GTIDSet.(replication.Mysql56GTIDSet)
	if !ok {
		return pos
	}
	clone := make(replication.Mysql56GTIDSet, len(set))
	for sid, intervals := range set {
		clone[sid] = slices.Clone(intervals)
	}
	return replication.Position{GTIDSet: clone}
}

// startSharedSource returns the events that the vstream parses: from the
// shared reader once it can join it, and from a connection of its own until
// then. The returned func waits until the source ends, after ctx ends.
func (vs *vstreamer) startSharedSource(ctx context.Context,
) (<-chan mysql.BinlogEvent, <-chan error, func()) {
	out := make(chan mysql.BinlogEvent)
	outErrs := make(chan error, 1)
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := vs.feedFromSharedSource(ctx, out); err != nil {
			outErrs <- err
		}
	})
	return out, outErrs, wg.Wait
}

// feedFromSharedSource sends the vstream's events to out until ctx ends or a
// source fails.
func (vs *vstreamer) feedFromSharedSource(ctx context.Context, out chan<- mysql.BinlogEvent) error {
	hub := vs.vse.binlogHub
	pos := copyPosition(vs.pos)
	sub, err := hub.subscribe(vs.cp, vs.throttlerApp, pos)
	if err != nil {
		return err
	}
	if sub == nil {
		sub, err = vs.feedUntilJoined(ctx, out, pos)
		if sub == nil || err != nil {
			return err
		}
	}
	defer hub.unsubscribe(sub)
	// Runs first: a vstream that leaves no longer waits.
	defer sub.waiting.Store(false)
	for {
		sub.waiting.Store(true)
		select {
		case ev := <-sub.events:
			sub.waiting.Store(false)
			sub.lastTake.Store(sharedReaderNow())
			select {
			case out <- ev:
			case <-ctx.Done():
				return nil
			}
		case err := <-sub.errs:
			return err
		case <-ctx.Done():
			return nil
		}
	}
}

// feedUntilJoined sends the events of a connection of the vstream's own to
// out, from pos, until the vstream joins the shared reader at the start of a
// transaction. It returns the subscription, or nil when ctx ends.
func (vs *vstreamer) feedUntilJoined(ctx context.Context, out chan<- mysql.BinlogEvent,
	pos replication.Position,
) (*subscription, error) {
	conn, err := binlog.NewBinlogConnection(vs.cp)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	events, errs, err := conn.StartBinlogDumpFromPosition(ctx, "", pos)
	if err != nil {
		return nil, err
	}
	var format mysql.BinlogFormat
	lastTry := time.Now()
	for {
		var ev mysql.BinlogEvent
		var ok bool
		select {
		case ev, ok = <-events:
			if !ok {
				select {
				case err := <-errs:
					return nil, err
				default:
				}
				return nil, vterrors.Errorf(vtrpcpb.Code_ABORTED,
					"unexpected server EOF while reading the binary log")
			}
		case err := <-errs:
			return nil, err
		case <-ctx.Done():
			return nil, nil
		}
		switch {
		case !ev.IsValid():
			// parseEvent reports it.
		case ev.IsFormatDescription():
			if format, err = ev.Format(); err != nil {
				return nil, vterrors.Wrap(err, "can't parse FORMAT_DESCRIPTION_EVENT")
			}
		case !format.IsZero() && ev.IsGTID():
			if time.Since(lastTry) >= sharedReaderJoinInterval {
				lastTry = time.Now()
				// Every transaction before this one was sent.
				sub, err := vs.vse.binlogHub.subscribe(vs.cp, vs.throttlerApp, pos)
				if err != nil || sub != nil {
					return sub, err
				}
			}
			stripped, _, err := ev.StripChecksum(format)
			if err != nil {
				return nil, vterrors.Wrap(err, "can't strip checksum from binlog event")
			}
			gtid, _, _, _, err := stripped.GTID(format)
			if err != nil {
				return nil, vterrors.Wrap(err, "failed to get GTID from binlog event")
			}
			pos = replication.AppendGTIDInPlace(pos, gtid)
		}
		select {
		case out <- ev:
		case <-ctx.Done():
			return nil, nil
		}
	}
}
