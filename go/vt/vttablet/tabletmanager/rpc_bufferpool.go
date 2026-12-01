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

package tabletmanager

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"slices"
	"time"

	"vitess.io/vitess/go/protoutil"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/mysqlctl"
	"vitess.io/vitess/go/vt/mysqlctl/bufferpool"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tmclient"

	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	vttimepb "vitess.io/vitess/go/vt/proto/vttime"
)

const (
	// bufferPoolDumpTimeout bounds the dump of the whole buffer pool.
	bufferPoolDumpTimeout = 5 * time.Minute
	// bufferPoolDumpPoll is how often the dump status is read.
	bufferPoolDumpPoll = 100 * time.Millisecond
	// bufferPoolChunkSize is the most bytes of the page file in one message.
	bufferPoolChunkSize = 1 << 20
	// bufferPoolTablespacesPerMessage is the most tablespaces in one message.
	bufferPoolTablespacesPerMessage = 1000
	// bufferPoolFetchTimeout bounds the fetch of the primary's page list, its
	// stream included: a stream that hangs would hold the primary's dump slot.
	bufferPoolFetchTimeout = 15 * time.Minute
	// bufferPoolDefaultLoadTimeout bounds the load when the request sets no timeout.
	bufferPoolDefaultLoadTimeout = time.Hour
	// bufferPoolIncomingSuffix names the fetched page list, next to the dump
	// file, until it replaces that file.
	bufferPoolIncomingSuffix = ".vtincoming"
)

// bufferPoolLoad is a buffer pool warm-up or self-restart job.
type bufferPoolLoad struct {
	phase tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_Phase
	// err is why the job failed.
	err error
	// startedAt is when the job started, and finishedAt when it became COMPLETE
	// or FAILED, or zero until then.
	startedAt, finishedAt time.Time
}

// LoadBufferPoolPagesFromPrimary checks that this REPLICA can warm its buffer
// pool from the shard primary's page list, starts the warm-up job, and returns.
// GetBufferPoolPageLoadStatus reports the job's progress.
func (tm *TabletManager) LoadBufferPoolPagesFromPrimary(
	ctx context.Context,
	req *tabletmanagerdatapb.LoadBufferPoolPagesFromPrimaryRequest,
) (*tabletmanagerdatapb.LoadBufferPoolPagesFromPrimaryResponse, error) {
	primary, err := tm.bufferPoolJobPreconditions(ctx, topodatapb.TabletType_REPLICA)
	if err != nil {
		return nil, err
	}
	stopTimeout := shutdownTimeout(logutil.NewConsoleLogger(), req.MysqlShutdownTimeout)
	loadTimeout := bufferPoolLoadTimeout(req.LoadTimeout)
	fetching := tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_FETCHING
	err = tm.startBufferPoolJob(fetching, func(ctx context.Context) error {
		return tm.runBufferPoolWarmUp(ctx, primary, stopTimeout, loadTimeout)
	})
	if err != nil {
		return nil, err
	}
	return &tabletmanagerdatapb.LoadBufferPoolPagesFromPrimaryResponse{}, nil
}

// RestartWithBufferPoolPrewarm restarts mysqld and reloads the buffer pool it had.
// It is a stub that a later change replaces.
func (tm *TabletManager) RestartWithBufferPoolPrewarm(
	ctx context.Context,
	req *tabletmanagerdatapb.RestartWithBufferPoolPrewarmRequest,
) (*tabletmanagerdatapb.RestartWithBufferPoolPrewarmResponse, error) {
	return nil, vterrors.Errorf(
		vtrpcpb.Code_UNIMPLEMENTED, "RestartWithBufferPoolPrewarm is not implemented",
	)
}

// bufferPoolJobPreconditions refuses a buffer pool job with FAILED_PRECONDITION
// unless this tablet's type is one of allowed, vttablet manages its mysqld, no
// backup or deferred replication initialization is pending, and draining this
// tablet leaves the shard primary enough semi-sync ackers. It returns the shard
// primary. A restore needs no check: a restoring tablet's type is RESTORE,
// which no job allows.
func (tm *TabletManager) bufferPoolJobPreconditions(
	ctx context.Context, allowed ...topodatapb.TabletType,
) (*topo.TabletInfo, error) {
	tablet := tm.Tablet()
	if !slices.Contains(allowed, tablet.Type) {
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"tablet type %v cannot run a buffer pool job, only %v can", tablet.Type, allowed)
	}
	if tm.Cnf == nil {
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"a buffer pool job needs a my.cnf, and this tablet has none")
	}
	if mysqlctl.DisableActiveReparents {
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"a buffer pool job cannot run on an unmanaged tablet")
	}
	tm.mutex.Lock()
	backup := tm._isBackupRunning
	tm.mutex.Unlock()
	if backup {
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"a backup is running on this tablet")
	}
	if tm.tmState.replicationInitPending() {
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"a deferred replication initialization is pending on this tablet")
	}
	// A job's context has no deadline, so bound the reads and the call to the primary.
	ctx, cancel := context.WithTimeout(ctx, topo.RemoteOperationTimeout)
	defer cancel()
	primary, err := tm.bufferPoolShardPrimary(ctx, tablet)
	if err != nil {
		return nil, err
	}
	if err := tm.checkSemiSyncAckers(ctx, primary.Tablet); err != nil {
		return nil, err
	}
	return primary, nil
}

// bufferPoolShardPrimary returns the primary of tablet's shard, and refuses
// with FAILED_PRECONDITION when the shard has none or tablet is the primary.
func (tm *TabletManager) bufferPoolShardPrimary(
	ctx context.Context, tablet *topodatapb.Tablet,
) (*topo.TabletInfo, error) {
	shard, err := tm.TopoServer.GetShard(ctx, tablet.Keyspace, tablet.Shard)
	if err != nil {
		return nil, vterrors.Wrapf(err, "reading shard %v/%v", tablet.Keyspace, tablet.Shard)
	}
	if !shard.HasPrimary() {
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"shard %v/%v has no primary", tablet.Keyspace, tablet.Shard)
	}
	if topoproto.TabletAliasEqual(shard.PrimaryAlias, tablet.Alias) {
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"this tablet is the shard primary")
	}
	primary, err := tm.TopoServer.GetTablet(ctx, shard.PrimaryAlias)
	if err != nil {
		return nil, vterrors.Wrapf(err, "reading shard primary %v",
			topoproto.TabletAliasString(shard.PrimaryAlias))
	}
	return primary, nil
}

// checkSemiSyncAckers refuses with FAILED_PRECONDITION when this tablet acks
// semi-sync writes and the primary would have too few other ackers while this
// tablet is drained: Vitess's MySQL configuration waits for acks without a
// timeout, so every write on the primary would block for that long. It also
// refuses when it cannot read whether this tablet acks. ctx bounds the call to
// the primary.
func (tm *TabletManager) checkSemiSyncAckers(
	ctx context.Context, primary *topodatapb.Tablet,
) error {
	// Not SemiSyncEnabled, which reports a state it cannot read as off: the
	// check would then pass an acker. An unreadable state refuses instead.
	_, acks, err := tm.MysqlDaemon.ReadSemiSyncEnabled(ctx)
	if err != nil {
		return vterrors.Wrap(err, "reading whether this tablet acks semi-sync writes")
	}
	if !acks {
		return nil
	}
	alias := topoproto.TabletAliasString(primary.Alias)
	status, err := tm.tmc.FullStatus(ctx, primary)
	if err != nil {
		return vterrors.Wrapf(err, "reading the semi-sync state of primary %v", alias)
	}
	if !status.SemiSyncPrimaryEnabled {
		return nil
	}
	// This tablet is one of the clients while it is connected. When it is not,
	// the count is lower and the check refuses sooner.
	others := int64(status.SemiSyncPrimaryClients) - 1
	if others < int64(status.SemiSyncWaitForReplicaCount) {
		return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"primary %v has %d semi-sync replicas connected and waits for %d of them "+
				"to ack: draining this tablet would block its writes",
			alias, status.SemiSyncPrimaryClients, status.SemiSyncWaitForReplicaCount)
	}
	return nil
}

// startBufferPoolJob starts a buffer pool job in phase first. The job runs run
// on the tablet manager's context rather than the RPC's, and ends COMPLETE when
// run returns nil, or FAILED with its error. It refuses with
// FAILED_PRECONDITION while another job or a backup runs. The checks and the
// start happen under one hold of tm.mutex, which a backup takes to begin, so a
// job and a backup cannot both start.
func (tm *TabletManager) startBufferPoolJob(
	first tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_Phase,
	run func(ctx context.Context) error,
) error {
	switch first {
	case tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_FETCHING,
		tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_RESTARTING:
	default:
		return vterrors.VT13001("a buffer pool job cannot start in phase " + first.String())
	}
	tm.mutex.Lock()
	defer tm.mutex.Unlock()
	if tm.bufferPoolJobActiveLocked() {
		return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"a buffer pool job is already running on this tablet")
	}
	if tm._isBackupRunning {
		return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"a backup is running on this tablet")
	}
	tm._bufferPoolLoad = &bufferPoolLoad{phase: first, startedAt: time.Now()}
	// The tablet manager owns the job, which ends when run returns: run bounds
	// its steps, and tm.BatchCtx ends when the tablet manager does.
	go func() {
		if err := run(tm.BatchCtx); err != nil {
			log.Error("Buffer pool job failed", slog.Any("error", err))
			failed := tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_FAILED
			tm.setBufferPoolPhase(failed, err)
			return
		}
		log.Info("Buffer pool job completed")
		tm.setBufferPoolPhase(tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_COMPLETE, nil)
	}()
	return nil
}

// bufferPoolJobActiveLocked reports whether a buffer pool job is running. The
// caller holds tm.mutex.
func (tm *TabletManager) bufferPoolJobActiveLocked() bool {
	if tm._bufferPoolLoad == nil {
		return false
	}
	switch tm._bufferPoolLoad.phase {
	case tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_FETCHING,
		tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_RESTARTING,
		tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_LOADING:
		return true
	}
	return false
}

// setBufferPoolPhase moves the current job to phase, with err, and stamps the
// job's end when phase is COMPLETE or FAILED.
func (tm *TabletManager) setBufferPoolPhase(
	phase tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_Phase, err error,
) {
	tm.mutex.Lock()
	defer tm.mutex.Unlock()
	job := tm._bufferPoolLoad
	if job == nil {
		// Only a job sets its phase, and nothing removes a job.
		log.Error("A buffer pool phase was set without a job", slog.Any("phase", phase))
		return
	}
	job.phase, job.err = phase, err
	switch phase {
	case tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_COMPLETE,
		tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_FAILED:
		job.finishedAt = time.Now()
	}
}

// runBufferPoolWarmUp is the warm-up job: it fetches the primary's page list.
// stopTimeout and loadTimeout are for the restart that loads the list; until
// that exists, the job ends after the fetch.
func (tm *TabletManager) runBufferPoolWarmUp(
	ctx context.Context, primary *topo.TabletInfo, stopTimeout, loadTimeout time.Duration,
) error {
	_, _, err := tm.fetchBufferPoolPages(ctx, primary.Tablet)
	return err
}

// fetchBufferPoolPages streams the primary's page list into a temporary file
// next to this tablet's dump file, with each tablespace ID changed to this
// tablet's by name. It stops once the file holds as many pages as the buffer
// pool, and returns the temporary file's path and the dump file's. On error it
// removes the temporary file, so the tablet is as it was.
func (tm *TabletManager) fetchBufferPoolPages(
	ctx context.Context, primary *topodatapb.Tablet,
) (tmpPath, path string, err error) {
	// The deadline covers the stream, and cancelling releases the stream when
	// the fetch stops reading it early.
	ctx, cancel := context.WithTimeout(ctx, bufferPoolFetchTimeout)
	defer cancel()
	if path, err = bufferpool.ReadPath(ctx, tm.MysqlDaemon); err != nil {
		return "", "", err
	}
	spaces, err := bufferpool.ReadTablespaces(ctx, tm.MysqlDaemon)
	if err != nil {
		return "", "", err
	}
	poolPages, err := bufferpool.ReadPoolPages(ctx, tm.MysqlDaemon)
	if err != nil {
		return "", "", err
	}
	// Create the file before the stream starts, so a tablet that cannot write
	// it does not make the primary dump its buffer pool. mysqld reads it.
	tmpPath = path + bufferPoolIncomingSuffix
	file, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return "", "", vterrors.Wrapf(err, "creating %q", tmpPath)
	}
	written, err := tm.streamBufferPoolPages(ctx, primary, file,
		bufferpool.ByName(spaces), poolPages)
	// After a failed stream the file is removed, so its close error does not matter.
	closeErr := file.Close()
	if err == nil && closeErr != nil {
		err = vterrors.Wrapf(closeErr, "closing %q", tmpPath)
	}
	if err == nil && written == 0 {
		err = vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"no pages of the primary's tablespaces exist on this tablet")
	}
	if err != nil {
		if removeErr := os.Remove(tmpPath); removeErr != nil {
			err = vterrors.Wrapf(err, "removing %q also failed: %v", tmpPath, removeErr)
		}
		return "", "", err
	}
	return tmpPath, path, nil
}

// streamBufferPoolPages streams the primary's page list into w, with each
// tablespace ID changed to the one replica has for its name, and returns the
// number of pages written, which is at most poolPages.
func (tm *TabletManager) streamBufferPoolPages(
	ctx context.Context,
	primary *topodatapb.Tablet,
	w io.Writer,
	replica map[string]uint32,
	poolPages uint64,
) (uint64, error) {
	alias := topoproto.TabletAliasString(primary.Alias)
	stream, err := tm.tmc.SendBufferPoolPages(ctx, primary,
		&tabletmanagerdatapb.SendBufferPoolPagesRequest{})
	if err != nil {
		return 0, vterrors.Wrapf(err, "streaming the buffer pool pages of primary %v", alias)
	}
	spaces, first, err := recvBufferPoolTablespaces(stream)
	if err != nil {
		return 0, vterrors.Wrapf(err, "receiving the tablespaces of primary %v", alias)
	}
	pages := &bufferPoolPagesReader{stream: stream, pending: first}
	written, err := bufferpool.Translate(pages, w, spaces, replica, poolPages)
	if err != nil {
		return 0, vterrors.Wrapf(err, "copying the buffer pool pages of primary %v", alias)
	}
	return written, nil
}

// recvBufferPoolTablespaces receives the tablespaces that start the stream,
// and returns them with the first chunk of pages, which is nil when the stream
// ends without pages. The fetch deadline bounds the loop.
func recvBufferPoolTablespaces(
	stream tmclient.BufferPoolPagesStream,
) (map[uint32]string, []byte, error) {
	spaces := make(map[uint32]string)
	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return spaces, nil, nil
		}
		if err != nil {
			return nil, nil, err
		}
		for _, space := range msg.Tablespaces {
			spaces[space.Id] = space.Name
		}
		if len(msg.Pages) > 0 {
			return spaces, msg.Pages, nil
		}
	}
}

// bufferPoolPagesReader reads the page list of a SendBufferPoolPages stream
// whose tablespaces were received. pending is the unread rest of a chunk.
type bufferPoolPagesReader struct {
	stream  tmclient.BufferPoolPagesStream
	pending []byte
}

// Read returns the rest of the last chunk, or else receives one message. A
// message without pages reads 0 bytes, which bufio.Scanner tolerates only a
// bounded number of times in a row.
func (r *bufferPoolPagesReader) Read(p []byte) (int, error) {
	if len(r.pending) == 0 {
		msg, err := r.stream.Recv()
		if err != nil {
			return 0, err
		}
		if len(msg.Tablespaces) > 0 {
			return 0, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT,
				"the primary sent tablespaces after pages")
		}
		r.pending = msg.Pages
	}
	n := copy(p, r.pending)
	r.pending = r.pending[n:]
	return n, nil
}

// bufferPoolLoadTimeout returns the load timeout that d sets, or
// bufferPoolDefaultLoadTimeout when d is unset, not positive or out of range.
func bufferPoolLoadTimeout(d *vttimepb.Duration) time.Duration {
	timeout, _, err := protoutil.DurationFromProto(d)
	if err != nil {
		log.Warn("Using the default buffer pool load timeout", slog.Any("error", err))
		return bufferPoolDefaultLoadTimeout
	}
	// An unset d gives 0.
	if timeout <= 0 {
		return bufferPoolDefaultLoadTimeout
	}
	return timeout
}

// SendBufferPoolPages dumps the full buffer pool page list of this MySQL, then
// streams the tablespace map and the page file to the caller.
func (tm *TabletManager) SendBufferPoolPages(
	ctx context.Context,
	req *tabletmanagerdatapb.SendBufferPoolPagesRequest,
	send func(*tabletmanagerdatapb.SendBufferPoolPagesResponse) error,
) error {
	// One dump at a time: a concurrent second call would read the raised
	// dump_pct as the original and restore it, and could not tell its own
	// completion status from the first call's.
	if err := tm.bufferPoolDumpSem.Acquire(ctx, 1); err != nil {
		return vterrors.Wrap(err, "waiting for another buffer pool dump")
	}
	defer tm.bufferPoolDumpSem.Release(1)

	dumpCtx, cancel := context.WithTimeout(ctx, bufferPoolDumpTimeout)
	defer cancel()
	if err := bufferpool.Dump(dumpCtx, tm.MysqlDaemon, bufferPoolDumpPoll); err != nil {
		return vterrors.Wrap(err, "dumping the buffer pool")
	}
	path, err := bufferpool.ReadPath(ctx, tm.MysqlDaemon)
	if err != nil {
		return err
	}
	// MySQL renames a later dump over the path, so the open file keeps this dump.
	file, err := os.Open(path)
	if err != nil {
		return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"opening the buffer pool file %q: %v", path, err)
	}
	// Closing a file that was only read cannot lose data.
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return vterrors.Wrapf(err, "reading the size of the buffer pool file %q", path)
	}

	spaces, err := bufferpool.ReadTablespaces(ctx, tm.MysqlDaemon)
	if err != nil {
		return err
	}
	if err := sendBufferPoolTablespaces(spaces, send); err != nil {
		return err
	}
	return sendBufferPoolFile(file, info.Size(), send)
}

// sendBufferPoolTablespaces sends the tablespaces sorted by ID, in messages of
// at most bufferPoolTablespacesPerMessage.
func sendBufferPoolTablespaces(
	spaces map[uint32]string,
	send func(*tabletmanagerdatapb.SendBufferPoolPagesResponse) error,
) error {
	ids := make([]uint32, 0, len(spaces))
	for id := range spaces {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for batch := range slices.Chunk(ids, bufferPoolTablespacesPerMessage) {
		msg := &tabletmanagerdatapb.SendBufferPoolPagesResponse{
			Tablespaces: make([]*tabletmanagerdatapb.BufferPoolTablespace, 0, len(batch)),
		}
		for _, id := range batch {
			msg.Tablespaces = append(msg.Tablespaces,
				&tabletmanagerdatapb.BufferPoolTablespace{Id: id, Name: spaces[id]})
		}
		if err := send(msg); err != nil {
			return err
		}
	}
	return nil
}

// sendBufferPoolFile sends r, which holds size bytes, in messages of at most
// bufferPoolChunkSize bytes. It fails if r has not ended after the reads that
// size bytes need, plus the read that returns EOF.
func sendBufferPoolFile(
	r io.Reader,
	size int64,
	send func(*tabletmanagerdatapb.SendBufferPoolPagesResponse) error,
) error {
	for range size/bufferPoolChunkSize + 2 {
		// Each message gets its own buffer: gRPC may read a message after send returns.
		buf := make([]byte, bufferPoolChunkSize)
		n, err := io.ReadFull(r, buf)
		if n > 0 {
			msg := &tabletmanagerdatapb.SendBufferPoolPagesResponse{Pages: buf[:n]}
			if sendErr := send(msg); sendErr != nil {
				return sendErr
			}
		}
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil
		}
		if err != nil {
			return vterrors.Wrap(err, "reading the buffer pool file")
		}
	}
	return vterrors.VT13001("the buffer pool file is longer than its size")
}

// GetBufferPoolPageLoadStatus reports the latest buffer pool job, with MySQL's
// buffer pool load status unless the job is fetching, when that status is an
// earlier load's, or restarting, when mysqld may be down. A load status that
// cannot be read fails the call only when no job has run.
func (tm *TabletManager) GetBufferPoolPageLoadStatus(
	ctx context.Context,
	req *tabletmanagerdatapb.GetBufferPoolPageLoadStatusRequest,
) (*tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse, error) {
	// No job reads as the zero job, which is in phase NONE.
	var job bufferPoolLoad
	tm.mutex.Lock()
	if tm._bufferPoolLoad != nil {
		job = *tm._bufferPoolLoad
	}
	tm.mutex.Unlock()

	resp := &tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse{Phase: job.phase}
	if job.err != nil {
		resp.Error = job.err.Error()
	}
	if !job.startedAt.IsZero() {
		resp.StartedAt = protoutil.TimeToProto(job.startedAt)
	}
	if !job.finishedAt.IsZero() {
		resp.FinishedAt = protoutil.TimeToProto(job.finishedAt)
	}
	switch job.phase {
	case tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_FETCHING,
		tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_RESTARTING:
		return resp, nil
	}
	status, err := bufferpool.ReadLoadStatus(ctx, tm.MysqlDaemon)
	if err != nil {
		if job.phase == tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_NONE {
			return nil, err
		}
		return resp, nil
	}
	resp.PagesLoaded, resp.PagesTotal = status.Done, status.Total
	resp.MysqlLoadStatus = status.Raw
	return resp, nil
}
