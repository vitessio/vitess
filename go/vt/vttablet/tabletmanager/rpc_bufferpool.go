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
	"os"
	"slices"
	"time"

	"vitess.io/vitess/go/vt/mysqlctl/bufferpool"
	"vitess.io/vitess/go/vt/vterrors"

	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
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
)

// These are stubs that later changes replace with the buffer pool warm-up.

// LoadBufferPoolPagesFromPrimary warms the buffer pool from the primary's page list.
func (tm *TabletManager) LoadBufferPoolPagesFromPrimary(
	ctx context.Context,
	req *tabletmanagerdatapb.LoadBufferPoolPagesFromPrimaryRequest,
) (*tabletmanagerdatapb.LoadBufferPoolPagesFromPrimaryResponse, error) {
	return nil, vterrors.Errorf(
		vtrpcpb.Code_UNIMPLEMENTED, "LoadBufferPoolPagesFromPrimary is not implemented",
	)
}

// RestartWithBufferPoolPrewarm restarts mysqld and reloads the buffer pool it had.
func (tm *TabletManager) RestartWithBufferPoolPrewarm(
	ctx context.Context,
	req *tabletmanagerdatapb.RestartWithBufferPoolPrewarmRequest,
) (*tabletmanagerdatapb.RestartWithBufferPoolPrewarmResponse, error) {
	return nil, vterrors.Errorf(
		vtrpcpb.Code_UNIMPLEMENTED, "RestartWithBufferPoolPrewarm is not implemented",
	)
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

// GetBufferPoolPageLoadStatus reports the progress of the buffer pool warm-up.
func (tm *TabletManager) GetBufferPoolPageLoadStatus(
	ctx context.Context,
	req *tabletmanagerdatapb.GetBufferPoolPageLoadStatusRequest,
) (*tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse, error) {
	return nil, vterrors.Errorf(
		vtrpcpb.Code_UNIMPLEMENTED, "GetBufferPoolPageLoadStatus is not implemented",
	)
}
