/*
Copyright 2022 The Vitess Authors.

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

package vdiff

import (
	"context"

	"vitess.io/vitess/go/sqltypes"
	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/vtgate/engine"
)

// shardStreamer streams rows from one shard.
// shardStreamer satisfies engine.StreamExecutor, and can be added to Primitives of engine.MergeSort.
// Each tableDiffer has one shardStreamer per source and one for the target.
type shardStreamer struct {
	tablet *topodatapb.Tablet // tablet currently picked to stream from
	shard  string

	snapshotPosition string                // gtid set of the current snapshot which is being streamed from
	result           chan *sqltypes.Result // the next row is sent to this channel and received by the comparator
	err              error
}

var _ engine.StreamExecutor = (*shardStreamer)(nil)

// StreamExecute implements the StreamExecutor interface of the Primitive executor and
// it simply waits for a result to be available for this shard and sends it to the merge sorter.
func (sm *shardStreamer) StreamExecute(ctx context.Context, _ engine.VCursor, _ map[string]*querypb.BindVariable, _, _ bool, callback func(*sqltypes.Result) error) error {
	// Read the channel once: the next diff replaces it, and this stream may still
	// be running then.
	resultch := sm.result
	for {
		select {
		case result, ok := <-resultch:
			if !ok {
				return sm.err
			}
			if err := callback(result); err != nil {
				return err
			}
		case <-ctx.Done():
			// The merge sorter waits for this stream before it returns an error from another shard.
			return ctx.Err()
		}
	}
}
