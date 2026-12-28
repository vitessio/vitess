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

package wrangler

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/vtenv"
)

// TestMergeSorterReturnsShardError: when one source's stream fails while
// another sends nothing more, as a throttled one does, the merge sorter
// returns the error. The idle stream ends with the context the merge sorter
// cancels, so the merge sorter doesn't wait for it to send a row.
func TestMergeSorterReturnsShardError(t *testing.T) {
	fields := sqltypes.MakeTestFields("id", "int64")
	streamer := func(id string) *shardStreamer {
		sm := &shardStreamer{result: make(chan *sqltypes.Result, 1)}
		sm.result <- sqltypes.MakeTestResult(fields, id)
		return sm
	}
	// The failing stream's row sorts first, so the merge sorter reads from
	// it next, whichever order it starts the streams in.
	failing, idle := streamer("1"), streamer("2")
	failing.err = errors.New("stream failed")
	close(failing.result)
	ms := newMergeSorter(map[string]*shardStreamer{"-80": failing, "80-": idle}, []compareColInfo{{colIndex: 0, isPK: true}}, collations.MySQL8())

	pe := newPrimitiveExecutor(t.Context(), ms, vtenv.NewTestEnv())
	errc := make(chan error, 1)
	go func() {
		for {
			row, err := pe.next()
			if err != nil || row == nil {
				errc <- err
				return
			}
		}
	}()
	var err error
	require.Eventually(t, func() bool {
		select {
		case err = <-errc:
			return true
		default:
			return false
		}
	}, 30*time.Second, 10*time.Millisecond)
	require.ErrorContains(t, err, "stream failed")
}
