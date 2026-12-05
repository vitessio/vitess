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

package bufferpool

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vterrors"
)

func TestParseLoadStatus(t *testing.T) {
	cases := []struct {
		raw         string
		state       State
		done, total uint64
	}{
		{"Loading of buffer pool not started", StateNotStarted, 0, 0},
		{"Loading buffer pool(s) from /d/ib_buffer_pool", StateInProgress, 0, 0},
		{"Loaded 2048/4096 pages", StateInProgress, 2048, 4096},
		{"Buffer pool(s) load completed at 261123 13:41:16", StateCompleted, 0, 0},
		{
			"Buffer pool(s) load completed at 261123 13:41:16 (/d/ib_buffer_pool was empty)",
			StateCompleted, 0, 0,
		},
		{"Buffer pool(s) load aborted on request", StateAborted, 0, 0},
		{
			"Cannot open '/d/ib_buffer_pool' for reading: No such file or directory",
			StateFailed, 0, 0,
		},
		{"Loaded x/4096 pages", StateFailed, 0, 0},
		{"Loaded 1/2", StateFailed, 0, 0},
		{"Loaded 12 pages", StateFailed, 0, 0},
		{"Loaded 1/x pages", StateFailed, 0, 0},
		{"anything else", StateFailed, 0, 0},
	}
	for _, c := range cases {
		got := ParseLoadStatus(c.raw)
		assert.Equal(t, Status{State: c.state, Done: c.done, Total: c.total, Raw: c.raw}, got)
	}
}

func TestParseDumpStatus(t *testing.T) {
	cases := map[string]State{
		"Dumping of buffer pool not started":                StateNotStarted,
		"Dumping buffer pool(s) to /d/ib_buffer_pool":       StateInProgress,
		"Dumping buffer pool 1/1, page 10/20":               StateInProgress,
		"Buffer pool(s) dump completed at 261123 13:39:09":  StateCompleted,
		"Cannot rename '/d/f.incomplete' to '/d/f': Denied": StateFailed,
	}
	for raw, state := range cases {
		assert.Equal(t, state, ParseDumpStatus(raw).State, raw)
	}
}

func TestFilePath(t *testing.T) {
	assert.Equal(t, "/h/ib_buffer_pool", FilePath("/h", "/d", "ib_buffer_pool"))
	assert.Equal(t, "/d/ib_buffer_pool", FilePath("", "/d/", "ib_buffer_pool"))
	assert.Equal(t, "/h/sub/f", FilePath("/h", "/d", "sub/f"))
}

func TestTranslate(t *testing.T) {
	primary := map[uint32]string{
		5: "vt_ks/t", 6: "innodb_temporary",
		7: "innodb_undo_001", 8: "vt_ks/gone",
	}
	replica := map[string]uint32{"vt_ks/t": 50, "innodb_temporary": 60, "innodb_undo_001": 70}
	in := "0,1\n5,2\n6,3\n7,4\n8,5\n9,6\n"

	var out bytes.Buffer
	n, err := Translate(strings.NewReader(in), &out, primary, replica, 100)
	require.NoError(t, err)
	assert.Equal(t, uint64(2), n)
	assert.Equal(t, "0,1\n50,2\n", out.String())

	out.Reset()
	n, err = Translate(strings.NewReader(in), &out, primary, replica, 1)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), n)
	assert.Equal(t, "0,1\n", out.String())

	// At a clean io.EOF, a last line without a newline counts.
	out.Reset()
	n, err = Translate(iotest.OneByteReader(strings.NewReader("5,2\n5,3")), &out,
		primary, replica, 100)
	require.NoError(t, err)
	assert.Equal(t, uint64(2), n)
	assert.Equal(t, "50,2\n50,3\n", out.String())

	for _, bad := range []string{"5\n", "5,x\n", "4294967296,1\n", "5,1,2\n", "\n"} {
		_, err = Translate(strings.NewReader(bad), io.Discard, primary, replica, 100)
		assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err), "%q", bad)
	}

	_, err = Translate(strings.NewReader("5,2\n"+strings.Repeat("1", 70*1024)+"\n"), io.Discard,
		primary, replica, 100)
	assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
	require.ErrorContains(t, err, "line 2")

	boom := errors.New("boom")
	_, err = Translate(iotest.ErrReader(boom), io.Discard, primary, replica, 100)
	require.ErrorContains(t, err, "boom")
	assert.NotEqual(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))

	// A read error cuts "5,12" short to "5,1", which is not a page, even when
	// it would be the last page needed.
	for _, maxPages := range []uint64{100, 1} {
		cut := io.MultiReader(strings.NewReader("5,1"), iotest.ErrReader(boom))
		n, err = Translate(cut, io.Discard, primary, replica, maxPages)
		require.ErrorContains(t, err, "boom", "maxPages %d", maxPages)
		assert.Zero(t, n, "maxPages %d", maxPages)
	}

	// A read error fails the call even when the read that fails also returns
	// the last page needed.
	n, err = Translate(&dataErrReader{data: "5,2\n", err: boom}, io.Discard,
		primary, replica, 1)
	require.ErrorContains(t, err, "boom")
	assert.Equal(t, uint64(1), n)

	// A small output fails at the final flush, a large one inside the loop.
	for _, lines := range []int{1, 5000} {
		_, err = Translate(strings.NewReader(strings.Repeat("0,1\n", lines)), failWriter{boom},
			primary, replica, 100000)
		require.ErrorContains(t, err, "writing page list", "%d lines", lines)
		assert.ErrorContains(t, err, "boom", "%d lines", lines)
	}
}

type failWriter struct{ err error }

// dataErrReader returns the rest of data, and err, from each Read.
type dataErrReader struct {
	data string
	err  error
}

func (r *dataErrReader) Read(p []byte) (int, error) {
	n := copy(p, r.data)
	r.data = r.data[n:]
	return n, r.err
}

func (w failWriter) Write([]byte) (int, error) { return 0, w.err }

func TestByName(t *testing.T) {
	assert.Equal(t, map[string]uint32{"a": 1, "b": 2}, ByName(map[uint32]string{1: "a", 2: "b"}))
}
