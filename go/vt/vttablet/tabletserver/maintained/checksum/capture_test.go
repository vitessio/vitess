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
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/maintained"
)

// serveCapture asks e's /debug/maintained/capture handler for query. It
// makes no assertions, so it may run off the test goroutine.
func serveCapture(e *maintained.Engine, query url.Values) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	e.ServeCapture(w, httptest.NewRequest(http.MethodGet, "/debug/maintained/capture?"+query.Encode(), nil))
	return w
}

// decodeCapture returns w's code and, on success, its decoded capture.
func decodeCapture(t *testing.T, w *httptest.ResponseRecorder) (int, string, string, json.RawMessage) {
	t.Helper()
	if w.Code != http.StatusOK {
		return w.Code, "", "", nil
	}
	var got struct {
		Key      string          `json:"key"`
		Position string          `json:"position"`
		Value    json.RawMessage `json:"value"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got), w.Body.String())
	return w.Code, got.Key, got.Position, got.Value
}

func capture(t *testing.T, e *maintained.Engine, query url.Values) (int, string, string, json.RawMessage) {
	t.Helper()
	return decodeCapture(t, serveCapture(e, query))
}

func snapshotJSON(t *testing.T, s Snapshot) string {
	t.Helper()
	b, err := json.Marshal(s)
	require.NoError(t, err)
	return string(b)
}

// TestCaptureEndpoint checks /debug/maintained/capture against a serving
// checksum: the value it returns at a position is a fresh seed's at that
// position, and it waits for the stream to reach a position it hasn't yet.
func TestCaptureEndpoint(t *testing.T) {
	exec(t, "create table cc (id bigint primary key, v varchar(32), j json)",
		`insert into cc values (1, 'a', '{"k": 1}'), (2, 'b', null), (3, null, '[1, 2, 3]')`)
	t.Cleanup(func() { exec(t, "drop table if exists cc") })

	m := NewMaintainer()
	ts := &tapStreamer{}
	e := newEngine(t, m, ts)
	key := Spec{Table: "cc"}.Key()
	require.NoError(t, e.Add(Spec{Table: "cc"}))
	waitServing(t, e, key)

	exec(t, "insert into cc values (4, 'd', '{}')")
	want, pos := freshSeed(t, m, Spec{Table: "cc"})
	require.EqualValues(t, 4, want.Rows)

	t.Run("at a position", func(t *testing.T) {
		code, k, p, v := capture(t, e, url.Values{"key": {"checksum/cc"}, "position": {replication.EncodePosition(pos)}})
		require.Equal(t, http.StatusOK, code)
		assert.Equal(t, "checksum/cc", k)
		assert.Equal(t, replication.EncodePosition(pos), p)
		assert.JSONEq(t, snapshotJSON(t, want), string(v))
	})
	t.Run("at the current position", func(t *testing.T) {
		code, _, p, v := capture(t, e, url.Values{"key": {"checksum/cc"}})
		require.Equal(t, http.StatusOK, code)
		assert.Equal(t, replication.EncodePosition(pos), p)
		assert.JSONEq(t, snapshotJSON(t, want), string(v))
	})
	t.Run("waits for the position", func(t *testing.T) {
		// Hold the stream back, so the instance can't have reached the
		// update's position when the request arrives.
		ts.gate.Lock()
		exec(t, "update cc set v = 'bb', j = '{\"k\": 2}' where id = 2")
		want2, pos2 := freshSeed(t, m, Spec{Table: "cc"})
		require.NotEqual(t, want.Sum, want2.Sum)
		done := make(chan *httptest.ResponseRecorder, 1)
		go func() {
			done <- serveCapture(e, url.Values{"key": {"checksum/cc"}, "position": {replication.EncodePosition(pos2)}})
		}()
		select {
		case w := <-done:
			ts.gate.Unlock()
			require.FailNow(t, "the capture didn't wait for the stream", "%d %s", w.Code, w.Body.String())
		case <-time.After(100 * time.Millisecond):
		}
		ts.gate.Unlock()
		code, _, p, v := decodeCapture(t, <-done)
		require.Equal(t, http.StatusOK, code)
		assert.Equal(t, replication.EncodePosition(pos2), p)
		assert.JSONEq(t, snapshotJSON(t, want2), string(v))
	})
	t.Run("a position the tablet never reaches", func(t *testing.T) {
		code, _, _, _ := capture(t, e, url.Values{
			"key":      {"checksum/cc"},
			"position": {replication.EncodePosition(pos) + ",3e11fa47-71ca-11e1-9e33-c80aa9429562:1"},
			"timeout":  {"50ms"},
		})
		assert.Equal(t, http.StatusGatewayTimeout, code)
	})
}
