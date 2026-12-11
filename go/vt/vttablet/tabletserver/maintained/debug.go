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
	"net/http"
	"strings"
	"time"

	"vitess.io/vitess/go/acl"
	"vitess.io/vitess/go/mysql/replication"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vterrors"
)

// DefaultCaptureTimeout is how long ServeCapture waits for an instance to
// reach the requested position when the request names no timeout.
const DefaultCaptureTimeout = 10 * time.Second

// CaptureResponse is a capture as ServeCapture returns it.
type CaptureResponse struct {
	Key      string `json:"key"`
	Position string `json:"position"`
	Value    any    `json:"value"`
}

// ServeStatus writes the engine's Status as JSON. It needs the DEBUGGING ACL.
func (e *Engine) ServeStatus(w http.ResponseWriter, r *http.Request) {
	if err := acl.CheckAccessHTTP(r, acl.DEBUGGING); err != nil {
		acl.SendError(w, err)
		return
	}
	writeJSON(w, e.Status())
}

// Capture returns the value of the instance named by key (kind/table or
// kind/table/id) at the first of its positions that contains position,
// waiting up to timeout (DefaultCaptureTimeout if zero) for it to get there.
// An empty position means the instance's current one.
func (e *Engine) Capture(ctx context.Context, key, position string, timeout time.Duration) (CaptureResponse, error) {
	k, err := parseKey(key)
	if err != nil {
		return CaptureResponse{}, err
	}
	if timeout <= 0 {
		timeout = DefaultCaptureTimeout
	}
	var pos replication.Position
	if position != "" {
		if pos, err = replication.DecodePosition(position); err != nil {
			return CaptureResponse{}, vterrors.Wrapf(vterrors.New(vtrpcpb.Code_INVALID_ARGUMENT, err.Error()), "position %q", position)
		}
	} else if pos, err = e.AppliedPosition(k); err != nil {
		return CaptureResponse{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	c, err := e.CaptureAt(ctx, k, pos)
	if err != nil {
		return CaptureResponse{}, err
	}
	return CaptureResponse{Key: k.String(), Position: replication.EncodePosition(c.Position), Value: c.Value}, nil
}

// ServeCapture writes Capture's result as JSON for ?key=, ?position= and
// ?timeout= (a duration). It needs the DEBUGGING ACL.
func (e *Engine) ServeCapture(w http.ResponseWriter, r *http.Request) {
	if err := acl.CheckAccessHTTP(r, acl.DEBUGGING); err != nil {
		acl.SendError(w, err)
		return
	}
	var timeout time.Duration
	if s := r.FormValue("timeout"); s != "" {
		var err error
		if timeout, err = time.ParseDuration(s); err != nil || timeout <= 0 {
			http.Error(w, "invalid timeout", http.StatusBadRequest)
			return
		}
	}
	c, err := e.Capture(r.Context(), r.FormValue("key"), r.FormValue("position"), timeout)
	if err != nil {
		http.Error(w, err.Error(), httpStatus(err))
		return
	}
	writeJSON(w, c)
}

func writeJSON(w http.ResponseWriter, v any) {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Write(b)
}

// parseKey parses an instance key written as kind/table or kind/table/id.
func parseKey(s string) (Key, error) {
	parts := strings.Split(s, "/")
	if len(parts) < 2 || len(parts) > 3 || parts[0] == "" || parts[1] == "" {
		return Key{}, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "key %q is not kind/table or kind/table/id", s)
	}
	k := Key{Kind: parts[0], Table: parts[1]}
	if len(parts) == 3 {
		k.ID = parts[2]
	}
	return k, nil
}

func httpStatus(err error) int {
	switch vterrors.Code(err) {
	case vtrpcpb.Code_NOT_FOUND:
		return http.StatusNotFound
	case vtrpcpb.Code_INVALID_ARGUMENT:
		return http.StatusBadRequest
	case vtrpcpb.Code_DEADLINE_EXCEEDED, vtrpcpb.Code_CANCELED:
		return http.StatusGatewayTimeout
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return http.StatusGatewayTimeout
	}
	return http.StatusServiceUnavailable
}
