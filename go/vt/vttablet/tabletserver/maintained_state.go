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

package tabletserver

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/spf13/pflag"

	"vitess.io/vitess/go/acl"
	"vitess.io/vitess/go/mysql/replication"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/maintained"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/maintained/checksum"
)

// maintainedStateFlags are the maintained-state engine's settings. The engine
// exists only when enabled is set: with it off there is no engine, no stats,
// no debug handler and no log line.
type maintainedStateFlags struct {
	enabled bool
	cfg     maintained.Config
	// checksumTables are the tables whose checksums are kept.
	checksumTables []string
}

var maintainedState = maintainedStateFlags{cfg: maintained.DefaultConfig()}

func init() {
	servenv.OnParseFor("vttablet", registerMaintainedStateFlags)
}

func registerMaintainedStateFlags(fs *pflag.FlagSet) {
	fs.BoolVar(&maintainedState.enabled, "maintained-state", maintainedState.enabled, "Keep maintained-state instances (such as table checksums) current from the binlog stream. Experimental.")
	fs.DurationVar(&maintainedState.cfg.LockWaitTimeout, "maintained-state-lock-wait-timeout", maintainedState.cfg.LockWaitTimeout, "How long a maintained-state seed waits for its table lock. At least 1s.")
	fs.IntVar(&maintainedState.cfg.MaxConcurrentSeeds, "maintained-state-max-concurrent-seeds", maintainedState.cfg.MaxConcurrentSeeds, "How many maintained-state seeds may run at once. At least 1.")
	fs.StringSliceVar(&maintainedState.checksumTables, "maintained-checksum-tables", maintainedState.checksumTables, "Tables of the tablet's database whose row checksums are kept current, comparable between a primary and its replicas at one GTID position. Requires --maintained-state.")
}

// maintainedEngine is the part of the maintained-state engine the state
// manager drives.
type maintainedEngine interface {
	Open(tabletType topodatapb.TabletType)
	Close()
}

// initMaintainedState builds the maintained-state engine if it is enabled. It
// runs from InitDBConfig, once the database settings are known, and fails it
// if the settings are invalid.
func (tsv *TabletServer) initMaintainedState(flags maintainedStateFlags) error {
	if !flags.enabled {
		if len(flags.checksumTables) > 0 {
			return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "--maintained-checksum-tables requires --maintained-state")
		}
		return nil
	}
	if tsv.maintained != nil {
		return nil
	}
	e, err := maintained.NewEngine(flags.cfg, tsv.vstreamer, tsv.config.DB.FilteredWithDB(), tsv.config.DB.DBName, tsv.env.Parser())
	if err != nil {
		return vterrors.Wrap(err, "maintained-state")
	}
	e.ExportStats(tsv.exporter)
	e.Register(checksum.NewMaintainer())
	for _, table := range flags.checksumTables {
		if table = strings.TrimSpace(table); table == "" {
			continue
		}
		if err := e.Add(checksum.Spec{Table: table}); err != nil {
			return vterrors.Wrapf(err, "maintained-state: checksum of %s", table)
		}
	}
	tsv.maintained = e
	tsv.sm.maintained = e
	tsv.exporter.HandleFunc("/debug/maintained", func(w http.ResponseWriter, r *http.Request) {
		maintainedStatusHandler(e, w, r)
	})
	tsv.exporter.HandleFunc("/debug/maintained/capture", func(w http.ResponseWriter, r *http.Request) {
		maintainedCaptureHandler(e, w, r)
	})
	return nil
}

// maintainedCapture is a capture as /debug/maintained/capture returns it.
type maintainedCapture struct {
	Key      string `json:"key"`
	Position string `json:"position"`
	Value    any    `json:"value"`
}

// maintainedCaptureHandler returns an instance's value at a GTID position:
// at the first one that contains ?position=, waiting up to ?timeout= (10s by
// default) for the instance to get there, or at its current one if no
// position is given. The instance is named by ?key=, as kind/table.
func maintainedCaptureHandler(e *maintained.Engine, w http.ResponseWriter, r *http.Request) {
	if err := acl.CheckAccessHTTP(r, acl.DEBUGGING); err != nil {
		acl.SendError(w, err)
		return
	}
	key, err := parseMaintainedKey(r.FormValue("key"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	timeout := 10 * time.Second
	if s := r.FormValue("timeout"); s != "" {
		if timeout, err = time.ParseDuration(s); err != nil || timeout <= 0 {
			http.Error(w, "invalid timeout", http.StatusBadRequest)
			return
		}
	}
	var pos replication.Position
	if s := r.FormValue("position"); s != "" {
		if pos, err = replication.DecodePosition(s); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
	} else if pos, err = e.AppliedPosition(key); err != nil {
		http.Error(w, err.Error(), maintainedHTTPStatus(err))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), timeout)
	defer cancel()
	c, err := e.CaptureAt(ctx, key, pos)
	if err != nil {
		http.Error(w, err.Error(), maintainedHTTPStatus(err))
		return
	}
	b, err := json.MarshalIndent(maintainedCapture{Key: key.String(), Position: replication.EncodePosition(c.Position), Value: c.Value}, "", "  ")
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Write(b)
}

// parseMaintainedKey parses an instance key written as kind/table or
// kind/table/id.
func parseMaintainedKey(s string) (maintained.Key, error) {
	parts := strings.Split(s, "/")
	if len(parts) < 2 || len(parts) > 3 || parts[0] == "" || parts[1] == "" {
		return maintained.Key{}, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "key %q is not kind/table or kind/table/id", s)
	}
	k := maintained.Key{Kind: parts[0], Table: parts[1]}
	if len(parts) == 3 {
		k.ID = parts[2]
	}
	return k, nil
}

func maintainedHTTPStatus(err error) int {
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

func maintainedStatusHandler(e *maintained.Engine, w http.ResponseWriter, r *http.Request) {
	if err := acl.CheckAccessHTTP(r, acl.DEBUGGING); err != nil {
		acl.SendError(w, err)
		return
	}
	b, err := json.MarshalIndent(e.Status(), "", "  ")
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Write(b)
}
