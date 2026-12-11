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
	"encoding/json"
	"net/http"

	"github.com/spf13/pflag"

	"vitess.io/vitess/go/acl"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/maintained"
)

// maintainedStateFlags are the maintained-state engine's settings. The engine
// exists only when enabled is set: with it off there is no engine, no stats,
// no debug handler and no log line.
type maintainedStateFlags struct {
	enabled bool
	cfg     maintained.Config
}

var maintainedState = maintainedStateFlags{cfg: maintained.DefaultConfig()}

func init() {
	servenv.OnParseFor("vttablet", registerMaintainedStateFlags)
}

func registerMaintainedStateFlags(fs *pflag.FlagSet) {
	fs.BoolVar(&maintainedState.enabled, "maintained-state", maintainedState.enabled, "Keep maintained-state instances (such as table checksums) current from the binlog stream. Experimental.")
	fs.DurationVar(&maintainedState.cfg.LockWaitTimeout, "maintained-state-lock-wait-timeout", maintainedState.cfg.LockWaitTimeout, "How long a maintained-state seed waits for its table lock. At least 1s.")
	fs.IntVar(&maintainedState.cfg.MaxConcurrentSeeds, "maintained-state-max-concurrent-seeds", maintainedState.cfg.MaxConcurrentSeeds, "How many maintained-state seeds may run at once. At least 1.")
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
	if !flags.enabled || tsv.maintained != nil {
		return nil
	}
	e, err := maintained.NewEngine(flags.cfg, tsv.vstreamer, tsv.config.DB.FilteredWithDB(), tsv.config.DB.DBName, tsv.env.Parser())
	if err != nil {
		return vterrors.Wrap(err, "maintained-state")
	}
	e.ExportStats(tsv.exporter)
	tsv.maintained = e
	tsv.sm.maintained = e
	tsv.exporter.HandleFunc("/debug/maintained", func(w http.ResponseWriter, r *http.Request) {
		maintainedStatusHandler(e, w, r)
	})
	return nil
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
