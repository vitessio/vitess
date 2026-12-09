/*
Copyright 2024 The Vitess Authors.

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

package cli

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/vt/log/logtest"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/vterrors"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

// TestRunFailsToStartTabletManager tests the code path in 'run' where we fail to start the TabletManager
// this is done by starting vttablet without a cnf file but requesting it to restore from backup.
// When starting, the TabletManager checks if it needs to restore, in tm.handleRestore but this step will
// fail if we do not provide a cnf file and if the flag --restore-from-backup is provided.
func TestRunFailsToStartTabletManager(t *testing.T) {
	ts, factory := memorytopo.NewServerAndFactory(t.Context(), "cell")
	topo.RegisterFactory("test", factory)

	args := append([]string{}, os.Args...)
	t.Cleanup(func() {
		ts.Close()
		tabletPath = ""
		os.Args = append([]string{}, args...)
	})

	flags := map[string]string{
		"--topo-implementation":        "test",
		"--topo-global-server-address": "localhost",
		"--topo-global-root":           "cell",
		"--db-host":                    "localhost",
		"--db-port":                    "3306",
		"--init-keyspace":              "ks",
		"--init-shard":                 "0",
		"--init-tablet-type":           "replica",
	}

	var flagArgs []string
	for flag, value := range flags {
		flagArgs = append(flagArgs, flag, value)
	}

	flagArgs = append(flagArgs,
		"--tablet-path", "cell-1", "--restore-from-backup",
	)

	os.Args = append([]string{"vttablet"}, flagArgs...)

	// Creating and canceling the context so that pending tasks in tm_init gets canceled before we close the topo server
	ctx := t.Context()

	err := Main.ExecuteContext(ctx)
	require.ErrorContains(t, err, "you cannot enable --restore-from-backup or --restore-with-clone without a my.cnf file")
}

// TestInitConfigLogsRedactedConfig checks that the logged config has the
// database passwords from the config file redacted.
func TestInitConfigLogsRedactedConfig(t *testing.T) {
	const password = "cfg-password-sentinel"
	cfgFile := filepath.Join(t.TempDir(), "tablet.yaml")
	require.NoError(t, os.WriteFile(cfgFile, []byte("db:\n  host: localhost\n  app:\n    user: vt_app_cfg\n    password: "+password+"\n"), 0o644))
	oldTabletConfig := tabletConfig
	t.Cleanup(func() { tabletConfig = oldTabletConfig })
	tabletConfig = cfgFile

	logs := logtest.Capture(t, slog.LevelInfo)
	_, _, _ = initConfig(&topodatapb.TabletAlias{Cell: "cell", Uid: 1}, collations.MySQL8())

	record := logs.Record(t, "Loaded config file successfully")
	assert.Contains(t, record["config"], "user: vt_app_cfg")
	assert.Contains(t, record["config"], "password: '****'")
	assert.NotContains(t, logs.String(), password)
}

// TestInitConfigRejectsOldTLSVersion checks that vttablet refuses to start
// when its tablet config file asks for a minimal TLS version older than 1.2
// for the database or for an external connection that uses TLS, and that it
// starts with TLSv1.3, or with the deprecated TLSv1.2 and a warning.
func TestInitConfigRejectsOldTLSVersion(t *testing.T) {
	// The database and the external connection both require TLS for the
	// dba user. The %s verbs are their minimal TLS versions.
	const cfgTemplate = `db:
  host: localhost
  sslMode: required
  tlsMinVersion: %s
  dba:
    useSsl: true
externalConnections:
  ext:
    host: ext.example.com
    sslMode: required
    tlsMinVersion: %s
    dba:
      useSsl: true
`
	tests := []struct {
		name       string
		dbVersion  string
		extVersion string
		wantErr    string
	}{
		{name: "TLSv1.3 everywhere", dbVersion: "TLSv1.3", extVersion: "TLSv1.3"},
		{name: "deprecated TLSv1.2 everywhere", dbVersion: "TLSv1.2", extVersion: "TLSv1.2"},
		{
			name:      "deprecated TLSv1.2 for the external connection",
			dbVersion: "TLSv1.3", extVersion: "TLSv1.2",
		},
		{
			name: "database", dbVersion: "TLSv1.1", extVersion: "TLSv1.3",
			wantErr: "invalid minimal TLS version for the",
		},
		{
			name: "external connection", dbVersion: "TLSv1.3", extVersion: "TLSv1.1",
			wantErr: "external connection ext",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := fmt.Sprintf(cfgTemplate, tt.dbVersion, tt.extVersion)
			cfgFile := filepath.Join(t.TempDir(), "tablet.yaml")
			require.NoError(t, os.WriteFile(cfgFile, []byte(cfg), 0o644))
			oldTabletConfig := tabletConfig
			t.Cleanup(func() { tabletConfig = oldTabletConfig })
			tabletConfig = cfgFile

			logs := logtest.Capture(t, slog.LevelWarn)
			alias := &topodatapb.TabletAlias{Cell: "cell", Uid: 1}
			config, _, err := initConfig(alias, collations.MySQL8())
			if tt.wantErr == "" {
				require.NoError(t, err)
				require.Contains(t, config.ExternalConnections, "ext")
				// The database and the external connection each warn once
				// when they ask for the deprecated TLSv1.2.
				wantWarnings := 0
				for _, version := range []string{tt.dbVersion, tt.extVersion} {
					if version == "TLSv1.2" {
						wantWarnings++
					}
				}
				assert.Equal(t, wantWarnings,
					strings.Count(logs.String(), "minimal TLS version is deprecated"))
				return
			}
			require.ErrorContains(t, err, tt.wantErr)
			require.ErrorContains(t, err, "the minimum is TLSv1.3")
			if tt.extVersion == "TLSv1.3" {
				assert.NotContains(t, err.Error(), "external connection")
			}
			assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
		})
	}
}
