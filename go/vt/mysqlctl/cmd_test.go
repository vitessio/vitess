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

package mysqlctl

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/vt/dbconfigs"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttls"

	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

// TestMysqldAndMycnfRejectOldTLSVersion checks that CreateMysqldAndMycnf
// and OpenMysqldAndMycnf, which mysqlctl, mysqlctld, vtbackup and vtcombo
// call at startup, fail when the database connection settings use TLS with
// a minimal TLS version older than 1.2.
func TestMysqldAndMycnfRejectOldTLSVersion(t *testing.T) {
	const (
		tabletUID = uint32(11113)
		mysqlPort = 6804
	)
	t.Setenv("VTDATAROOT", t.TempDir())

	// OpenMysqldAndMycnf reads an existing my.cnf, so write one.
	cnf := NewMycnf(tabletUID, mysqlPort)
	template, err := os.ReadFile("../../../config/mycnf/default.cnf")
	require.NoError(t, err)
	content, err := cnf.makeMycnf("[mysqld]\n" + string(template))
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Dir(cnf.Path), 0o755))
	require.NoError(t, os.WriteFile(cnf.Path, []byte(content), 0o644))

	oldDBConfigs := dbconfigs.GlobalDBConfigs
	t.Cleanup(func() { dbconfigs.GlobalDBConfigs = oldDBConfigs })
	dbconfigs.GlobalDBConfigs.SslMode = vttls.Required
	dbconfigs.GlobalDBConfigs.TLSMinVersion = "TLSv1.1"
	dbconfigs.GlobalDBConfigs.Dba.UseSSL = true

	_, _, err = CreateMysqldAndMycnf(tabletUID, "", mysqlPort, collations.MySQL8())
	require.ErrorContains(t, err, "the minimum is TLSv1.3")
	assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))

	_, _, err = OpenMysqldAndMycnf(tabletUID, collations.MySQL8())
	require.ErrorContains(t, err, "the minimum is TLSv1.3")
	assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
}
