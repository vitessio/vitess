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

package etcd2topo

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/tlstest"
	"vitess.io/vitess/go/vt/topo"
)

func TestNewTLSConfigSupportsCAOnlyAndRejectsHalfMTLS(t *testing.T) {
	dir := t.TempDir()
	tlstest.CreateCA(dir)
	caPath := filepath.Join(dir, "ca-cert.pem")
	_, err := os.Stat(caPath)
	require.NoError(t, err)

	// No TLS paths -> nil config.
	cfg, err := newTLSConfig("", "", "")
	require.NoError(t, err)
	assert.Nil(t, cfg)

	// CA-only TLS (server verification + basic auth) must construct TLS config.
	cfg, err = newTLSConfig("", "", caPath)
	require.NoError(t, err)
	require.NotNil(t, cfg)
	assert.NotNil(t, cfg.RootCAs)
	assert.Empty(t, cfg.Certificates)

	// Half-specified client cert without key must fail instead of downgrading.
	_, err = newTLSConfig(caPath, "", "")
	require.Error(t, err)
	_, err = newTLSConfig("", caPath, "")
	require.Error(t, err)

	// WithCredentialProfile must mark customProfile so local global flags never leak.
	f := Factory{}.WithCredentialProfile(topo.TopoCredentialProfile{
		Username: "peer_user",
		Password: "secret",
		CaPath:   caPath,
	}).(Factory)
	assert.True(t, f.customProfile)
	assert.Empty(t, f.certPath)
	assert.Empty(t, f.keyPath)
	assert.Equal(t, caPath, f.caPath)
}
