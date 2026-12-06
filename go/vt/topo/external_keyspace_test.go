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

package topo

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestKeyspaceRouteAndPeerNameValidation(t *testing.T) {
	local := KeyspaceRoute{Keyspace: "commerce"}
	assert.False(t, local.IsExternal())
	assert.Equal(t, "commerce", local.String())

	ext := KeyspaceRoute{ExternalCluster: "cluster_b", Keyspace: "commerce"}
	assert.True(t, ext.IsExternal())
	assert.Equal(t, "cluster_b/commerce", ext.String())

	require.NoError(t, ValidatePeerClusterName("cluster_b"))
	require.NoError(t, ValidatePeerClusterName("fed-us-east-1"))
	require.Error(t, ValidatePeerClusterName(""))
	require.Error(t, ValidatePeerClusterName("bad:name"))
	require.Error(t, ValidatePeerClusterName("bad/name"))
	require.Error(t, ValidatePeerClusterName("../escape"))
}

func TestTopoCredentialProvider(t *testing.T) {
	t.Cleanup(func() { RegisterTopoCredentialProvider(nil) })

	RegisterTopoCredentialProvider(nil)
	_, err := LookupTopoCredentials("fed-etcd")
	require.Error(t, err)

	RegisterTopoCredentialProvider(func(name string) (TopoCredentialProfile, error) {
		return TopoCredentialProfile{Username: "u-" + name, Password: "p"}, nil
	})
	creds, err := LookupTopoCredentials("fed-etcd")
	require.NoError(t, err)
	assert.Equal(t, "u-fed-etcd", creds.Username)
	assert.Equal(t, "p", creds.Password)
}
