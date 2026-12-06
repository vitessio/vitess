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
	"fmt"
	"regexp"
	"sync"
)

// peerClusterNamePattern restricts peer cluster names to safe identifiers that
// cannot collide with Vitess destination syntax, etcd paths, or SQL delimiters.
var peerClusterNamePattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,62}$`)

// KeyspaceRoute identifies the destination of a KeyspaceRoutingRule, either on
// the local cluster (ExternalCluster == "") or on a mounted peer cluster.
type KeyspaceRoute struct {
	// Keyspace is the target keyspace name on the destination cluster.
	Keyspace string

	// ExternalCluster is the peer cluster name, or empty for the local cluster.
	ExternalCluster string
}

// IsExternal reports whether the route targets a peer Vitess cluster.
func (r KeyspaceRoute) IsExternal() bool {
	return r.ExternalCluster != ""
}

// String formats the route for diagnostics and logs.
func (r KeyspaceRoute) String() string {
	if r.ExternalCluster == "" {
		return r.Keyspace
	}
	return r.ExternalCluster + "/" + r.Keyspace
}

// ValidatePeerClusterName validates that name is a safe peer cluster identifier.
func ValidatePeerClusterName(name string) error {
	if !peerClusterNamePattern.MatchString(name) {
		return fmt.Errorf("invalid peer cluster name %q: must match %s", name, peerClusterNamePattern.String())
	}
	return nil
}

// TopoCredentialProfile holds process-local authentication and mTLS settings
// for connecting to a peer topology server without storing secrets in etcd.
type TopoCredentialProfile struct {
	// Username is the optional topology auth username.
	Username string

	// Password is the optional topology auth password.
	Password string

	// CertPath is the optional client TLS certificate file path.
	CertPath string

	// KeyPath is the optional client TLS private key file path.
	KeyPath string

	// CaPath is the optional server CA certificate file path.
	CaPath string
}

// TopoCredentialProvider resolves a logical credential_name into process-local
// credentials and mTLS paths.
type TopoCredentialProvider func(credentialName string) (TopoCredentialProfile, error)

var (
	topoCredProviderMu sync.RWMutex
	topoCredProvider   TopoCredentialProvider
)

// RegisterTopoCredentialProvider registers the process-local provider used to
// resolve TopoConfig.CredentialName when opening external topology servers.
func RegisterTopoCredentialProvider(provider TopoCredentialProvider) {
	topoCredProviderMu.Lock()
	defer topoCredProviderMu.Unlock()
	topoCredProvider = provider
}

// LookupTopoCredentials resolves credentialName through the registered
// process-local provider.
func LookupTopoCredentials(credentialName string) (TopoCredentialProfile, error) {
	topoCredProviderMu.RLock()
	provider := topoCredProvider
	topoCredProviderMu.RUnlock()
	if provider == nil {
		return TopoCredentialProfile{}, fmt.Errorf("no topology credential provider registered for profile %q", credentialName)
	}
	return provider(credentialName)
}
