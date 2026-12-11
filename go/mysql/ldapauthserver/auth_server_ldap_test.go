/*
Copyright 2019 The Vitess Authors.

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

package ldapauthserver

import (
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	ldap "gopkg.in/ldap.v2"

	"vitess.io/vitess/go/vt/log/logtest"
	"vitess.io/vitess/go/vt/vterrors"

	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

type MockLdapClient struct{}

func (mlc *MockLdapClient) Connect(network string, config *ServerConfig) error { return nil }
func (mlc *MockLdapClient) Close()                                             {}
func (mlc *MockLdapClient) Bind(username, password string) error {
	if username != "testuser" || password != "testpass" {
		return fmt.Errorf("invalid credentials: %s, %s", username, password)
	}
	return nil
}

func (mlc *MockLdapClient) Search(searchRequest *ldap.SearchRequest) (*ldap.SearchResult, error) {
	return &ldap.SearchResult{}, nil
}

func TestValidateClearText(t *testing.T) {
	asl := &AuthServerLdap{
		Client:         &MockLdapClient{},
		User:           "testuser",
		Password:       "testpass",
		UserDnPattern:  "%s",
		RefreshSeconds: 1,
	}
	_, err := asl.validate("testuser", "testpass")
	require.NoError(t, err, "AuthServerLdap failed to validate valid credentials. Got: %v", err)

	_, err = asl.validate("invaliduser", "invalidpass")
	require.Error(t, err, "AuthServerLdap validated invalid credentials.")
}

// flakyLdapClient fails its first Connect and then behaves normally, so a test can drive
// update() through a failed refresh followed by a successful one.
type flakyLdapClient struct {
	connectAttempts int
}

func (c *flakyLdapClient) Connect(network string, config *ServerConfig) error {
	c.connectAttempts++
	if c.connectAttempts == 1 {
		return errors.New("simulated LDAP connect failure")
	}
	return nil
}

func (c *flakyLdapClient) Close() {}

func (c *flakyLdapClient) Bind(username, password string) error { return nil }

func (c *flakyLdapClient) Search(searchRequest *ldap.SearchRequest) (*ldap.SearchResult, error) {
	return &ldap.SearchResult{
		Entries: []*ldap.Entry{
			{Attributes: []*ldap.EntryAttribute{{Name: "cn", Values: []string{"refreshedgroup"}}}},
		},
	}, nil
}

// TestFailedRefreshDoesNotFreezeFutureUpdates checks that a refresh which fails on an LDAP
// error still clears the updating latch. Without that, every later update() short-circuits on
// the updating check and the user's cached groups stay frozen until the process restarts.
func TestFailedRefreshDoesNotFreezeFutureUpdates(t *testing.T) {
	client := &flakyLdapClient{}
	asl := &AuthServerLdap{
		Client:         client,
		User:           "testuser",
		Password:       "testpass",
		UserDnPattern:  "%s",
		RefreshSeconds: 1,
	}
	lud := &LdapUserData{asl: asl, groups: []string{"stalegroup"}, username: "testuser"}

	// The first refresh fails at Connect, so the cached groups are left untouched.
	logs := logtest.Capture(t, slog.LevelInfo)
	lud.update()
	require.Equal(t, []string{"stalegroup"}, lud.groups, "a failed refresh should not change cached groups")
	record := logs.Record(t, "Error updating LDAP user data")
	assert.Equal(t, "ERROR", record["level"])
	assert.Equal(t, "simulated LDAP connect failure", record["error"])
	assert.NotContains(t, logs.String(), asl.Password)

	// The failed refresh must not leave updating latched: the next refresh has to run and succeed.
	lud.update()
	require.Equal(t, []string{"refreshedgroup"}, lud.groups, "a refresh after an earlier failure must succeed; the updating latch was left set")
}

// TestClientImplConnectRejectsOldTLSVersion checks that a TLS version
// older than 1.2 is refused before the client dials the LDAP server, so
// that the refusal leaks no connection. Nothing listens on the address,
// so a dial would fail first, with a different error.
func TestClientImplConnectRejectsOldTLSVersion(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close())

	client := &ClientImpl{}
	err = client.Connect("tcp", &ServerConfig{LdapServer: addr, LdapTLSMinVersion: "TLSv1.1"})
	require.ErrorContains(t, err, "the minimum is TLSv1.3")
	require.Nil(t, client.Conn)
}

// TestLoadAuthServerLdapChecksTLSVersion checks that loading the LDAP
// config, which VTGate does at startup, refuses a minimal TLS version older
// than 1.2, accepts TLSv1.3 or no version, and accepts the deprecated
// TLSv1.2 with a warning. It also checks the floor of the TLS config that
// Connect upgrades its connections with: the deprecated TLSv1.2 lowers it.
func TestLoadAuthServerLdapChecksTLSVersion(t *testing.T) {
	tests := []struct {
		version        string
		wantErr        bool
		wantMinVersion uint16
	}{
		{version: "", wantMinVersion: tls.VersionTLS13},
		{version: "TLSv1.3", wantMinVersion: tls.VersionTLS13},
		{version: "TLSv1.2", wantMinVersion: tls.VersionTLS12},
		{version: "TLSv1.0", wantErr: true},
		{version: "TLSv1.1", wantErr: true},
	}
	for _, tt := range tests {
		t.Run("version="+tt.version, func(t *testing.T) {
			logs := logtest.Capture(t, slog.LevelWarn)
			config := fmt.Sprintf(`{"LdapServer": "ldap.example.com:389", "LdapTLSMinVersion": %q}`,
				tt.version)
			asl, err := loadAuthServerLdap("", config)
			if tt.wantErr {
				require.ErrorContains(t, err, "the minimum is TLSv1.3")
				assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
				assert.Nil(t, asl)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, "ldap.example.com:389", asl.LdapServer)
			assert.Equal(t, tt.version, asl.LdapTLSMinVersion)

			var warnings []string
			for _, record := range logs.Records(t) {
				if strings.Contains(record["msg"].(string), "minimal TLS version is deprecated") {
					warnings = append(warnings, record["setting"].(string))
				}
			}
			if tt.wantMinVersion == tls.VersionTLS12 {
				assert.Equal(t, []string{"LdapTLSMinVersion"}, warnings)
			} else {
				assert.Empty(t, warnings)
			}

			tlsConfig, err := ldapTLSConfig(&asl.ServerConfig)
			require.NoError(t, err)
			assert.Equal(t, tt.wantMinVersion, tlsConfig.MinVersion)
			assert.Equal(t, "ldap.example.com", tlsConfig.ServerName)
		})
	}
}
