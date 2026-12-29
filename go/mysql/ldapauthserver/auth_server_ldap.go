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
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"gopkg.in/ldap.v2"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/netutil"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttls"

	querypb "vitess.io/vitess/go/vt/proto/query"
)

// AuthServerLdap implements AuthServer with an LDAP backend
type AuthServerLdap struct {
	Client
	ServerConfig
	User           string
	Password       string
	GroupQuery     string
	UserDnPattern  string
	RefreshSeconds int64
	methods        []mysql.AuthMethod
}

// Init is public so it can be called from plugin_auth_ldap.go (go/cmd/vtgate)
func Init(ldapAuthConfigFile, ldapAuthConfigString, ldapAuthMethod string) {
	if ldapAuthConfigFile == "" && ldapAuthConfigString == "" {
		log.Info("Not configuring AuthServerLdap because mysql_ldap_auth_config_file and mysql_ldap_auth_config_string are empty")
		return
	}
	if ldapAuthConfigFile != "" && ldapAuthConfigString != "" {
		log.Info("Both mysql_ldap_auth_config_file and mysql_ldap_auth_config_string are non-empty, can only use one.")
		return
	}

	if ldapAuthMethod != string(mysql.MysqlClearPassword) && ldapAuthMethod != string(mysql.MysqlDialog) {
		log.Error("Invalid mysql_ldap_auth_method value: only support mysql_clear_password or dialog")
		os.Exit(1)
	}
	ldapAuthServer, err := loadAuthServerLdap(ldapAuthConfigFile, ldapAuthConfigString)
	if err != nil {
		log.Error("Failed to load the AuthServerLdap config", slog.Any("error", err))
		os.Exit(1)
	}

	var authMethod mysql.AuthMethod
	switch mysql.AuthMethodDescription(ldapAuthMethod) {
	case mysql.MysqlClearPassword:
		authMethod = mysql.NewMysqlClearAuthMethod(ldapAuthServer, ldapAuthServer)
	case mysql.MysqlDialog:
		authMethod = mysql.NewMysqlDialogAuthMethod(ldapAuthServer, ldapAuthServer, "")
	default:
		log.Error("Invalid mysql_ldap_auth_method value: only support mysql_clear_password or dialog")
		os.Exit(1)
	}

	ldapAuthServer.methods = []mysql.AuthMethod{authMethod}
	mysql.RegisterAuthServer("ldap", ldapAuthServer)
}

// loadAuthServerLdap reads the AuthServerLdap config from configFile, or
// from configString when configFile is empty, and checks its minimal TLS
// version, so that VTGate fails at startup rather than at each login, and
// warns there about the deprecated TLSv1.2.
func loadAuthServerLdap(configFile, configString string) (*AuthServerLdap, error) {
	ldapAuthServer := &AuthServerLdap{
		Client:       &ClientImpl{},
		ServerConfig: ServerConfig{},
	}

	data := []byte(configString)
	if configFile != "" {
		var err error
		data, err = os.ReadFile(configFile)
		if err != nil {
			return nil, vterrors.Wrapf(err, "failed to read mysql_ldap_auth_config_file")
		}
	}
	if err := json.Unmarshal(data, ldapAuthServer); err != nil {
		return nil, vterrors.Wrapf(err, "error parsing AuthServerLdap config")
	}
	tlsMinVersion, err := vttls.TLSVersionToNumber(ldapAuthServer.LdapTLSMinVersion)
	if err != nil {
		return nil, vterrors.Wrapf(err, "invalid LdapTLSMinVersion in AuthServerLdap config")
	}
	if tlsMinVersion < tls.VersionTLS13 {
		vttls.WarnDeprecatedTLSMinVersion("LdapTLSMinVersion")
	}
	return ldapAuthServer, nil
}

// AuthMethods returns the list of registered auth methods
// implemented by this auth server.
func (asl *AuthServerLdap) AuthMethods() []mysql.AuthMethod {
	return asl.methods
}

// DefaultAuthMethodDescription returns MysqlNativePassword as the default
// authentication method for the auth server implementation.
func (asl *AuthServerLdap) DefaultAuthMethodDescription() mysql.AuthMethodDescription {
	return mysql.MysqlNativePassword
}

// HandleUser is part of the Validator interface. We
// handle any user here since we don't check up front.
func (asl *AuthServerLdap) HandleUser(user string) bool {
	return true
}

// UserEntryWithPassword is part of the PlaintextStorage interface
// and called after the password is sent by the client.
func (asl *AuthServerLdap) UserEntryWithPassword(conn *mysql.Conn, user string, password string, remoteAddr net.Addr) (mysql.Getter, error) {
	return asl.validate(user, password)
}

func (asl *AuthServerLdap) validate(username, password string) (mysql.Getter, error) {
	if err := asl.Connect("tcp", &asl.ServerConfig); err != nil {
		return nil, err
	}
	defer asl.Close()
	if err := asl.Bind(fmt.Sprintf(asl.UserDnPattern, username), password); err != nil {
		return nil, err
	}
	groups, err := asl.getGroups(username)
	if err != nil {
		return nil, err
	}
	return &LdapUserData{asl: asl, groups: groups, username: username, lastUpdated: time.Now()}, nil
}

// this needs to be passed an already connected client...should check for this
func (asl *AuthServerLdap) getGroups(username string) ([]string, error) {
	err := asl.Bind(asl.User, asl.Password)
	if err != nil {
		return nil, err
	}
	req := ldap.NewSearchRequest(
		asl.GroupQuery,
		ldap.ScopeWholeSubtree, ldap.NeverDerefAliases, 0, 0, false,
		fmt.Sprintf("(memberUid=%s)", username),
		[]string{"cn"},
		nil,
	)
	res, err := asl.Search(req)
	if err != nil {
		return nil, err
	}
	var groups []string
	for _, entry := range res.Entries {
		for _, attr := range entry.Attributes {
			groups = append(groups, attr.Values[0])
		}
	}
	return groups, nil
}

// LdapUserData holds username and LDAP groups as well as enough data to
// intelligently update itself.
type LdapUserData struct {
	asl         *AuthServerLdap
	groups      []string
	username    string
	lastUpdated time.Time
	updating    atomic.Bool
	sync.Mutex
}

func (lud *LdapUserData) update() {
	// Only one refresh runs at a time. CompareAndSwap claims the latch and the deferred Store
	// releases it on every return path, so a refresh that fails on an LDAP connect, bind, or
	// search error can't leave the latch stuck and freeze this user's cached groups until the
	// process restarts.
	if !lud.updating.CompareAndSwap(false, true) {
		return
	}
	defer lud.updating.Store(false)
	err := lud.asl.Connect("tcp", &lud.asl.ServerConfig)
	if err != nil {
		log.Error("Error updating LDAP user data", slog.Any("error", err))
		return
	}
	defer lud.asl.Close() // after the error check
	groups, err := lud.asl.getGroups(lud.username)
	if err != nil {
		log.Error("Error updating LDAP user data", slog.Any("error", err))
		return
	}
	lud.Lock()
	lud.groups = groups
	lud.lastUpdated = time.Now()
	lud.Unlock()
}

// Get returns wrapped username and LDAP groups and possibly updates the cache
func (lud *LdapUserData) Get() *querypb.VTGateCallerID {
	if int64(time.Since(lud.lastUpdated).Seconds()) > lud.asl.RefreshSeconds {
		go lud.update()
	}
	return &querypb.VTGateCallerID{Username: lud.username, Groups: lud.groups}
}

// ServerConfig holds the config for and LDAP server
// * include port in ldapServer, "ldap.example.com:386"
type ServerConfig struct {
	LdapServer        string
	LdapCert          string
	LdapKey           string
	LdapCA            string
	LdapCRL           string
	LdapTLSMinVersion string
}

// Client provides an interface we can mock
type Client interface {
	Connect(network string, config *ServerConfig) error
	Close()
	Bind(string, string) error
	Search(*ldap.SearchRequest) (*ldap.SearchResult, error)
}

// ClientImpl is the real implementation of LdapClient
type ClientImpl struct {
	*ldap.Conn
}

// Connect calls ldap.Dial and then upgrades the connection to TLS
// This must be called before any other methods
func (lci *ClientImpl) Connect(network string, config *ServerConfig) error {
	// Build the TLS config before dialing, so that a refusal leaves no
	// connection behind.
	tlsConfig, err := ldapTLSConfig(config)
	if err != nil {
		return err
	}
	conn, err := ldap.Dial(network, config.LdapServer)
	if err != nil {
		return err
	}
	lci.Conn = conn
	// Reconnect with TLS ... why don't we simply DialTLS directly?
	err = conn.StartTLS(tlsConfig)
	if err != nil {
		return err
	}
	return nil
}

// ldapTLSConfig returns the TLS config that Connect upgrades its
// connection with. The deprecated LdapTLSMinVersion TLSv1.2 lowers its
// floor for servers without TLS 1.3; one that has it still negotiates
// TLS 1.3.
func ldapTLSConfig(config *ServerConfig) (*tls.Config, error) {
	tlsMinVersion, err := vttls.TLSVersionToNumber(config.LdapTLSMinVersion)
	if err != nil {
		return nil, err
	}
	serverName, _, err := netutil.SplitHostPort(config.LdapServer)
	if err != nil {
		return nil, err
	}
	tlsConfig, err := vttls.ClientConfig(vttls.VerifyIdentity, config.LdapCert,
		config.LdapKey, config.LdapCA, config.LdapCRL, serverName)
	if err != nil {
		return nil, err
	}
	tlsConfig.MinVersion = tlsMinVersion
	return tlsConfig, nil
}
