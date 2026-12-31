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

// Package dbconfigs provides the registration for command line options
// to collect db connection parameters. Once registered and collected,
// it provides variables and functions to build connection parameters
// for connecting to the database.
package dbconfigs

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"log/slog"
	"os"
	"time"

	"github.com/spf13/pflag"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/mysql/sqlmode"
	"vitess.io/vitess/go/vt/log"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/utils"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttls"
	"vitess.io/vitess/go/yaml2"
)

// config flags
const (
	App      = "app"
	AppDebug = "appdebug"
	// AllPrivs user should have more privileges than App (should include possibility to do
	// schema changes and write to internal Vitess tables), but it shouldn't have SUPER
	// privilege like Dba has.
	AllPrivs     = "allprivs"
	Dba          = "dba"
	Filtered     = "filtered"
	Repl         = "repl"
	ExternalRepl = "erepl"
	Clone        = "clone"
)

var (
	// GlobalDBConfigs contains the initial values of dbconfigs from flags.
	GlobalDBConfigs DBConfigs

	// All can be used to register all flags: RegisterFlags(All...)
	All = []string{App, AppDebug, AllPrivs, Dba, Filtered, Repl, ExternalRepl, Clone}
)

// DBConfigs stores all the data needed to build various connection
// parameters for the db. It stores credentials for app, appdebug,
// allprivs, dba, filtered and repl users.
// It contains other connection parameters like socket, charset, etc.
// It also stores the default db name, which it can combine with the
// rest of the data to build db-sepcific connection parameters.
//
// The legacy way of initializing is as follows:
// App must call RegisterFlags to request the types of connections
// it wants support for. This must be done before invoking flags.Parse.
// After flag parsing, app invokes the Init function, which will return
// a DBConfigs object.
// The app must store the DBConfigs object internally, and use it to
// build connection parameters as needed.
type DBConfigs struct {
	Socket                     string        `json:"socket,omitempty"`
	Host                       string        `json:"host,omitempty"`
	Port                       int           `json:"port,omitempty"`
	Charset                    string        `json:"charset,omitempty"`
	Flags                      uint64        `json:"flags,omitempty"`
	Flavor                     string        `json:"flavor,omitempty"`
	SslMode                    vttls.SslMode `json:"sslMode,omitempty"`
	SslCa                      string        `json:"sslCa,omitempty"`
	SslCaPath                  string        `json:"sslCaPath,omitempty"`
	SslCert                    string        `json:"sslCert,omitempty"`
	SslKey                     string        `json:"sslKey,omitempty"`
	TLSMinVersion              string        `json:"tlsMinVersion,omitempty"`
	ServerName                 string        `json:"serverName,omitempty"`
	ConnectTimeoutMilliseconds int           `json:"connectTimeoutMilliseconds,omitempty"`
	DBName                     string        `json:"dbName,omitempty"`
	EnableQueryInfo            bool          `json:"enableQueryInfo,omitempty"`

	App          UserConfig `json:"app"`
	Dba          UserConfig `json:"dba"`
	Filtered     UserConfig `json:"filtered"`
	Repl         UserConfig `json:"repl"`
	Appdebug     UserConfig `json:"appdebug"`
	Allprivs     UserConfig `json:"allprivs"`
	CloneUser    UserConfig `json:"clone"`
	externalRepl UserConfig

	appParams          mysql.ConnParams
	dbaParams          mysql.ConnParams
	filteredParams     mysql.ConnParams
	replParams         mysql.ConnParams
	appdebugParams     mysql.ConnParams
	allprivsParams     mysql.ConnParams
	cloneParams        mysql.ConnParams
	externalReplParams mysql.ConnParams
}

// UserConfig contains user-specific configs.
type UserConfig struct {
	User     string `json:"user,omitempty"`
	Password string `json:"password,omitempty"`
	UseSSL   bool   `json:"useSsl,omitempty"`
	UseTCP   bool   `json:"useTcp,omitempty"`
}

// RegisterFlags registers the base DBFlags, credentials flags, and the user
// specific ones for the specified system users for the requesting command.
// For instance, the vttablet command will register flags for all users
// as defined in the dbconfigs.All variable.
func RegisterFlags(userKeys ...string) {
	servenv.OnParse(func(fs *pflag.FlagSet) {
		registerBaseFlags(fs)
		for _, userKey := range userKeys {
			uc, cp := GlobalDBConfigs.getParams(userKey)
			registerPerUserFlags(fs, userKey, uc, cp)
		}
	})
}

func registerBaseFlags(fs *pflag.FlagSet) {
	utils.SetFlagStringVar(fs, &GlobalDBConfigs.Socket, "db-socket", "", "The unix socket to connect on. If this is specified, host and port will not be used.")
	utils.SetFlagStringVar(fs, &GlobalDBConfigs.Host, "db-host", "", "The host name for the tcp connection.")
	utils.SetFlagIntVar(fs, &GlobalDBConfigs.Port, "db-port", 0, "tcp port")
	utils.SetFlagStringVar(fs, &GlobalDBConfigs.Charset, "db-charset", "utf8mb4", "Character set/collation used for this tablet. Make sure to configure this to a charset/collation supported by the lowest MySQL version in your environment.")
	utils.SetFlagUint64Var(fs, &GlobalDBConfigs.Flags, "db-flags", 0, "Flag values as defined by MySQL.")
	utils.SetFlagStringVar(fs, &GlobalDBConfigs.Flavor, "db-flavor", "", "Flavor overrid. Valid value is FilePos.")
	utils.SetFlagVar(fs, &GlobalDBConfigs.SslMode, "db-ssl-mode", "SSL mode to connect with. One of disabled, preferred, required, verify_ca & verify_identity.")
	utils.SetFlagStringVar(fs, &GlobalDBConfigs.SslCa, "db-ssl-ca", "", "connection ssl ca")
	utils.SetFlagStringVar(fs, &GlobalDBConfigs.SslCaPath, "db-ssl-ca-path", "", "connection ssl ca path")
	utils.SetFlagStringVar(fs, &GlobalDBConfigs.SslCert, "db-ssl-cert", "", "connection ssl certificate")
	utils.SetFlagStringVar(fs, &GlobalDBConfigs.SslKey, "db-ssl-key", "", "connection ssl key")
	utils.SetFlagStringVar(fs, &GlobalDBConfigs.TLSMinVersion, "db-tls-min-version", "", "Configures the minimal TLS version negotiated when SSL is enabled. Defaults to TLSv1.3. Options: TLSv1.3, and TLSv1.2, which is deprecated and removed in v26.")
	utils.SetFlagStringVar(fs, &GlobalDBConfigs.ServerName, "db-server-name", "", "server name of the DB we are connecting to.")
	utils.SetFlagIntVar(fs, &GlobalDBConfigs.ConnectTimeoutMilliseconds, "db-connect-timeout-ms", 0, "connection timeout to mysqld in milliseconds (0 for no timeout)")
	utils.SetFlagBoolVar(fs, &GlobalDBConfigs.EnableQueryInfo, "db-conn-query-info", false, "enable parsing and processing of QUERY_OK info fields")
}

// The flags will change the global singleton
func registerPerUserFlags(fs *pflag.FlagSet, userKey string, uc *UserConfig, cp *mysql.ConnParams) {
	newUserFlag := "db-" + userKey + "-user"
	utils.SetFlagStringVar(fs, &uc.User, newUserFlag, "vt_"+userKey, "db "+userKey+" user userKey")
	// fs.StringVar(&uc.User, newUserFlag, "vt_"+userKey, "db "+userKey+" user userKey")

	newPasswordFlag := "db-" + userKey + "-password"
	utils.SetFlagStringVar(fs, &uc.Password, newPasswordFlag, "", "db "+userKey+" password")
	// fs.StringVar(&uc.Password, newPasswordFlag, "", "db "+userKey+" password")

	utils.SetFlagBoolVar(fs, &uc.UseSSL, "db-"+userKey+"-use-ssl", true, "Set this flag to false to make the "+userKey+" connection to not use ssl")
	// fs.BoolVar(&uc.UseSSL, "db_"+userKey+"_use_ssl", true, "Set this flag to false to make the "+userKey+" connection to not use ssl")
}

// Connector contains Connection Parameters for mysql connection
type Connector struct {
	connParams *mysql.ConnParams
}

// New initializes a ConnParams from mysql connection parameters
func New(mcp *mysql.ConnParams) Connector {
	return Connector{
		connParams: mcp,
	}
}

// Connect will invoke the mysql.connect method and return a connection
func (c *Connector) Connect(ctx context.Context) (*mysql.Conn, error) {
	params, err := c.MysqlParams()
	if err != nil {
		return nil, err
	}
	if params.ConnectTimeoutMs != 0 {
		// the connect timeout covers the session setup below as well as the dial
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(params.ConnectTimeoutMs)*time.Millisecond)
		defer cancel()
	}
	if _, ok := collations.MySQL8().ConnectionCharset(params.Charset); !ok {
		// Vitess parses and escapes SQL text byte by byte, which is not safe in
		// this character set. A tablet refuses one at startup, so only a direct
		// caller can ask for it.
		return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "unsupported connection character set (collation %d): use utf8mb4", params.Charset)
	}
	conn, err := mysql.Connect(ctx, params)
	if err != nil {
		return nil, err
	}
	// This is the choke point every Vitess-created MySQL connection goes through, so
	// the session setup runs here: MySQL lexes each statement under the session
	// sql_mode, and Vitess-formatted SQL must always be lexed under the default
	// rules it was serialized with. Strip the lexer modes from the session's
	// current value, preserving its runtime modes — including any the server's own
	// connection initialization applied (see sqlmode.NeutralizeSessionQuery). That
	// initialization can also change the character set, which Vitess can only parse
	// and escape safely in the one the connection negotiated, so the same statement
	// restores it (see sqlmode.SessionSetupQuery).
	//
	// The setup stays bounded by the context like the dial and handshake are: a
	// backend that stalls after the handshake must not hang the caller. Closing the
	// connection when the context ends fails the pending exchange right away.
	collation := params.Charset
	if collation == collations.Unknown {
		// The connection asked for no character set, so its session uses the
		// server's default, which the server announced in its handshake and its
		// connection initialization can still change: judge and restore that one.
		collation = conn.CharacterSet
		if _, ok := collations.MySQL8().ConnectionCharset(collation); !ok {
			conn.Close()
			return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "unsupported connection character set (collation %d), the server's default: use utf8mb4", collation)
		}
	}
	stop := context.AfterFunc(ctx, conn.Close)
	_, err = conn.ExecuteFetch(sessionSetupQuery(collation, true), 0, false)
	if sqlErr, ok := sqlerror.NewSQLErrorFromError(err).(*sqlerror.SQLError); ok && sqlErr.Number() == sqlerror.ERUnknownCollation {
		// The collation comes from the MySQL 8 collation table, and the server may
		// not have it: MySQL 5.7 and MariaDB lack utf8mb4_0900_ai_ci, for one. Such a
		// server ignored the collation at the handshake and used its own default
		// character set, so restore the character set alone, with its default
		// collation on that server.
		_, err = conn.ExecuteFetch(sessionSetupQuery(collation, false), 0, false)
	}
	if !stop() {
		// the context ended and the connection is closed, whatever the query
		// returned; report the context error like mysql.Connect does for the dial
		return nil, ctx.Err()
	}
	if err != nil {
		conn.Close()
		return nil, vterrors.Wrapf(err, "failed to set up the connection's session")
	}
	return conn, nil
}

// sessionSetupQuery returns the statement that sets up a new connection's session for
// the collation it negotiated, naming the collation only when withCollation is set, or
// only neutralizes its sql_mode when it negotiated none and so uses the server's
// default.
func sessionSetupQuery(collation collations.ID, withCollation bool) string {
	if collation == collations.Unknown {
		return sqlmode.NeutralizeSessionQuery
	}
	env := collations.MySQL8()
	// Connect has refused a collation whose character set is not safe.
	charset, _ := env.ConnectionCharset(collation)
	var name string
	if withCollation {
		// A collation that Vitess does not implement has no name here, and its
		// character set is restored alone, with its default collation.
		name = env.LookupName(collation)
	}
	return sqlmode.SessionSetupQuery(charset, name)
}

// MysqlParams returns the connections params
func (c Connector) MysqlParams() (*mysql.ConnParams, error) {
	if c.connParams == nil {
		// This is only possible during tests.
		return nil, vterrors.New(vtrpcpb.Code_INVALID_ARGUMENT, "parameters are empty")
	}
	params, err := withCredentials(c.connParams)
	if err != nil {
		return nil, err
	}
	return params, nil
}

// DBName gets the dbname from mysql.ConnParams
func (c Connector) DBName() string {
	return c.connParams.DbName
}

// Host gets the host from mysql.ConnParams
func (c Connector) Host() string {
	return c.connParams.Host
}

// AppWithDB returns connection parameters for app with dbname set.
func (dbcfgs *DBConfigs) AppWithDB() Connector {
	return dbcfgs.makeParams(&dbcfgs.appParams, true)
}

// AppDebugWithDB returns connection parameters for appdebug with dbname set.
func (dbcfgs *DBConfigs) AppDebugWithDB() Connector {
	return dbcfgs.makeParams(&dbcfgs.appdebugParams, true)
}

// AllPrivsConnector returns connection parameters for allprivs with no dbname set.
func (dbcfgs *DBConfigs) AllPrivsConnector() Connector {
	return dbcfgs.makeParams(&dbcfgs.allprivsParams, false)
}

// AllPrivsWithDB returns connection parameters for allprivs with dbname set.
func (dbcfgs *DBConfigs) AllPrivsWithDB() Connector {
	return dbcfgs.makeParams(&dbcfgs.allprivsParams, true)
}

// DbaConnector returns connection parameters for dba with no dbname set.
func (dbcfgs *DBConfigs) DbaConnector() Connector {
	return dbcfgs.makeParams(&dbcfgs.dbaParams, false)
}

// DbaWithDB returns connection parameters for appdebug with dbname set.
func (dbcfgs *DBConfigs) DbaWithDB() Connector {
	return dbcfgs.makeParams(&dbcfgs.dbaParams, true)
}

// FilteredWithDB returns connection parameters for filtered with dbname set.
func (dbcfgs *DBConfigs) FilteredWithDB() Connector {
	return dbcfgs.makeParams(&dbcfgs.filteredParams, true)
}

// ReplConnector returns connection parameters for repl with no dbname set.
func (dbcfgs *DBConfigs) ReplConnector() Connector {
	return dbcfgs.makeParams(&dbcfgs.replParams, false)
}

// ExternalRepl returns connection parameters for repl with no dbname set.
func (dbcfgs *DBConfigs) ExternalRepl() Connector {
	return dbcfgs.makeParams(&dbcfgs.externalReplParams, true)
}

// ExternalReplWithDB returns connection parameters for repl with dbname set.
func (dbcfgs *DBConfigs) ExternalReplWithDB() Connector {
	params := dbcfgs.makeParams(&dbcfgs.externalReplParams, true)
	return params
}

// CloneConnector returns connection parameters for clone with no dbname set.
func (dbcfgs *DBConfigs) CloneConnector() Connector {
	return dbcfgs.makeParams(&dbcfgs.cloneParams, false)
}

// AppWithDB returns connection parameters for app with dbname set.
func (dbcfgs *DBConfigs) makeParams(cp *mysql.ConnParams, withDB bool) Connector {
	result := *cp
	if withDB {
		result.DbName = dbcfgs.DBName
	}
	return Connector{
		connParams: &result,
	}
}

// IsZero returns true if DBConfigs was uninitialized.
func (dbcfgs *DBConfigs) IsZero() bool {
	return *dbcfgs == DBConfigs{}
}

// HasGlobalSettings returns true if DBConfigs contains values
// for global configs.
func (dbcfgs *DBConfigs) HasGlobalSettings() bool {
	return dbcfgs.Host != "" || dbcfgs.Socket != ""
}

func (dbcfgs *DBConfigs) String() string {
	out, err := yaml2.Marshal(dbcfgs.Redacted())
	if err != nil {
		return err.Error()
	}
	return string(out)
}

// MarshalJSON marshals after redacting passwords.
func (dbcfgs *DBConfigs) MarshalJSON() ([]byte, error) {
	type nonCustom DBConfigs
	return json.Marshal((*nonCustom)(dbcfgs.Redacted()))
}

// Redacted redacts passwords from DBConfigs.
func (dbcfgs *DBConfigs) Redacted() *DBConfigs {
	dbcfgs = dbcfgs.Clone()
	dbcfgs.App.Password = "****"
	dbcfgs.Dba.Password = "****"
	dbcfgs.Filtered.Password = "****"
	dbcfgs.Repl.Password = "****"
	dbcfgs.Appdebug.Password = "****"
	dbcfgs.Allprivs.Password = "****"
	dbcfgs.CloneUser.Password = "****"
	return dbcfgs
}

// Clone returns a clone of the DBConfig.
func (dbcfgs *DBConfigs) Clone() *DBConfigs {
	result := *dbcfgs
	return &result
}

// replicationTLSMinVersionWarning is logged when the repl user uses TLS
// with the deprecated TLSv1.2, because the setting doesn't change the TLS
// version that Vitess asks the replica's mysqld for.
const replicationTLSMinVersionWarning = "The deprecated TLSv1.2 minimal TLS version " +
	"doesn't apply to MySQL replication: Vitess configures replication over TLS with " +
	"SOURCE_TLS_VERSION = 'TLSv1.3' (MASTER_TLS_VERSION before MySQL 8.0.26), so " +
	"replication fails when the source's or the replica's mysqld lacks TLS 1.3. " +
	"MariaDB replication has no such setting."

// InitWithSocket will initialize all the necessary connection parameters.
// Precedence is as follows: if UserConfig settings are set,
// they supersede all other settings.
// The next priority is with per-user connection
// parameters. This is only for legacy support.
// If no per-user parameters are supplied, then the defaultSocketFile
// is used to initialize the per-user conn params.
// It returns an error when a user's connections use TLS and the
// configured minimal TLS version is not allowed, and logs a deprecation
// warning when they use TLS with the deprecated TLSv1.2.
func (dbcfgs *DBConfigs) InitWithSocket(
	defaultSocketFile string, collationEnv *collations.Environment,
) error {
	tlsDeprecated := false
	replicationTLSDeprecated := false
	for _, userKey := range All {
		uc, cp := dbcfgs.getParams(userKey)
		// TODO @rafael: For ExternalRepl we need to respect the provided host / port
		// At the moment this is an snowflake user connection type that it used by
		// vreplication to connect to external mysql hosts that are not part of a vitess
		// cluster. In the future we need to refactor all dbconfig to support custom users
		// in a more flexible way.
		if dbcfgs.HasGlobalSettings() && userKey != ExternalRepl {
			cp.Host = dbcfgs.Host
			cp.Port = dbcfgs.Port
			if !uc.UseTCP {
				cp.UnixSocket = dbcfgs.Socket
			}
		} else if cp.UnixSocket == "" && cp.Host == "" {
			cp.UnixSocket = defaultSocketFile
		}

		// If the connection params has a charset defined, it will not be overridden by the
		// global configuration.
		if dbcfgs.Charset != "" && cp.Charset == collations.Unknown {
			ch, err := collationEnv.ParseConnectionCharset(dbcfgs.Charset)
			if err != nil {
				log.Warn("Error parsing charset", slog.String("charset", dbcfgs.Charset), slog.Any("error", err))
				ch = collationEnv.DefaultConnectionCharset()
			}
			cp.Charset = ch
		}

		if dbcfgs.Flags != 0 {
			cp.Flags = dbcfgs.Flags
		}
		if userKey != ExternalRepl {
			cp.Flavor = dbcfgs.Flavor
		}
		cp.ConnectTimeoutMs = uint64(dbcfgs.ConnectTimeoutMilliseconds)
		cp.EnableQueryInfo = dbcfgs.EnableQueryInfo

		cp.Uname = uc.User
		cp.Pass = uc.Password
		if uc.UseSSL {
			cp.SslMode = dbcfgs.SslMode
			cp.SslCa = dbcfgs.SslCa
			cp.SslCaPath = dbcfgs.SslCaPath
			cp.SslCert = dbcfgs.SslCert
			cp.SslKey = dbcfgs.SslKey
			cp.ServerName = dbcfgs.ServerName
		}
		// The legacy CapabilityClientSSL flag enables TLS without UseSSL,
		// so the minimal TLS version applies to every user: it only takes
		// effect when the connection uses TLS.
		cp.TLSMinVersion = dbcfgs.TLSMinVersion
		// A connection checks the minimal TLS version only when it starts
		// its TLS handshake. Check it here too, so that a process whose
		// connections can't succeed fails at startup instead. A user with
		// no host, socket or port, such as erepl when only the global
		// socket is set, has no connection to check. Without a host or a
		// socket, a port still reaches localhost over TCP.
		hasAddress := cp.Host != "" || cp.UnixSocket != "" || cp.Port != 0
		if hasAddress && cp.SslEnabled() {
			tlsMinVersion, err := vttls.TLSVersionToNumber(cp.TLSMinVersion)
			if err != nil {
				return vterrors.Wrapf(err, "invalid minimal TLS version for the %s user", userKey)
			}
			if tlsMinVersion < tls.VersionTLS13 {
				tlsDeprecated = true
				// The repl user's params decide whether replication uses
				// TLS, but mysqld negotiates it with the SOURCE_TLS_VERSION
				// that Vitess sets.
				if userKey == Repl {
					replicationTLSDeprecated = true
				}
			}
		}
	}
	// The users share one setting, so it is named once.
	if tlsDeprecated {
		vttls.WarnDeprecatedTLSMinVersion("--db-tls-min-version or tlsMinVersion")
	}
	if replicationTLSDeprecated {
		log.Warn(replicationTLSMinVersionWarning)
	}

	log.Info("DBConfigs", slog.String("db_configs", dbcfgs.String()))
	return nil
}

func (dbcfgs *DBConfigs) getParams(userKey string) (*UserConfig, *mysql.ConnParams) {
	var uc *UserConfig
	var cp *mysql.ConnParams
	switch userKey {
	case App:
		uc = &dbcfgs.App
		cp = &dbcfgs.appParams
	case AppDebug:
		uc = &dbcfgs.Appdebug
		cp = &dbcfgs.appdebugParams
	case AllPrivs:
		uc = &dbcfgs.Allprivs
		cp = &dbcfgs.allprivsParams
	case Dba:
		uc = &dbcfgs.Dba
		cp = &dbcfgs.dbaParams
	case Filtered:
		uc = &dbcfgs.Filtered
		cp = &dbcfgs.filteredParams
	case Repl:
		uc = &dbcfgs.Repl
		cp = &dbcfgs.replParams
	case ExternalRepl:
		uc = &dbcfgs.externalRepl
		cp = &dbcfgs.externalReplParams
	case Clone:
		uc = &dbcfgs.CloneUser
		cp = &dbcfgs.cloneParams
	default:
		log.Error("Invalid db user key requested", slog.String("db_user_key", userKey))
		os.Exit(1)
	}
	return uc, cp
}

// SetDbParams sets the dba and app params
func (dbcfgs *DBConfigs) SetDbParams(dbaParams, appParams, filteredParams mysql.ConnParams) {
	dbcfgs.dbaParams = dbaParams
	dbcfgs.appParams = appParams
	dbcfgs.filteredParams = filteredParams
}

// NewTestDBConfigs returns a DBConfigs meant for testing.
func NewTestDBConfigs(genParams, appDebugParams mysql.ConnParams, dbname string) *DBConfigs {
	return &DBConfigs{
		appParams:          genParams,
		appdebugParams:     appDebugParams,
		allprivsParams:     genParams,
		dbaParams:          genParams,
		filteredParams:     genParams,
		replParams:         genParams,
		cloneParams:        genParams,
		externalReplParams: genParams,
		DBName:             dbname,
		Charset:            "",
	}
}
