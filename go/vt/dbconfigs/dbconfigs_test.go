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

package dbconfigs

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/mysql/fakesqldb"
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/mysql/sqlmode"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/log/logtest"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttls"
	"vitess.io/vitess/go/yaml2"

	querypb "vitess.io/vitess/go/vt/proto/query"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

func TestInit(t *testing.T) {
	dbConfigs := DBConfigs{
		appParams: mysql.ConnParams{UnixSocket: "socket"},
		dbaParams: mysql.ConnParams{Host: "host"},
		Charset:   "utf8",
	}
	require.NoError(t, dbConfigs.InitWithSocket("default", collations.MySQL8()))
	assert.Equal(t, mysql.ConnParams{UnixSocket: "socket", Charset: collations.CollationUtf8mb3ID}, dbConfigs.appParams)
	assert.Equal(t, mysql.ConnParams{Host: "host", Charset: collations.CollationUtf8mb3ID}, dbConfigs.dbaParams)
	assert.Equal(t, mysql.ConnParams{UnixSocket: "default", Charset: collations.CollationUtf8mb3ID}, dbConfigs.appdebugParams)

	dbConfigs = DBConfigs{
		Host:                       "a",
		Port:                       1,
		Socket:                     "b",
		Charset:                    "utf8mb4",
		Flags:                      2,
		Flavor:                     "flavor",
		SslCa:                      "d",
		SslCaPath:                  "e",
		SslCert:                    "f",
		SslKey:                     "g",
		ConnectTimeoutMilliseconds: 250,
		App: UserConfig{
			User:     "app",
			Password: "apppass",
		},
		Appdebug: UserConfig{
			UseSSL: true,
		},
		Dba: UserConfig{
			User:     "dba",
			Password: "dbapass",
			UseSSL:   true,
		},
		appParams: mysql.ConnParams{
			UnixSocket: "socket",
		},
		dbaParams: mysql.ConnParams{
			Host: "host",
		},
	}
	logs := logtest.Capture(t, slog.LevelInfo)
	require.NoError(t, dbConfigs.InitWithSocket("default", collations.MySQL8()))

	record := logs.Record(t, "DBConfigs")
	assert.Equal(t, "INFO", record["level"])
	assert.Contains(t, record["db_configs"], "user: app\n")
	assert.Contains(t, record["db_configs"], "password: '****'\n")
	assert.NotContains(t, logs.String(), "apppass")
	assert.NotContains(t, logs.String(), "dbapass")

	want := mysql.ConnParams{
		Host:             "a",
		Port:             1,
		Uname:            "app",
		Pass:             "apppass",
		UnixSocket:       "b",
		Charset:          collations.CollationUtf8mb4ID,
		Flags:            2,
		Flavor:           "flavor",
		ConnectTimeoutMs: 250,
	}
	assert.Equal(t, want, dbConfigs.appParams)

	want = mysql.ConnParams{
		Host:             "a",
		Port:             1,
		UnixSocket:       "b",
		Charset:          collations.CollationUtf8mb4ID,
		Flags:            2,
		Flavor:           "flavor",
		SslCa:            "d",
		SslCaPath:        "e",
		SslCert:          "f",
		SslKey:           "g",
		ConnectTimeoutMs: 250,
	}
	assert.Equal(t, want, dbConfigs.appdebugParams)
	want = mysql.ConnParams{
		Host:             "a",
		Port:             1,
		Uname:            "dba",
		Pass:             "dbapass",
		UnixSocket:       "b",
		Charset:          collations.CollationUtf8mb4ID,
		Flags:            2,
		Flavor:           "flavor",
		SslCa:            "d",
		SslCaPath:        "e",
		SslCert:          "f",
		SslKey:           "g",
		ConnectTimeoutMs: 250,
	}
	assert.Equal(t, want, dbConfigs.dbaParams)

	// Test that baseConfig does not override Charset and Flag if they're
	// not specified.
	dbConfigs = DBConfigs{
		Host:      "a",
		Port:      1,
		Socket:    "b",
		SslCa:     "d",
		SslCaPath: "e",
		SslCert:   "f",
		SslKey:    "g",
		Charset:   "utf8",
		App: UserConfig{
			User:     "app",
			Password: "apppass",
		},
		Appdebug: UserConfig{
			UseSSL: true,
		},
		Dba: UserConfig{
			User:     "dba",
			Password: "dbapass",
			UseSSL:   true,
		},
		appParams: mysql.ConnParams{
			UnixSocket: "socket",
			Charset:    collations.CollationUtf8mb4ID,
		},
		dbaParams: mysql.ConnParams{
			Host:  "host",
			Flags: 2,
		},
	}
	require.NoError(t, dbConfigs.InitWithSocket("default", collations.MySQL8()))
	want = mysql.ConnParams{
		Host:       "a",
		Port:       1,
		Uname:      "app",
		Pass:       "apppass",
		UnixSocket: "b",
		Charset:    collations.CollationUtf8mb4ID,
	}
	assert.Equal(t, want, dbConfigs.appParams)
	want = mysql.ConnParams{
		Host:       "a",
		Port:       1,
		UnixSocket: "b",
		SslCa:      "d",
		SslCaPath:  "e",
		SslCert:    "f",
		SslKey:     "g",
		Charset:    collations.CollationUtf8mb3ID,
	}
	assert.Equal(t, want, dbConfigs.appdebugParams)
	want = mysql.ConnParams{
		Host:       "a",
		Port:       1,
		Uname:      "dba",
		Pass:       "dbapass",
		UnixSocket: "b",
		Flags:      2,
		SslCa:      "d",
		SslCaPath:  "e",
		SslCert:    "f",
		SslKey:     "g",
		Charset:    collations.CollationUtf8mb3ID,
	}
	assert.Equal(t, want, dbConfigs.dbaParams)

	// A minimal TLS version that the TLS handshake would reject stops
	// the initialization, but only for users whose connections use TLS.
	// The deprecated TLSv1.2 is accepted with one warning, however many
	// users use it.
	tlsCases := []struct {
		name          string
		sslMode       vttls.SslMode
		socket        string
		tlsMinVersion string
		// socketOnly leaves the host and the default socket unset, as
		// VTTablet does when only --db-socket is set.
		socketOnly bool
		// appUseTCP makes the app user connect over TCP to the port.
		appUseTCP bool
		// replUseSSL makes the repl user, which configures replication,
		// use TLS too.
		replUseSSL bool
		// legacyFlags enables TLS with the CapabilityClientSSL flag
		// instead of UseSSL and an SSL mode.
		legacyFlags bool
		wantErr     string
		wantWarning bool
		// wantReplicationWarning expects the warning that the setting
		// doesn't cover replication.
		wantReplicationWarning bool
	}{{
		name:          "a disallowed version with TLS in use",
		sslMode:       vttls.Required,
		tlsMinVersion: "TLSv1.1",
		wantErr:       "for the app user: TLS version TLSv1.1 is no longer supported",
	}, {
		name:          "a disallowed version with TLS preferred over TCP",
		sslMode:       vttls.Preferred,
		tlsMinVersion: "TLSv1.0",
		wantErr:       "for the app user: TLS version TLSv1.0 is no longer supported",
	}, {
		name:          "an unknown version with TLS in use",
		sslMode:       vttls.VerifyIdentity,
		tlsMinVersion: "TLSv9",
		wantErr:       "for the app user: Invalid TLS version specified: TLSv9",
	}, {
		name:          "the deprecated version with TLS in use",
		sslMode:       vttls.Required,
		tlsMinVersion: "TLSv1.2",
		wantWarning:   true,
	}, {
		name:                   "the deprecated version with TLS for replication",
		sslMode:                vttls.Required,
		tlsMinVersion:          "TLSv1.2",
		replUseSSL:             true,
		wantWarning:            true,
		wantReplicationWarning: true,
	}, {
		// Replication over the socket doesn't use TLS in preferred mode.
		name:          "the deprecated version with TLS preferred for replication over a socket",
		sslMode:       vttls.Preferred,
		socket:        "b",
		tlsMinVersion: "TLSv1.2",
		replUseSSL:    true,
	}, {
		name:          "the allowed version with TLS for replication",
		sslMode:       vttls.Required,
		tlsMinVersion: "TLSv1.3",
		replUseSSL:    true,
	}, {
		name:          "the allowed version with TLS in use",
		sslMode:       vttls.Required,
		tlsMinVersion: "TLSv1.3",
	}, {
		name:          "the default version with TLS in use",
		sslMode:       vttls.Required,
		tlsMinVersion: "",
	}, {
		name:          "a disallowed version with TLS disabled",
		sslMode:       vttls.Disabled,
		tlsMinVersion: "TLSv1.1",
	}, {
		name:          "the deprecated version with TLS disabled",
		sslMode:       vttls.Disabled,
		tlsMinVersion: "TLSv1.2",
	}, {
		name:          "a disallowed version with TLS preferred over a unix socket",
		sslMode:       vttls.Preferred,
		socket:        "b",
		tlsMinVersion: "TLSv1.1",
	}, {
		// erepl gets neither the global socket nor a default one, so
		// preferred counts as TLS for it alone, and nothing connects as it.
		name:          "a disallowed version with TLS preferred over only the global socket",
		sslMode:       vttls.Preferred,
		socket:        "b",
		socketOnly:    true,
		tlsMinVersion: "TLSv1.1",
	}, {
		// Without a host, the app user connects to localhost over TCP.
		name:          "a disallowed version with TLS preferred over TCP to the global port",
		sslMode:       vttls.Preferred,
		socket:        "b",
		socketOnly:    true,
		appUseTCP:     true,
		tlsMinVersion: "TLSv1.1",
		wantErr:       "for the app user: TLS version TLSv1.1 is no longer supported",
	}, {
		name:          "a disallowed version with TLS enabled by the legacy flag",
		legacyFlags:   true,
		tlsMinVersion: "TLSv1.1",
		wantErr:       "for the app user: TLS version TLSv1.1 is no longer supported",
	}, {
		// The legacy flag enables TLS for every user, repl included.
		name:                   "the deprecated version with TLS enabled by the legacy flag",
		legacyFlags:            true,
		tlsMinVersion:          "TLSv1.2",
		wantWarning:            true,
		wantReplicationWarning: true,
	}}
	for _, tc := range tlsCases {
		t.Run(tc.name, func(t *testing.T) {
			dbConfigs := DBConfigs{
				Host:          "a",
				Port:          1,
				Socket:        tc.socket,
				SslMode:       tc.sslMode,
				TLSMinVersion: tc.tlsMinVersion,
				// The dba and app users connect with TLS.
				Dba: UserConfig{User: "dba", UseSSL: true},
				App: UserConfig{User: "app", UseSSL: true},
			}
			defaultSocketFile := "default"
			if tc.socketOnly {
				dbConfigs.Host = ""
				defaultSocketFile = ""
				// As VTTablet's --db-erepl-use-ssl default does.
				dbConfigs.externalRepl.UseSSL = true
			}
			dbConfigs.App.UseTCP = tc.appUseTCP
			dbConfigs.Repl.UseSSL = tc.replUseSSL
			if tc.legacyFlags {
				dbConfigs.Flags = mysql.CapabilityClientSSL
				dbConfigs.Dba.UseSSL = false
				dbConfigs.App.UseSSL = false
			}
			logs := logtest.Capture(t, slog.LevelWarn)
			err := dbConfigs.InitWithSocket(defaultSocketFile, collations.MySQL8())
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
				return
			}
			require.NoError(t, err)
			var warnings []string
			replicationWarnings := 0
			for _, record := range logs.Records(t) {
				msg := record["msg"].(string)
				if strings.Contains(msg, "minimal TLS version is deprecated") {
					warnings = append(warnings, record["setting"].(string))
				}
				if strings.Contains(msg, "doesn't apply to MySQL replication") {
					replicationWarnings++
				}
			}
			wantReplicationWarnings := 0
			if tc.wantReplicationWarning {
				wantReplicationWarnings = 1
			}
			assert.Equal(t, wantReplicationWarnings, replicationWarnings)
			if tc.wantWarning {
				assert.Equal(t, []string{"--db-tls-min-version or tlsMinVersion"}, warnings)
			} else {
				assert.Empty(t, warnings)
			}
		})
	}
}

func TestUseTCP(t *testing.T) {
	dbConfigs := DBConfigs{
		Host:   "a",
		Port:   1,
		Socket: "b",
		App: UserConfig{
			User:   "app",
			UseTCP: true,
		},
		Dba: UserConfig{
			User: "dba",
		},
		Charset: "utf8",
	}
	require.NoError(t, dbConfigs.InitWithSocket("default", collations.MySQL8()))

	want := mysql.ConnParams{
		Host:    "a",
		Port:    1,
		Uname:   "app",
		Charset: collations.CollationUtf8mb3ID,
	}
	assert.Equal(t, want, dbConfigs.appParams)

	want = mysql.ConnParams{
		Host:       "a",
		Port:       1,
		Uname:      "dba",
		UnixSocket: "b",
		Charset:    collations.CollationUtf8mb3ID,
	}
	assert.Equal(t, want, dbConfigs.dbaParams)
}

// TestMultiStatementsAreNotNegotiated makes sure that none of the connections a
// tablet hands out can execute several statements in a single query. The few
// senders that send batches ask for the capability on the connection they own,
// for as long as they own it.
func TestMultiStatementsAreNotNegotiated(t *testing.T) {
	dbConfigs := DBConfigs{
		Host:    "a",
		Port:    1,
		Socket:  "b",
		Charset: "utf8mb4",
		App:     UserConfig{User: "app"},
		Dba:     UserConfig{User: "dba"},
	}
	require.NoError(t, dbConfigs.InitWithSocket("default", collations.MySQL8()))

	// Walk the connectors off the type rather than off a list kept by hand, so
	// that a connector added later cannot be quietly left out.
	configs := reflect.ValueOf(&dbConfigs)
	connectorType := reflect.TypeFor[Connector]()
	found := 0
	for i := range configs.NumMethod() {
		// A connector getter takes nothing but its receiver and returns a
		// Connector.
		method := configs.Type().Method(i)
		if method.Type.NumIn() != 1 || method.Type.NumOut() != 1 || method.Type.Out(0) != connectorType {
			continue
		}
		found++
		t.Run(method.Name, func(t *testing.T) {
			connector := configs.Method(i).Call(nil)[0].Interface().(Connector)
			params, err := connector.MysqlParams()
			require.NoError(t, err)
			require.False(t, params.EnableMultiStatements, "the connection from %s must not negotiate multi statements", method.Name)
		})
	}
	// Without this the sweep above silently stops testing anything if the
	// connectors ever stop looking like connectors.
	require.Equal(t, 11, found, "expected to find every connector on DBConfigs")
}

func TestAccessors(t *testing.T) {
	dbc := &DBConfigs{
		appParams:      mysql.ConnParams{},
		appdebugParams: mysql.ConnParams{},
		allprivsParams: mysql.ConnParams{},
		dbaParams:      mysql.ConnParams{},
		filteredParams: mysql.ConnParams{},
		replParams:     mysql.ConnParams{},
		DBName:         "db",
		Charset:        "utf8",
	}
	assert.Equal(t, "db", dbc.AppWithDB().connParams.DbName, "dbc.AppWithDB().DbName")
	assert.Empty(t, dbc.AllPrivsConnector().connParams.DbName, "dbc.AllPrivsWithDB().DbName")
	assert.Equal(t, "db", dbc.AllPrivsWithDB().connParams.DbName, "dbc.AllPrivsWithDB().DbName")
	assert.Equal(t, "db", dbc.AppDebugWithDB().connParams.DbName, "dbc.AppDebugWithDB().DbName")
	assert.Empty(t, dbc.DbaConnector().connParams.DbName, "dbc.Dba().DbName")
	assert.Equal(t, "db", dbc.DbaWithDB().connParams.DbName, "dbc.DbaWithDB().DbName")
	assert.Equal(t, "db", dbc.FilteredWithDB().connParams.DbName, "dbc.FilteredWithDB().DbName")
	assert.Empty(t, dbc.ReplConnector().connParams.DbName, "dbc.Repl().DbName")
}

func TestCredentialsFileHUP(t *testing.T) {
	tmpFile, err := os.CreateTemp("", "credentials.json")
	require.NoError(t, err)
	defer os.Remove(tmpFile.Name())
	dbCredentialsFile = tmpFile.Name()
	dbCredentialsServer = "file"
	oldStr := "str1"
	jsonConfig := fmt.Sprintf("{\"%s\": [\"%s\"]}", oldStr, oldStr)
	if err := os.WriteFile(tmpFile.Name(), []byte(jsonConfig), 0o600); err != nil {
		require.NoError(t, err)
	}
	cs := GetCredentialsServer()
	_, pass, _ := cs.GetUserAndPassword(oldStr)
	require.Equalf(t, oldStr, pass, "%s's Password should still be '%s'", oldStr, oldStr)
	hupTest(t, tmpFile, oldStr, "str2")
	hupTest(t, tmpFile, "str2", "str3") // still handling the signal
}

func hupTest(t *testing.T, tmpFile *os.File, oldStr, newStr string) {
	cs := GetCredentialsServer()
	jsonConfig := fmt.Sprintf("{\"%s\": [\"%s\"]}", newStr, newStr)
	if err := os.WriteFile(tmpFile.Name(), []byte(jsonConfig), 0o600); err != nil {
		require.NoError(t, err)
	}
	_, pass, _ := cs.GetUserAndPassword(oldStr)
	require.Equalf(t, oldStr, pass, "%s's Password should still be '%s'", oldStr, oldStr)
	_ = syscall.Kill(syscall.Getpid(), syscall.SIGHUP)
	time.Sleep(100 * time.Millisecond) // wait for signal handler
	_, _, err := cs.GetUserAndPassword(oldStr)
	require.Equalf(t, ErrUnknownUser, err, "Should not have old %s after config reload", oldStr)
	_, pass, _ = cs.GetUserAndPassword(newStr)
	require.Equalf(t, newStr, pass, "%s's Password should be '%s'", newStr, newStr)
}

func TestYaml(t *testing.T) {
	db := DBConfigs{
		Socket: "a",
		Port:   1,
		Flags:  20,
		App: UserConfig{
			User:   "vt_app",
			UseSSL: true,
		},
		Dba: UserConfig{
			User: "vt_dba",
		},
	}
	gotBytes, err := yaml2.Marshal(&db)
	require.NoError(t, err)
	wantBytes := `allprivs:
  password: '****'
app:
  password: '****'
  useSsl: true
  user: vt_app
appdebug:
  password: '****'
clone:
  password: '****'
dba:
  password: '****'
  user: vt_dba
filtered:
  password: '****'
flags: 20
port: 1
repl:
  password: '****'
socket: a
`
	assert.Equal(t, wantBytes, string(gotBytes))

	inBytes := []byte(`socket: a
port: 1
flags: 20
app:
  user: vt_app
  useSsl: true
  useTCP: false
dba:
  user: vt_dba
`)
	gotdb := DBConfigs{
		Port:  1,
		Flags: 20,
		App: UserConfig{
			UseTCP: true,
		},
		Dba: UserConfig{
			User: "aaa",
		},
	}
	err = yaml2.Unmarshal(inBytes, &gotdb)
	require.NoError(t, err)
	assert.Equal(t, &db, &gotdb)
}

// TestConnectorConnectNeutralizesSQLMode verifies the neutralization runs at the
// connector layer — the single choke point every Vitess-created MySQL connection goes
// through — so no caller can dial a connection that lexes Vitess-formatted SQL under
// the server's global lexer modes.
func TestConnectorConnectNeutralizesSQLMode(t *testing.T) {
	db := fakesqldb.New(t)
	t.Cleanup(db.Close)

	connector := New(db.ConnParams())
	conn, err := connector.Connect(t.Context())
	require.NoError(t, err)
	t.Cleanup(conn.Close)

	// A connection that asked for no character set restores the server's
	// default, which the fake server announces as utf8mb4.
	require.Equal(t, 1, db.GetQueryCalledNum(sqlmode.SessionSetupQuery("utf8mb4", "utf8mb4_0900_ai_ci")))

	// a connection that negotiated a character set restores it in the same statement
	params := db.ConnParams()
	params.Charset = collations.CollationUtf8mb4ID
	charsetConnector := New(params)
	conn, err = charsetConnector.Connect(t.Context())
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	require.Equal(t, 2, db.GetQueryCalledNum(sqlmode.SessionSetupQuery("utf8mb4", "utf8mb4_0900_ai_ci")))

	// MySQL 5.7 and MariaDB do not have utf8mb4_0900_ai_ci, so the server refuses
	// the collation, and the character set is restored alone.
	db.AddRejectedQuery(sqlmode.SessionSetupQuery("utf8mb4", "utf8mb4_0900_ai_ci"),
		sqlerror.NewSQLError(sqlerror.ERUnknownCollation, sqlerror.SSUnknownSQLState, "Unknown collation: 'utf8mb4_0900_ai_ci'"))
	conn, err = charsetConnector.Connect(t.Context())
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	require.Equal(t, 3, db.GetQueryCalledNum(sqlmode.SessionSetupQuery("utf8mb4", "utf8mb4_0900_ai_ci")))
	require.Equal(t, 1, db.GetQueryCalledNum(sqlmode.SessionSetupQuery("utf8mb4", "")))

	// A safe collation that Vitess does not implement has no name to restore, so
	// its character set is restored alone: here tis620_thai_ci.
	params.Charset = 18 // tis620_thai_ci
	tis620Connector := New(params)
	conn, err = tis620Connector.Connect(t.Context())
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	require.Equal(t, 1, db.GetQueryCalledNum(sqlmode.SessionSetupQuery("tis620", "")))

	// A character set that Vitess cannot parse safely is refused rather than set
	// up, here cp932, whose second byte can be a backslash.
	params.Charset = 95 // cp932_japanese_ci
	unsafeConnector := New(params)
	_, err = unsafeConnector.Connect(t.Context())
	require.ErrorContains(t, err, "unsupported connection character set (collation 95)")
}

// stallingHandler completes the handshake but never answers a query until released,
// standing in for a backend that stalls after the connection is established.
type stallingHandler struct {
	mysql.UnimplementedHandler
	release chan struct{}
	onQuery func()
}

func (h *stallingHandler) ComQuery(*mysql.Conn, string, func(*sqltypes.Result) error) error {
	if h.onQuery != nil {
		h.onQuery()
	}
	<-h.release
	return nil
}

func (h *stallingHandler) ComQueryMulti(*mysql.Conn, string, func(sqltypes.QueryResponse, bool, bool) error) error {
	<-h.release
	return nil
}

func (h *stallingHandler) ComPrepare(*mysql.Conn, string) ([]*querypb.Field, uint16, error) {
	return nil, 0, nil
}

func (h *stallingHandler) ComStmtExecute(*mysql.Conn, *mysql.PrepareData, func(*sqltypes.Result) error) error {
	return nil
}

func (h *stallingHandler) ComRegisterReplica(*mysql.Conn, string, uint16, string, string) error {
	return nil
}

func (h *stallingHandler) ComBinlogDump(*mysql.Conn, string, uint32) error { return nil }

func (h *stallingHandler) ComBinlogDumpGTID(*mysql.Conn, string, uint64, replication.GTIDSet, uint16) error {
	return nil
}

func (h *stallingHandler) WarningCount(*mysql.Conn) uint16 { return 0 }

func (h *stallingHandler) Env() *vtenv.Environment { return vtenv.NewTestEnv() }

func newStallingServer(t *testing.T) (*stallingHandler, *mysql.ConnParams) {
	t.Helper()
	h := &stallingHandler{release: make(chan struct{})}
	t.Cleanup(func() { close(h.release) })
	listener, err := mysql.NewListener("tcp", "127.0.0.1:", mysql.NewAuthServerNone(), h, 0, 0, false, 0, false, 0, 0, false)
	require.NoError(t, err)
	t.Cleanup(listener.Close)
	go listener.Accept()
	addr := listener.Addr().(*net.TCPAddr)
	return h, &mysql.ConnParams{Host: addr.IP.String(), Port: addr.Port, Uname: "user"}
}

// TestConnectorConnectSetupBoundedByContext verifies the connection setup query stays
// bounded by the caller's context and by ConnectTimeoutMs: a backend that completes the
// handshake and then stalls must not hang Connect.
func TestConnectorConnectSetupBoundedByContext(t *testing.T) {
	t.Run("context deadline", func(t *testing.T) {
		_, params := newStallingServer(t)
		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		t.Cleanup(cancel)

		connector := New(params)
		conn, err := connector.Connect(ctx)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Nil(t, conn)
	})

	t.Run("context canceled during the query", func(t *testing.T) {
		h, params := newStallingServer(t)
		ctx, cancel := context.WithCancel(t.Context())
		t.Cleanup(cancel)
		h.onQuery = cancel

		connector := New(params)
		conn, err := connector.Connect(ctx)
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, conn)
	})

	t.Run("connect timeout", func(t *testing.T) {
		_, params := newStallingServer(t)
		params.ConnectTimeoutMs = 200

		connector := New(params)
		conn, err := connector.Connect(t.Context())
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Nil(t, conn)
	})
}
