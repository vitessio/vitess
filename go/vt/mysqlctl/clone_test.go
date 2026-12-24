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
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/fakesqldb"
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/mysql/sqlmode"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/test/utils"
	"vitess.io/vitess/go/vt/dbconfigs"
	"vitess.io/vitess/go/vt/log/logtest"
	"vitess.io/vitess/go/vt/logutil"
	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/tlstest"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vttls"
)

func TestBuildCloneCommand(t *testing.T) {
	tests := []struct {
		name     string
		executor *CloneExecutor
		expected string
	}{
		{
			name: "with SSL",
			executor: &CloneExecutor{
				DonorHost:     "192.168.1.100",
				DonorPort:     3306,
				DonorUser:     "vt_clone",
				DonorPassword: "secret123",
				UseSSL:        true,
			},
			expected: "CLONE INSTANCE FROM 'vt_clone'@'192.168.1.100':3306 IDENTIFIED BY 'secret123' REQUIRE SSL",
		},
		{
			name: "without SSL",
			executor: &CloneExecutor{
				DonorHost:     "10.0.0.50",
				DonorPort:     3307,
				DonorUser:     "clone_user",
				DonorPassword: "password",
				UseSSL:        false,
			},
			expected: "CLONE INSTANCE FROM 'clone_user'@'10.0.0.50':3307 IDENTIFIED BY 'password' REQUIRE NO SSL",
		},
		{
			name: "with escaping",
			executor: &CloneExecutor{
				DonorHost:     "host'one",
				DonorPort:     3310,
				DonorUser:     "user\\name",
				DonorPassword: "pass'word",
				UseSSL:        true,
			},
			expected: fmt.Sprintf("CLONE INSTANCE FROM %s@%s:%d IDENTIFIED BY %s REQUIRE SSL",
				sqltypes.EncodeStringSQL("user\\name"),
				sqltypes.EncodeStringSQL("host'one"),
				3310,
				sqltypes.EncodeStringSQL("pass'word")),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := tt.executor.buildCloneCommand()
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestDonorConnParamsSSLMode(t *testing.T) {
	tests := []struct {
		name     string
		useSSL   bool
		expected vttls.SslMode
	}{
		{
			name:     "ssl required",
			useSSL:   true,
			expected: vttls.Required,
		},
		{
			name:     "ssl disabled",
			useSSL:   false,
			expected: vttls.Disabled,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			executor := &CloneExecutor{
				DonorHost:     "127.0.0.1",
				DonorPort:     3306,
				DonorUser:     "vt_clone",
				DonorPassword: "secret",
				UseSSL:        tt.useSSL,
			}

			params := executor.donorConnParams()
			assert.Equal(t, tt.expected, params.SslMode)
		})
	}
}

func TestIsCloneConnError(t *testing.T) {
	serverGone := sqlerror.NewSQLError(sqlerror.CRServerGone, sqlerror.SSUnknownSQLState, "gone")
	serverLost := sqlerror.NewSQLError(sqlerror.CRServerLost, sqlerror.SSUnknownSQLState, "lost")
	accessDenied := sqlerror.NewSQLError(sqlerror.ERAccessDeniedError, sqlerror.SSUnknownSQLState, "access denied")

	tests := []struct {
		name     string
		err      error
		expected bool
	}{
		{
			name:     "server gone",
			err:      serverGone,
			expected: true,
		},
		{
			name:     "server lost",
			err:      serverLost,
			expected: true,
		},
		{
			name:     "wrapped server lost",
			err:      fmt.Errorf("wrapped: %w", serverLost),
			expected: true,
		},
		{
			name:     "restart server failed (no supervisor)",
			err:      sqlerror.NewSQLError(sqlerror.ERRestartServerFailed, sqlerror.SSUnknownSQLState, "Restart server failed (mysqld is not managed by supervisor process)."),
			expected: true,
		},
		{
			name: "restart server failed wrapped by executeSuperQueryListConn",
			// Simulate exactly what executeSuperQueryListConn returns: a %v-redacted
			// message with the underlying SQLError as the cause.
			err: &execError{
				msg:   "ExecuteFetch(CLONE INSTANCE FROM ...) failed: Restart server failed (mysqld is not managed by supervisor process). (errno 3707) (sqlstate HY000)",
				cause: sqlerror.NewSQLError(sqlerror.ERRestartServerFailed, sqlerror.SSUnknownSQLState, "Restart server failed (mysqld is not managed by supervisor process)."),
			},
			expected: true,
		},
		{
			name:     "access denied",
			err:      accessDenied,
			expected: false,
		},
		{
			name:     "non sql error",
			err:      assert.AnError,
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.expected, isCloneConnError(tt.err))
		})
	}
}

func Test_waitForCloneComplete(t *testing.T) {
	tests := []struct {
		name         string
		queryResults []*sqltypes.Result
		queryErrors  []error
		expectError  bool
		errorContain string
	}{
		{
			name: "clone completed successfully",
			queryResults: []*sqltypes.Result{
				sqltypes.MakeTestResult(
					sqltypes.MakeTestFields("STATE|ERROR_NO|ERROR_MESSAGE", "varchar|varchar|varchar"),
					"Completed|0|",
				),
			},
			expectError: false,
		},
		{
			name: "clone completed with error",
			queryResults: []*sqltypes.Result{
				sqltypes.MakeTestResult(
					sqltypes.MakeTestFields("STATE|ERROR_NO|ERROR_MESSAGE", "varchar|varchar|varchar"),
					"Completed|3862|Clone Donor Error: 3862 : Clone requires redo log archiving to be started by BACKUP.",
				),
			},
			expectError:  true,
			errorContain: "clone completed with error",
		},
		{
			name: "clone failed",
			queryResults: []*sqltypes.Result{
				sqltypes.MakeTestResult(
					sqltypes.MakeTestFields("STATE|ERROR_NO|ERROR_MESSAGE", "varchar|varchar|varchar"),
					"Failed|3862|Clone Donor Error",
				),
			},
			expectError:  true,
			errorContain: "clone failed",
		},
		{
			name: "clone in progress then completed",
			queryResults: []*sqltypes.Result{
				sqltypes.MakeTestResult(
					sqltypes.MakeTestFields("STATE|ERROR_NO|ERROR_MESSAGE", "varchar|varchar|varchar"),
					"In Progress|0|",
				),
				sqltypes.MakeTestResult(
					sqltypes.MakeTestFields("STATE|ERROR_NO|ERROR_MESSAGE", "varchar|varchar|varchar"),
					"Completed|0|",
				),
			},
			expectError: false,
		},
		{
			name: "connection error then completed",
			queryResults: []*sqltypes.Result{
				nil,
				sqltypes.MakeTestResult(
					sqltypes.MakeTestFields("STATE|ERROR_NO|ERROR_MESSAGE", "varchar|varchar|varchar"),
					"Completed|0|",
				),
			},
			queryErrors: []error{
				assert.AnError,
				nil,
			},
			expectError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fmd := NewFakeMysqlDaemon(nil)
			defer fmd.Close()

			// Set up the sequence of results
			callCount := 0
			fmd.FetchSuperQueryCallback = func(query string) (*sqltypes.Result, error) {
				if callCount < len(tt.queryResults) {
					idx := callCount
					callCount++
					var err error
					if tt.queryErrors != nil && idx < len(tt.queryErrors) {
						err = tt.queryErrors[idx]
					}
					return tt.queryResults[idx], err
				}
				return nil, assert.AnError
			}

			executor := &CloneExecutor{}

			err := executor.waitForCloneComplete(t.Context(), fmd, 5*time.Second)
			if tt.expectError {
				require.Error(t, err)
				assert.ErrorContains(t, err, tt.errorContain)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func Test_waitForCloneComplete_Timeout(t *testing.T) {
	fmd := NewFakeMysqlDaemon(nil)
	defer fmd.Close()

	// Always return "In Progress"
	fmd.FetchSuperQueryCallback = func(query string) (*sqltypes.Result, error) {
		return sqltypes.MakeTestResult(
			sqltypes.MakeTestFields("STATE|ERROR_NO|ERROR_MESSAGE", "varchar|varchar|varchar"),
			"In Progress|0|",
		), nil
	}

	executor := &CloneExecutor{}

	err := executor.waitForCloneComplete(t.Context(), fmd, 100*time.Millisecond)
	require.Error(t, err)
	assert.ErrorContains(t, err, "timeout")
}

func Test_waitForCloneComplete_ContextCanceled(t *testing.T) {
	fmd := NewFakeMysqlDaemon(nil)
	defer fmd.Close()

	// Always return "In Progress"
	fmd.FetchSuperQueryCallback = func(query string) (*sqltypes.Result, error) {
		return sqltypes.MakeTestResult(
			sqltypes.MakeTestFields("STATE|ERROR_NO|ERROR_MESSAGE", "varchar|varchar|varchar"),
			"In Progress|0|",
		), nil
	}

	executor := &CloneExecutor{}

	ctx, cancel := context.WithCancel(t.Context())
	cancel() // Cancel immediately

	err := executor.waitForCloneComplete(ctx, fmd, 5*time.Second)
	require.Error(t, err)
	assert.ErrorIs(t, err, context.Canceled)
}

func TestValidateRecipient(t *testing.T) {
	tests := []struct {
		name         string
		version      string
		pluginQuery  *sqltypes.Result
		expectError  bool
		errorContain string
	}{
		{
			name:    "valid MySQL 8.0.32 with clone plugin",
			version: "8.0.32",
			pluginQuery: sqltypes.MakeTestResult(
				sqltypes.MakeTestFields("PLUGIN_STATUS", "varchar"),
				"ACTIVE",
			),
			expectError: false,
		},
		{
			name:         "MySQL version too old",
			version:      "8.0.16",
			expectError:  true,
			errorContain: "requires version 8.0.17",
		},
		{
			name:         "clone plugin not installed",
			version:      "8.0.32",
			pluginQuery:  sqltypes.MakeTestResult(sqltypes.MakeTestFields("PLUGIN_STATUS", "varchar")),
			expectError:  true,
			errorContain: "clone plugin is not installed",
		},
		{
			name:    "clone plugin not active",
			version: "8.0.32",
			pluginQuery: sqltypes.MakeTestResult(
				sqltypes.MakeTestFields("PLUGIN_STATUS", "varchar"),
				"DISABLED",
			),
			expectError:  true,
			errorContain: "clone plugin is not active",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fmd := NewFakeMysqlDaemon(nil)
			defer fmd.Close()

			fmd.Version = tt.version
			if tt.pluginQuery != nil {
				fmd.FetchSuperQueryMap = map[string]*sqltypes.Result{
					clonePluginStatusQuery: tt.pluginQuery,
				}
			}

			executor := &CloneExecutor{
				DonorHost:     "192.168.1.100",
				DonorPort:     3306,
				DonorUser:     "vt_clone",
				DonorPassword: "secret",
				UseSSL:        false,
			}

			err := executor.validateRecipient(t.Context(), fmd)
			if tt.expectError {
				require.Error(t, err)
				assert.ErrorContains(t, err, tt.errorContain)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

type cloneFromDonorTestEnv struct {
	ctx        context.Context
	logger     *logutil.MemoryLogger
	ts         *topo.Server
	mysqld     *FakeMysqlDaemon
	keyspace   string
	shard      string
	donorHost  string
	donorPort  int
	donorAlias *topodatapb.TabletAlias
}

func createCloneFromDonorTestEnv(t *testing.T, donorHost string, donorPort int) *cloneFromDonorTestEnv {
	ctx := t.Context()
	logger := logutil.NewMemoryLogger()

	// Create in-memory topo server with a test cell
	ts := memorytopo.NewServer(ctx, "cell1")

	keyspace := "test"
	shard := "-"

	// Create keyspace in topology
	require.NoError(t, ts.CreateKeyspace(ctx, keyspace, &topodatapb.Keyspace{}))

	// Create donor tablet alias
	donorAlias := &topodatapb.TabletAlias{Cell: "cell1", Uid: 100}

	// Create shard in topology with donor as primary
	require.NoError(t, ts.CreateShard(ctx, keyspace, shard))
	_, err := ts.UpdateShardFields(ctx, keyspace, shard, func(si *topo.ShardInfo) error {
		si.PrimaryAlias = donorAlias
		return nil
	})
	require.NoError(t, err)

	// Create donor tablet in topology with the mock server's address
	tablet := &topodatapb.Tablet{
		Alias:         donorAlias,
		MysqlHostname: donorHost,
		MysqlPort:     int32(donorPort),
		Keyspace:      keyspace,
		Shard:         shard,
	}
	require.NoError(t, ts.CreateTablet(ctx, tablet))

	// Create fake MySQL daemon
	sqldb := fakesqldb.New(t)
	sqldb.SetNeverFail(true)
	mysqld := NewFakeMysqlDaemon(sqldb)

	// Set up default clone credentials (success path)
	dbconfigs.GlobalDBConfigs.CloneUser = dbconfigs.UserConfig{
		User:     "clone_user",
		Password: "password",
	}

	// Configure recipient mysqld for successful validation and clone by default
	mysqld.Version = "8.0.32"
	mysqld.FetchSuperQueryMap = map[string]*sqltypes.Result{
		"SELECT @@version": sqltypes.MakeTestResult(
			sqltypes.MakeTestFields("@@version", "varchar"),
			"8.0.32",
		),
		"SELECT PLUGIN_STATUS FROM information_schema.PLUGINS WHERE PLUGIN_NAME = 'clone'": sqltypes.MakeTestResult(
			sqltypes.MakeTestFields("PLUGIN_STATUS", "varchar"),
			"ACTIVE",
		),
		"SELECT STATE, ERROR_NO, ERROR_MESSAGE FROM performance_schema.clone_status": sqltypes.MakeTestResult(
			sqltypes.MakeTestFields("STATE|ERROR_NO|ERROR_MESSAGE", "varchar|varchar|varchar"),
			"Completed|0|",
		),
	}

	// Set a valid GTID position by default
	mysqld.CurrentPrimaryPosition = replication.Position{
		GTIDSet: replication.Mysql56GTIDSet{},
	}

	// List all expected queries that ExecuteClone will run
	mysqld.ExpectedExecuteSuperQueryList = []string{
		fmt.Sprintf("SET GLOBAL clone_valid_donor_list = '%s:%d'", donorHost, donorPort),
		fmt.Sprintf("CLONE INSTANCE FROM 'clone_user'@'%s':%d IDENTIFIED BY 'password' REQUIRE NO SSL", donorHost, donorPort),
	}

	t.Cleanup(func() {
		mysqld.Close()
		sqldb.Close()
	})

	return &cloneFromDonorTestEnv{
		ctx:        ctx,
		logger:     logger,
		ts:         ts,
		mysqld:     mysqld,
		keyspace:   keyspace,
		shard:      shard,
		donorHost:  donorHost,
		donorPort:  donorPort,
		donorAlias: donorAlias,
	}
}

// useTLS12Donor points the donor tablet at a mock donor that offers TLS 1.2
// at most, as a MySQL server built against OpenSSL older than 1.1.1 does,
// and has the recipient clone from it over TLS. Closing the listener at
// cleanup ends the goroutine that accepts its connections.
func useTLS12Donor(t *testing.T, env *cloneFromDonorTestEnv) {
	t.Helper()
	authServer := mysql.NewAuthServerStatic("", `{"clone_user": [{"Password": "password"}]}`, 0)
	listener, err := mysql.NewListener("tcp", "127.0.0.1:", authServer, &mockDonorHandler{t: t},
		0, 0, false, false, 0, 0, false)
	require.NoError(t, err)
	t.Cleanup(listener.Close)

	root := t.TempDir()
	tlstest.CreateCA(root)
	tlstest.CreateSignedCert(root, tlstest.CA, "01", "server", "localhost")
	serverConfig, err := vttls.ServerConfig(filepath.Join(root, "server-cert.pem"),
		filepath.Join(root, "server-key.pem"), "", "", "")
	require.NoError(t, err)
	serverConfig.MinVersion = tls.VersionTLS12
	serverConfig.MaxVersion = tls.VersionTLS12
	listener.TLSConfig.Store(serverConfig)
	go listener.Accept()

	env.donorPort = listener.Addr().(*net.TCPAddr).Port
	setPort := func(tablet *topodatapb.Tablet) error {
		tablet.MysqlPort = int32(env.donorPort)
		return nil
	}
	_, err = env.ts.UpdateTabletFields(env.ctx, env.donorAlias, setPort)
	require.NoError(t, err)
	dbconfigs.GlobalDBConfigs.CloneUser.UseSSL = true
	env.mysqld.ExpectedExecuteSuperQueryList = []string{
		fmt.Sprintf("SET GLOBAL clone_valid_donor_list = '%s:%d'", env.donorHost, env.donorPort),
		fmt.Sprintf("CLONE INSTANCE FROM 'clone_user'@'%s':%d IDENTIFIED BY 'password' REQUIRE SSL",
			env.donorHost, env.donorPort),
	}
}

// mockDonorHandler is used to create a minimal mysqld server that the recipient
// can connect to to verify it's safe to CLONE from.
type mockDonorHandler struct {
	mysql.UnimplementedHandler
	t *testing.T
}

func (h *mockDonorHandler) ComQuery(c *mysql.Conn, query string, callback func(*sqltypes.Result) error) error {
	// Respond to donor validation queries
	switch {
	case sqlmode.IsSessionSetupQuery(query):
		// every connection Vitess creates starts by neutralizing its sql_mode
		return callback(&sqltypes.Result{})
	case strings.Contains(query, "SELECT @@version"):
		result := sqltypes.MakeTestResult(
			sqltypes.MakeTestFields("@@version", "varchar"),
			"8.0.32",
		)
		return callback(result)
	case strings.Contains(query, "SELECT PLUGIN_STATUS"):
		result := sqltypes.MakeTestResult(
			sqltypes.MakeTestFields("PLUGIN_STATUS", "varchar"),
			"ACTIVE",
		)
		return callback(result)
	case strings.Contains(query, "SELECT TABLE_SCHEMA"):
		// Return empty result (no non-InnoDB tables)
		result := sqltypes.MakeTestResult(
			sqltypes.MakeTestFields("TABLE_SCHEMA|TABLE_NAME|ENGINE", "varchar|varchar|varchar"),
		)
		return callback(result)
	default:
		return fmt.Errorf("unexpected query: %s", query)
	}
}

func (h *mockDonorHandler) ComQueryMulti(c *mysql.Conn, sql string, callback func(qr sqltypes.QueryResponse, more bool, firstPacket bool) error) error {
	return errors.New("ComQueryMulti not implemented")
}

func (h *mockDonorHandler) ComPrepare(c *mysql.Conn, query string) ([]*querypb.Field, uint16, error) {
	return nil, 0, errors.New("ComPrepare not implemented")
}

func (h *mockDonorHandler) ComStmtExecute(c *mysql.Conn, prepare *mysql.PrepareData, callback func(*sqltypes.Result) error) error {
	return errors.New("ComStmtExecute not implemented")
}

func (h *mockDonorHandler) ComRegisterReplica(c *mysql.Conn, replicaHost string, replicaPort uint16, replicaUser string, replicaPassword string) error {
	return errors.New("ComRegisterReplica not implemented")
}

func (h *mockDonorHandler) ComBinlogDump(c *mysql.Conn, logFile string, binlogPos uint32) error {
	return errors.New("ComBinlogDump not implemented")
}

func (h *mockDonorHandler) ComBinlogDumpGTID(c *mysql.Conn, logFile string, logPos uint64, gtidSet replication.GTIDSet, flags uint16) error {
	return errors.New("ComBinlogDumpGTID not implemented")
}

func (h *mockDonorHandler) WarningCount(c *mysql.Conn) uint16 {
	return 0
}

func (h *mockDonorHandler) Env() *vtenv.Environment {
	return vtenv.NewTestEnv()
}

func TestCloneFromDonor(t *testing.T) {
	// Create mock donor MySQL server once for all test cases
	jsonConfig := `{"clone_user": [{"Password": "password"}]}`
	authServer := mysql.NewAuthServerStatic("", jsonConfig, 0)
	handler := &mockDonorHandler{t: t}

	listener, err := mysql.NewListener("tcp", "127.0.0.1:", authServer, handler, 0, 0, false, 0, false, 0, 0, false)
	require.NoError(t, err)

	// Start accepting connections
	go listener.Accept()

	// Clean up when all tests complete
	t.Cleanup(func() {
		listener.Close()
		utils.EnsureNoLeaks(t)
	})

	// Get the assigned host/port
	donorHost := listener.Addr().(*net.TCPAddr).IP.String()
	donorPort := listener.Addr().(*net.TCPAddr).Port

	// donorLogs captures a case's warnings from its setup on.
	var donorLogs *logtest.Logs
	testCases := []struct {
		name             string
		cloneFromPrimary bool
		cloneFromTablet  string
		setup            func(*testing.T, *cloneFromDonorTestEnv)
		// mycnf controls whether CloneFromDonor may attempt a local mysqld
		// restart after CLONE returns ERRestartServerFailed.
		mycnf            *Mycnf
		cancelCtxOnClone bool // cancel the ctx when the CLONE command executes
		// tlsMinVersion is the minimal TLS version passed to CloneFromDonor.
		tlsMinVersion   string
		wantErr         bool
		wantErrContains string
		assertResult    func(*testing.T, *cloneFromDonorTestEnv)
	}{
		{
			name:             "both cloneFromPrimary and cloneFromTablet specified",
			cloneFromPrimary: true,
			cloneFromTablet:  "cell1-100",
			setup: func(t *testing.T, env *cloneFromDonorTestEnv) {
				// No setup needed, mutual exclusivity check happens first
			},
			wantErr:         true,
			wantErrContains: "mutually exclusive",
		},
		{
			name:             "clone from primary, get shard fails",
			cloneFromPrimary: true,
			setup: func(t *testing.T, env *cloneFromDonorTestEnv) {
				// Delete the shard that was created in env setup
				require.NoError(t, env.ts.DeleteShard(env.ctx, env.keyspace, env.shard))
			},
			wantErr:         true,
			wantErrContains: "failed to get shard",
		},
		{
			name:             "clone from primary, shard has no primary",
			cloneFromPrimary: true,
			setup: func(t *testing.T, env *cloneFromDonorTestEnv) {
				// Clear the primary alias from the shard
				_, err := env.ts.UpdateShardFields(env.ctx, env.keyspace, env.shard, func(si *topo.ShardInfo) error {
					si.PrimaryAlias = nil
					return nil
				})
				require.NoError(t, err)
			},
			wantErr:         true,
			wantErrContains: "has no primary",
		},
		{
			name:            "clone from tablet, invalid tablet alias",
			cloneFromTablet: "invalid-alias-format",
			setup: func(t *testing.T, env *cloneFromDonorTestEnv) {
				// No setup needed, invalid alias will fail parsing
			},
			wantErr:         true,
			wantErrContains: "invalid tablet alias",
		},
		{
			name:             "neither cloneFromPrimary nor cloneFromTablet specified",
			cloneFromPrimary: false,
			cloneFromTablet:  "",
			setup: func(t *testing.T, env *cloneFromDonorTestEnv) {
				// No setup needed, will fail when no donor is specified
			},
			wantErr:         true,
			wantErrContains: "no donor specified",
		},
		{
			name:            "GetTablet fails",
			cloneFromTablet: "cell1-100",
			setup: func(t *testing.T, env *cloneFromDonorTestEnv) {
				// Delete the tablet that was created in env setup
				require.NoError(t, env.ts.DeleteTablet(env.ctx, env.donorAlias))
			},
			wantErr:         true,
			wantErrContains: "failed to get tablet",
		},
		{
			name:            "clone user not configured",
			cloneFromTablet: "cell1-100",
			setup: func(t *testing.T, env *cloneFromDonorTestEnv) {
				// Clear clone user config
				dbconfigs.GlobalDBConfigs.CloneUser = dbconfigs.UserConfig{}
			},
			wantErr:         true,
			wantErrContains: "clone user not configured",
		},
		{
			name:            "get position after clone fails",
			cloneFromTablet: "cell1-100",
			setup: func(t *testing.T, env *cloneFromDonorTestEnv) {
				// Make PrimaryPosition return an error
				env.mysqld.PrimaryPositionError = assert.AnError
			},
			wantErr:         true,
			wantErrContains: "failed to get position after clone",
		},
		{
			// A donor without TLS 1.3 is reached with the deprecated TLSv1.2.
			name:            "clone over TLS from a donor without TLS 1.3, with TLSv1.2",
			cloneFromTablet: "cell1-100",
			setup: func(t *testing.T, env *cloneFromDonorTestEnv) {
				useTLS12Donor(t, env)
				donorLogs = logtest.Capture(t, slog.LevelWarn)
			},
			tlsMinVersion: "TLSv1.2",
			wantErr:       false,
			assertResult: func(t *testing.T, env *cloneFromDonorTestEnv) {
				// No local connection uses TLS here, so only the clone warns.
				assert.Contains(t, donorLogs.String(), "minimal TLS version is deprecated")
			},
		},
		{
			name:            "clone over TLS from a donor without TLS 1.3, by default",
			cloneFromTablet: "cell1-100",
			setup: func(t *testing.T, env *cloneFromDonorTestEnv) {
				useTLS12Donor(t, env)
				// The donor check fails before either query runs.
				env.mysqld.ExpectedExecuteSuperQueryList = []string{}
			},
			wantErr:         true,
			wantErrContains: "protocol version not supported",
		},
		{
			// The version is checked before anything runs on the recipient.
			name:            "clone over TLS with a refused minimal TLS version",
			cloneFromTablet: "cell1-100",
			setup: func(t *testing.T, env *cloneFromDonorTestEnv) {
				dbconfigs.GlobalDBConfigs.CloneUser.UseSSL = true
				env.mysqld.ExpectedExecuteSuperQueryList = []string{}
			},
			tlsMinVersion:   "TLSv1.1",
			wantErr:         true,
			wantErrContains: "invalid minimal TLS version for the clone donor",
		},
		{
			// The setting only matters, and only warns, with TLS.
			name:            "clone without TLS with the deprecated minimal TLS version",
			cloneFromTablet: "cell1-100",
			setup: func(t *testing.T, env *cloneFromDonorTestEnv) {
				donorLogs = logtest.Capture(t, slog.LevelWarn)
			},
			tlsMinVersion: "TLSv1.2",
			wantErr:       false,
			assertResult: func(t *testing.T, env *cloneFromDonorTestEnv) {
				assert.NotContains(t, donorLogs.String(), "minimal TLS version is deprecated")
			},
		},
		{
			name:             "success with clone-from-primary",
			cloneFromPrimary: true,
			wantErr:          false,
		},
		{
			name:            "success with clone-from-tablet",
			cloneFromTablet: "cell1-100",
			wantErr:         false,
		},
		{
			name:            "disables super_read_only before clone",
			cloneFromTablet: "cell1-100",
			setup: func(t *testing.T, env *cloneFromDonorTestEnv) {
				// The recipient booted read-only (e.g. super-read-only in my.cnf,
				// restored at the end of init_db.sql). CLONE INSTANCE is a write
				// statement that super_read_only blocks for every user, so
				// ExecuteClone must disable it before cloning.
				env.mysqld.SuperReadOnly.Store(true)
				env.mysqld.ReadOnly = true
				env.mysqld.ExecuteSuperQueryListCallback = func() {
					// Fires for SET GLOBAL clone_valid_donor_list and for the
					// CLONE command: super_read_only must already be off.
					assert.False(t, env.mysqld.SuperReadOnly.Load(), "super_read_only must be disabled before CLONE runs")
				}
			},
			wantErr: false,
			assertResult: func(t *testing.T, env *cloneFromDonorTestEnv) {
				// super_read_only is restored to its original (boot) value once the
				// clone finishes and mysqld restarts, re-applying the configured
				// value from my.cnf.
				assert.True(t, env.mysqld.SuperReadOnly.Load())
			},
		},
		{
			name:            "restores super_read_only when donor list set fails",
			cloneFromTablet: "cell1-100",
			setup: func(t *testing.T, env *cloneFromDonorTestEnv) {
				env.mysqld.SuperReadOnly.Store(true)
				env.mysqld.ReadOnly = true
				donorListQuery := fmt.Sprintf("SET GLOBAL clone_valid_donor_list = '%s:%d'", env.donorHost, env.donorPort)
				env.mysqld.ExpectedExecuteSuperQueryList = []string{}
				env.mysqld.ExecuteSuperQueryErrorMap = map[string]error{
					donorListQuery: assert.AnError,
				}
			},
			wantErr:         true,
			wantErrContains: "failed to set clone_valid_donor_list",
			assertResult: func(t *testing.T, env *cloneFromDonorTestEnv) {
				assert.True(t, env.mysqld.SuperReadOnly.Load(), "super_read_only must be restored when the clone aborts before mysqld restarts")
			},
		},
		{
			name:            "fails when super_read_only cannot be disabled",
			cloneFromTablet: "cell1-100",
			setup: func(t *testing.T, env *cloneFromDonorTestEnv) {
				env.mysqld.SetSuperReadOnlyError = assert.AnError
				// Neither the donor-list SET nor the CLONE command may execute.
				env.mysqld.ExpectedExecuteSuperQueryList = []string{}
			},
			wantErr:         true,
			wantErrContains: "failed to disable super_read_only before clone",
		},
		{
			name:            "ERRestartServerFailed triggers manual restart and succeeds",
			cloneFromTablet: "cell1-100",
			setup: func(t *testing.T, env *cloneFromDonorTestEnv) {
				cloneCmd := fmt.Sprintf("CLONE INSTANCE FROM 'clone_user'@'%s':%d IDENTIFIED BY 'password' REQUIRE NO SSL", env.donorHost, env.donorPort)
				// Only SET GLOBAL is expected normally; CLONE returns error via error map.
				env.mysqld.ExpectedExecuteSuperQueryList = []string{
					fmt.Sprintf("SET GLOBAL clone_valid_donor_list = '%s:%d'", env.donorHost, env.donorPort),
				}
				callCount := 0
				env.mysqld.ExecuteSuperQueryListCallback = func() {
					callCount++
					// ExecuteSuperQuery delegates to ExecuteSuperQueryList with a
					// single query, so the 2nd callback corresponds to the CLONE
					// command (after SET GLOBAL clone_valid_donor_list).
					if callCount == 2 {
						env.mysqld.Running = false
					}
				}
				env.mysqld.ExecuteSuperQueryErrorMap = map[string]error{
					cloneCmd: &execError{
						msg:   fmt.Sprintf("ExecuteFetch(%v) failed: Restart server failed (mysqld is not managed by supervisor process). (errno 3707) (sqlstate HY000)", cloneCmd),
						cause: sqlerror.NewSQLError(sqlerror.ERRestartServerFailed, sqlerror.SSUnknownSQLState, "Restart server failed (mysqld is not managed by supervisor process)."),
					},
				}
			},
			mycnf:   &Mycnf{},
			wantErr: false,
			assertResult: func(t *testing.T, env *cloneFromDonorTestEnv) {
				assert.Equal(t, 1, env.mysqld.StartAfterExitCalls)
				assert.True(t, env.mysqld.Running)
			},
		},
		{
			name:            "ERRestartServerFailed without restart capability fails fast",
			cloneFromTablet: "cell1-100",
			setup: func(t *testing.T, env *cloneFromDonorTestEnv) {
				cloneCmd := fmt.Sprintf("CLONE INSTANCE FROM 'clone_user'@'%s':%d IDENTIFIED BY 'password' REQUIRE NO SSL", env.donorHost, env.donorPort)
				env.mysqld.ExpectedExecuteSuperQueryList = []string{
					fmt.Sprintf("SET GLOBAL clone_valid_donor_list = '%s:%d'", env.donorHost, env.donorPort),
				}
				env.mysqld.ExecuteSuperQueryErrorMap = map[string]error{
					cloneCmd: &execError{
						msg:   fmt.Sprintf("ExecuteFetch(%v) failed: Restart server failed (mysqld is not managed by supervisor process). (errno 3707) (sqlstate HY000)", cloneCmd),
						cause: sqlerror.NewSQLError(sqlerror.ERRestartServerFailed, sqlerror.SSUnknownSQLState, "Restart server failed (mysqld is not managed by supervisor process)."),
					},
				}
			},
			wantErr:         true,
			wantErrContains: "no my.cnf available for manual restart",
		},
		{
			name:            "clone verification stops when root ctx is canceled after clone restart",
			cloneFromTablet: "cell1-100",
			setup: func(t *testing.T, env *cloneFromDonorTestEnv) {
				cloneCmd := fmt.Sprintf("CLONE INSTANCE FROM 'clone_user'@'%s':%d IDENTIFIED BY 'password' REQUIRE NO SSL", env.donorHost, env.donorPort)
				env.mysqld.ExpectedExecuteSuperQueryList = []string{
					fmt.Sprintf("SET GLOBAL clone_valid_donor_list = '%s:%d'", env.donorHost, env.donorPort),
				}
				env.mysqld.FetchSuperQueryMap[cloneStatusQuery] = sqltypes.MakeTestResult(
					sqltypes.MakeTestFields("STATE|ERROR_NO|ERROR_MESSAGE", "varchar|varchar|varchar"),
					"In Progress|0|",
				)
				env.mysqld.ExecuteSuperQueryErrorMap = map[string]error{
					cloneCmd: &execError{
						msg:   fmt.Sprintf("ExecuteFetch(%v) failed: Lost connection to MySQL server during query (errno 2013) (sqlstate HY000)", cloneCmd),
						cause: sqlerror.NewSQLError(sqlerror.CRServerLost, sqlerror.SSUnknownSQLState, "Lost connection to MySQL server during query"),
					},
				}
			},
			cancelCtxOnClone: true,
			wantErr:          true,
			wantErrContains:  "context canceled",
			assertResult: func(t *testing.T, env *cloneFromDonorTestEnv) {
				assert.Equal(t, 0, env.mysqld.StartAfterExitCalls)
			},
		},
		{
			name:            "manual restart stops when root ctx is canceled after clone restart",
			cloneFromTablet: "cell1-100",
			setup: func(t *testing.T, env *cloneFromDonorTestEnv) {
				cloneCmd := fmt.Sprintf("CLONE INSTANCE FROM 'clone_user'@'%s':%d IDENTIFIED BY 'password' REQUIRE NO SSL", env.donorHost, env.donorPort)
				env.mysqld.ExpectedExecuteSuperQueryList = []string{
					fmt.Sprintf("SET GLOBAL clone_valid_donor_list = '%s:%d'", env.donorHost, env.donorPort),
				}
				env.mysqld.StartAfterExitTime = time.Minute
				env.mysqld.ExecuteSuperQueryErrorMap = map[string]error{
					cloneCmd: &execError{
						msg:   fmt.Sprintf("ExecuteFetch(%v) failed: Restart server failed (mysqld is not managed by supervisor process). (errno 3707) (sqlstate HY000)", cloneCmd),
						cause: sqlerror.NewSQLError(sqlerror.ERRestartServerFailed, sqlerror.SSUnknownSQLState, "Restart server failed (mysqld is not managed by supervisor process)."),
					},
				}
			},
			mycnf:            &Mycnf{},
			cancelCtxOnClone: true,
			wantErr:          true,
			wantErrContains:  "context canceled",
			assertResult: func(t *testing.T, env *cloneFromDonorTestEnv) {
				assert.Equal(t, 1, env.mysqld.StartAfterExitCalls)
				assert.False(t, env.mysqld.Running)
			},
		},
		{
			name:            "ERRestartServerFailed with remote mysqlctld fails fast",
			cloneFromTablet: "cell1-100",
			setup: func(t *testing.T, env *cloneFromDonorTestEnv) {
				socketFile = "/tmp/mysqlctld.sock"

				cloneCmd := fmt.Sprintf("CLONE INSTANCE FROM 'clone_user'@'%s':%d IDENTIFIED BY 'password' REQUIRE NO SSL", env.donorHost, env.donorPort)
				env.mysqld.ExpectedExecuteSuperQueryList = []string{
					fmt.Sprintf("SET GLOBAL clone_valid_donor_list = '%s:%d'", env.donorHost, env.donorPort),
				}
				env.mysqld.ExecuteSuperQueryErrorMap = map[string]error{
					cloneCmd: &execError{
						msg:   fmt.Sprintf("ExecuteFetch(%v) failed: Restart server failed (mysqld is not managed by supervisor process). (errno 3707) (sqlstate HY000)", cloneCmd),
						cause: sqlerror.NewSQLError(sqlerror.ERRestartServerFailed, sqlerror.SSUnknownSQLState, "Restart server failed (mysqld is not managed by supervisor process)."),
					},
				}
			},
			mycnf:           &Mycnf{},
			wantErr:         true,
			wantErrContains: "manual restart is not supported with --mysqlctl-socket",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			env := createCloneFromDonorTestEnv(t, donorHost, donorPort)

			// Save and restore global flags and config
			oldCloneFromPrimary := cloneFromPrimary
			oldCloneFromTablet := cloneFromTablet
			oldCloneUser := dbconfigs.GlobalDBConfigs.CloneUser
			oldMysqlCloneEnabled := mysqlCloneEnabled
			oldSocketFile := socketFile
			defer func() {
				cloneFromPrimary = oldCloneFromPrimary
				cloneFromTablet = oldCloneFromTablet
				dbconfigs.GlobalDBConfigs.CloneUser = oldCloneUser
				mysqlCloneEnabled = oldMysqlCloneEnabled
				socketFile = oldSocketFile
			}()

			// Set test flag values
			cloneFromPrimary = tc.cloneFromPrimary
			cloneFromTablet = tc.cloneFromTablet
			mysqlCloneEnabled = true

			// Run setup if provided
			if tc.setup != nil {
				tc.setup(t, env)
			}

			ctx := env.ctx

			var cancelCtx context.CancelFunc
			if tc.cancelCtxOnClone {
				ctx, cancelCtx = context.WithCancel(env.ctx)
				t.Cleanup(cancelCtx)
			}

			if tc.cancelCtxOnClone {
				callCount := 0
				oldCallback := env.mysqld.ExecuteSuperQueryListCallback
				env.mysqld.ExecuteSuperQueryListCallback = func() {
					if oldCallback != nil {
						oldCallback()
					}
					callCount++
					if callCount == 2 {
						if tc.mycnf != nil {
							env.mysqld.Running = false
						}
						if cancelCtx != nil {
							cancelCtx()
						}
					}
				}
			}

			// Execute CloneFromDonor
			pos, err := CloneFromDonor(ctx, env.ts, env.mysqld, tc.mycnf, tc.tlsMinVersion,
				env.keyspace, env.shard)

			// Verify results
			if tc.wantErr {
				require.Error(t, err)
				if tc.wantErrContains != "" {
					require.ErrorContains(t, err, tc.wantErrContains)
				}
			} else {
				require.NoError(t, err)
				assert.NotEmpty(t, pos)
			}

			if tc.assertResult != nil {
				tc.assertResult(t, env)
			}
		})
	}
}
