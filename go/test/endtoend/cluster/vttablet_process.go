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

package cluster

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/constants/sidecar"
	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/sqlparser"
)

const vttabletStateTimeout = 60 * time.Second

// VttabletSharedBinlogReader runs the vttablets of a suite with the opt-in
// shared binary log reader, if their binary has the flag. A suite turns it off
// when it compares builds with and without the reader, or when the reader only
// slows it down.
var VttabletSharedBinlogReader = true

// sharedBinlogReaderFlags caches, per vttablet binary, whether it has the
// --vstream-shared-binlog-reader flag.
var sharedBinlogReaderFlags sync.Map

// sharedBinlogReaderFlagTimeout bounds the wait for a vttablet binary's --help,
// since a stand-in binary, as in the unit tests, may not exit on --help.
const sharedBinlogReaderFlagTimeout = 10 * time.Second

// hasSharedBinlogReaderFlag reports whether the vttablet binary has the
// --vstream-shared-binlog-reader flag. The upgrade and downgrade tests run
// earlier releases, which refuse it. A binary gets the flag only if its --help
// output lists it within sharedBinlogReaderFlagTimeout.
func hasSharedBinlogReaderFlag(binary string) bool {
	if has, ok := sharedBinlogReaderFlags.Load(binary); ok {
		return has.(bool)
	}
	ctx, cancel := context.WithTimeout(context.Background(), sharedBinlogReaderFlagTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, "--help")
	// Don't wait on output pipes that a child of the binary still holds once the
	// binary has exited or been killed.
	cmd.WaitDelay = time.Second
	help, err := cmd.CombinedOutput()
	if err != nil {
		log.Error("Failed to read the flags of the vttablet binary", slog.String("binary", binary), slog.Any("error", err))
	}
	has := bytes.Contains(help, []byte("--vstream-shared-binlog-reader"))
	sharedBinlogReaderFlags.Store(binary, has)
	return has
}

// VttabletProcess is a generic handle for a running vttablet .
// It can be spawned manually
type VttabletProcess struct {
	VtProcess
	FileToLogQueries            string
	TabletUID                   int
	TabletPath                  string
	Cell                        string
	Port                        int
	GrpcPort                    int
	Shard                       string
	LogDir                      string
	ErrorLog                    string
	TabletHostname              string
	Keyspace                    string
	TabletType                  string
	HealthCheckInterval         int
	BackupStorageImplementation string
	FileBackupStorageRoot       string
	ServiceMap                  string
	VtctldAddress               string
	Directory                   string
	VerifyURL                   string
	QueryzURL                   string
	StatusDetailsURL            string
	SupportsBackup              bool
	ExplicitServingStatus       bool
	ServingStatus               string
	DbName                      string
	DbPassword                  string
	DbPort                      int
	DbFlavor                    string
	Charset                     string
	ConsolidationsURL           string
	IsPrimary                   bool

	// Extra Args to be set before starting the vttablet process
	ExtraArgs []string

	proc *exec.Cmd
	exit chan error
}

// Setup starts vttablet process with required arguements
func (vttablet *VttabletProcess) Setup() (err error) {
	vttablet.proc = exec.Command(
		vttablet.Binary,
		"--topo-implementation", vttablet.TopoImplementation,
		"--topo-global-server-address", vttablet.TopoGlobalAddress,
		"--topo-global-root", vttablet.TopoGlobalRoot,
		"--log-queries-to-file", vttablet.FileToLogQueries,
		"--tablet-path", vttablet.TabletPath,
		"--port", strconv.Itoa(vttablet.Port),
		"--grpc-port", strconv.Itoa(vttablet.GrpcPort),
		"--init-shard", vttablet.Shard,
		"--tablet-hostname", vttablet.TabletHostname,
		"--init-keyspace", vttablet.Keyspace,
		"--init-tablet-type", vttablet.TabletType,
		"--health-check-interval", fmt.Sprintf("%ds", vttablet.HealthCheckInterval),
		"--enable-replication-reporter",
		"--backup-storage-implementation", vttablet.BackupStorageImplementation,
		"--file-backup-storage-root", vttablet.FileBackupStorageRoot,
		"--service-map", vttablet.ServiceMap,
		"--db-charset", vttablet.Charset,
		"--bind-address", "127.0.0.1",
		"--grpc-bind-address", "127.0.0.1",
	)

	vttablet.proc.Args = append(vttablet.proc.Args, "--log-format", "text")

	if *isCoverage {
		vttablet.proc.Args = append(vttablet.proc.Args, "--test.coverprofile="+getCoveragePath("vttablet.out"))
	}
	if *PerfTest {
		vttablet.proc.Args = append(vttablet.proc.Args, "--pprof", "cpu,waitSig,path=vttablet_pprof_"+vttablet.Name)
	}

	if vttablet.SupportsBackup {
		vttablet.proc.Args = append(vttablet.proc.Args, "--restore-from-backup")
	}
	if vttablet.DbFlavor != "" {
		vttablet.proc.Args = append(vttablet.proc.Args, "--db-flavor="+vttablet.DbFlavor)
	}
	// ExtraArgs come after the flag, so a test can turn it off.
	if VttabletSharedBinlogReader && hasSharedBinlogReaderFlag(vttablet.Binary) {
		vttablet.proc.Args = append(vttablet.proc.Args, "--vstream-shared-binlog-reader")
	}

	vttablet.proc.Args = append(vttablet.proc.Args, vttablet.ExtraArgs...)
	fname := path.Join(vttablet.LogDir, vttablet.TabletPath+"-vttablet-stderr.txt")
	errFile, _ := os.Create(fname)
	vttablet.proc.Stderr = errFile
	vttablet.ErrorLog = errFile.Name()

	vttablet.proc.Env = append(vttablet.proc.Env, os.Environ()...)
	vttablet.proc.Env = append(vttablet.proc.Env, DefaultVttestEnv)

	log.Info(fmt.Sprintf("Running vttablet with command: %v", strings.Join(vttablet.proc.Args, " ")))

	err = vttablet.proc.Start()
	if err != nil {
		return
	}

	vttablet.DbName = "vt_" + vttablet.Keyspace

	// The waiter captures this process and channel: TearDown returns once it
	// receives the exit result, and a restart then replaces both fields, so
	// the waiter must not read them again when it closes the channel.
	proc, exit := vttablet.proc, make(chan error)
	vttablet.exit = exit
	go func() {
		exit <- proc.Wait()
		close(exit)
	}()

	if vttablet.ServingStatus != "" {
		// If the tablet has an explicit serving status we use the serving status
		// otherwise we wait for any serving status to show up in the healthcheck.
		var servingStatus []string
		if vttablet.ExplicitServingStatus {
			servingStatus = append(servingStatus, vttablet.ServingStatus)
		} else {
			servingStatus = append(servingStatus, "SERVING", "NOT_SERVING")
		}
		if err = vttablet.WaitForTabletStatuses(servingStatus); err != nil {
			errFileContent, _ := os.ReadFile(fname)
			if errFileContent != nil {
				log.Info(fmt.Sprintf("vttablet error:\n%s\n", string(errFileContent)))
			}
			return fmt.Errorf("process '%s' timed out after 10s (err: %s)", vttablet.Name, err)
		}
	}
	return nil
}

// GetStatus returns /debug/status endpoint result
func (vttablet *VttabletProcess) GetStatus() string {
	URL := fmt.Sprintf("http://%s:%d/debug/status", vttablet.TabletHostname, vttablet.Port)
	resp, err := http.Get(URL)
	if err != nil {
		return ""
	}
	defer resp.Body.Close()
	if resp.StatusCode == 200 {
		respByte, _ := io.ReadAll(resp.Body)
		return string(respByte)
	}
	return ""
}

// GetVars gets the debug vars as map
func (vttablet *VttabletProcess) GetVars() map[string]any {
	resp, err := http.Get(vttablet.VerifyURL)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()

	if resp.StatusCode == 200 {
		resultMap := make(map[string]any)
		respByte, _ := io.ReadAll(resp.Body)
		err := json.Unmarshal(respByte, &resultMap)
		if err != nil {
			return nil
		}
		return resultMap
	}
	return nil
}

// GetStatusDetails gets the status details
func (vttablet *VttabletProcess) GetStatusDetails() string {
	resp, err := http.Get(vttablet.StatusDetailsURL)
	if err != nil {
		return fmt.Sprintf("Status details failed: %v", err.Error())
	}
	defer resp.Body.Close()

	respByte, _ := io.ReadAll(resp.Body)
	return string(respByte)
}

// GetConsolidations gets consolidations
func (vttablet *VttabletProcess) GetConsolidations() (map[string]int, error) {
	resp, err := http.Get(vttablet.ConsolidationsURL)
	if err != nil {
		return nil, fmt.Errorf("failed to get consolidations: %v", err)
	}
	defer resp.Body.Close()

	result := make(map[string]int)

	scanner := bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		line := scanner.Text()
		splits := strings.SplitN(line, ":", 2)
		if len(splits) != 2 {
			return nil, fmt.Errorf("failed to split consolidations line: %v", err)
		}
		// Discard "Length: [N]" lines.
		if splits[0] == "Length" {
			continue
		}
		countS := splits[0]
		countI, err := strconv.Atoi(countS)
		if err != nil {
			return nil, fmt.Errorf("failed to parse consolidations count: %v", err)
		}
		result[strings.TrimSpace(splits[1])] = countI
	}
	if err := scanner.Err(); err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("failed to read consolidations: %v", err)
	}

	return result, nil
}

// WaitForStatus waits till desired status of tablet is reached
func (vttablet *VttabletProcess) WaitForStatus(status string, howLong time.Duration) bool {
	ticker := time.NewTicker(howLong)
	for range ticker.C {
		if vttablet.GetTabletStatus() == status {
			return true
		}
	}
	return false
}

// GetTabletStatus returns the tablet state as seen in /debug/vars TabletStateName
func (vttablet *VttabletProcess) GetTabletStatus() string {
	resultMap := vttablet.GetVars()
	if resultMap != nil {
		return reflect.ValueOf(resultMap["TabletStateName"]).String()
	}
	return ""
}

// GetTabletType returns the tablet type as seen in /debug/vars TabletType
func (vttablet *VttabletProcess) GetTabletType() string {
	resultMap := vttablet.GetVars()
	if resultMap != nil {
		return reflect.ValueOf(resultMap["TabletType"]).String()
	}
	return ""
}

// WaitForTabletStatus waits for one of the expected statuses to be reached
func (vttablet *VttabletProcess) WaitForTabletStatus(expectedStatus string) error {
	return vttablet.WaitForTabletStatusesForTimeout([]string{expectedStatus}, vttabletStateTimeout)
}

// WaitForTabletStatuses waits for one of expected statuses is reached
func (vttablet *VttabletProcess) WaitForTabletStatuses(expectedStatuses []string) error {
	return vttablet.WaitForTabletStatusesForTimeout(expectedStatuses, vttabletStateTimeout)
}

// WaitForTabletTypes waits for one of expected statuses is reached
func (vttablet *VttabletProcess) WaitForTabletTypes(expectedTypes []string) error {
	return vttablet.WaitForTabletTypesForTimeout(expectedTypes, vttabletStateTimeout)
}

// WaitForTabletStatusesForTimeout waits till the tablet reaches to any of the provided statuses
func (vttablet *VttabletProcess) WaitForTabletStatusesForTimeout(expectedStatuses []string, timeout time.Duration) error {
	waitUntil := time.Now().Add(timeout)
	var status string
	for time.Now().Before(waitUntil) {
		status = vttablet.GetTabletStatus()
		if contains(expectedStatuses, status) {
			return nil
		}
		select {
		case err := <-vttablet.exit:
			errBytes, ferr := os.ReadFile(vttablet.ErrorLog)
			if ferr == nil {
				log.Error("vttablet error log contents:\n" + string(errBytes))
			} else {
				log.Error(fmt.Sprintf("Failed to read the vttablet error log file %q: %v", vttablet.ErrorLog, ferr))
			}
			return fmt.Errorf("process '%s' exited prematurely (err: %s)", vttablet.Name, err)
		default:
			time.Sleep(300 * time.Millisecond)
		}
	}
	return fmt.Errorf("Vttablet %s, current status = %s, expected status [%s] not reached, details: %v",
		vttablet.TabletPath, status, strings.Join(expectedStatuses, ","), vttablet.GetStatusDetails())
}

// WaitForTabletTypesForTimeout waits till the tablet reaches to any of the provided types
func (vttablet *VttabletProcess) WaitForTabletTypesForTimeout(expectedTypes []string, timeout time.Duration) error {
	waitUntil := time.Now().Add(timeout)
	var tabletType string
	for time.Now().Before(waitUntil) {
		tabletType = vttablet.GetTabletType()
		if contains(expectedTypes, tabletType) {
			return nil
		}
		select {
		case err := <-vttablet.exit:
			return fmt.Errorf("process '%s' exited prematurely (err: %s)", vttablet.Name, err)
		default:
			time.Sleep(300 * time.Millisecond)
		}
	}
	return fmt.Errorf("Vttablet %s, current type = %s, expected type [%s] not reached, status details: %v",
		vttablet.TabletPath, tabletType, strings.Join(expectedTypes, ","), vttablet.GetStatusDetails())
}

func contains(arr []string, str string) bool {
	return slices.Contains(arr, str)
}

// WaitForBinLogPlayerCount waits till binlog player count var matches
func (vttablet *VttabletProcess) WaitForBinLogPlayerCount(expectedCount int) error {
	timeout := time.Now().Add(vttabletStateTimeout)
	for time.Now().Before(timeout) {
		if vttablet.getVReplStreamCount() == strconv.Itoa(expectedCount) {
			return nil
		}
		select {
		case err := <-vttablet.exit:
			return fmt.Errorf("process '%s' exited prematurely (err: %s)", vttablet.Name, err)
		default:
			time.Sleep(300 * time.Millisecond)
		}
	}
	return fmt.Errorf("vttablet %s, expected status not reached", vttablet.TabletPath)
}

// WaitForBinlogServerState wait for the tablet's binlog server to be in the provided state.
func (vttablet *VttabletProcess) WaitForBinlogServerState(expectedStatus string) error {
	ctx, cancel := context.WithTimeout(context.Background(), vttabletStateTimeout)
	defer cancel()
	t := time.NewTicker(300 * time.Millisecond)
	defer t.Stop()
	for {
		if vttablet.getVarValue("UpdateStreamState") == expectedStatus {
			return nil
		}
		select {
		case err := <-vttablet.exit:
			return fmt.Errorf("process '%s' exited prematurely (err: %s)", vttablet.Name, err)
		case <-ctx.Done():
			return fmt.Errorf("vttablet %s, expected status of %s not reached before timeout of %v",
				vttablet.TabletPath, expectedStatus, vttabletStateTimeout)
		case <-t.C:
		}
	}
}

func (vttablet *VttabletProcess) getVReplStreamCount() string {
	return vttablet.getVarValue("VReplicationStreamCount")
}

func (vttablet *VttabletProcess) getVarValue(keyname string) string {
	resultMap := vttablet.GetVars()
	object := reflect.ValueOf(resultMap[keyname])
	return fmt.Sprintf("%v", object)
}

// TearDown shuts down the running vttablet service and fails after a timeout
func (vttablet *VttabletProcess) TearDown() error {
	return vttablet.TearDownWithTimeout(vttabletStateTimeout)
}

func (vttablet *VttabletProcess) Stop() {
	if vttablet.proc == nil || vttablet.exit == nil {
		return
	}
	vttablet.proc.Process.Signal(syscall.SIGSTOP)
}

func (vttablet *VttabletProcess) Resume() {
	if vttablet.proc == nil || vttablet.exit == nil {
		return
	}
	vttablet.proc.Process.Signal(syscall.SIGCONT)
}

// Kill shuts down the running vttablet service immediately.
func (vttablet *VttabletProcess) Kill() error {
	if vttablet.proc == nil || vttablet.exit == nil {
		return nil
	}
	vttablet.proc.Process.Kill()
	err := <-vttablet.exit
	vttablet.proc = nil
	return err
}

// Exited returns a channel that receives the exit result of the process that
// Setup started last, and is then closed.
func (vttablet *VttabletProcess) Exited() <-chan error {
	return vttablet.exit
}

// TearDownWithTimeout shuts down the running vttablet service and fails once the given
// duration has elapsed.
func (vttablet *VttabletProcess) TearDownWithTimeout(timeout time.Duration) error {
	if vttablet.proc == nil || vttablet.exit == nil {
		return nil
	}
	// Attempt graceful shutdown with SIGTERM first
	vttablet.proc.Process.Signal(syscall.SIGTERM)

	select {
	case <-vttablet.exit:
		vttablet.proc = nil
		return nil

	case <-time.After(timeout):
		return vttablet.Kill()
	}
}

// CreateDB creates the database for keyspace
func (vttablet *VttabletProcess) CreateDB(keyspace string) error {
	if vttablet.DbName == "" {
		vttablet.DbName = "vt_" + keyspace
	}
	_, _ = vttablet.QueryTablet("drop database IF EXISTS "+vttablet.DbName, keyspace, false)
	_, err := vttablet.QueryTablet("create database IF NOT EXISTS "+vttablet.DbName, keyspace, false)
	return err
}

// QueryTablet lets you execute a query in this tablet and get the result
func (vttablet *VttabletProcess) QueryTablet(query string, keyspace string, useDb bool) (*sqltypes.Result, error) {
	return vttablet.QueryTabletWithContext(context.Background(), query, keyspace, useDb)
}

// QueryTabletWithContext is QueryTablet bounded by the given context: it
// bounds connection establishment, and once the context is done the
// connection is closed, which fails a query still executing, and the
// context's error is returned instead of the query being retried.
func (vttablet *VttabletProcess) QueryTabletWithContext(ctx context.Context, query string, keyspace string, useDb bool) (*sqltypes.Result, error) {
	conn, err := vttablet.TabletConnWithContext(ctx, keyspace, useDb)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, conn.Close)
	defer stop()
	return executeQueryWithContext(ctx, conn, query)
}

// MultiQueryTablet lets you execute a query in this tablet and get the result
func (vttablet *VttabletProcess) MultiQueryTablet(sql string, keyspace string, useDb bool) error {
	conn, err := vttablet.TabletConn(keyspace, useDb)
	if err != nil {
		return err
	}
	defer conn.Close()
	return executeMultiQuery(conn, sql)
}

// SemiSyncExtensionLoaded returns what type of semi-sync extension is loaded
func (vttablet *VttabletProcess) SemiSyncExtensionLoaded() (mysql.SemiSyncType, error) {
	conn, err := vttablet.TabletConn("", false)
	if err != nil {
		return mysql.SemiSyncTypeUnknown, err
	}
	defer conn.Close()
	return conn.SemiSyncExtensionLoaded()
}

// DisableSemiSyncCommand returns the command to disable semi-sync on both the
// source and replica side, or an empty string when no semi-sync extension is
// loaded.
func (vttablet *VttabletProcess) DisableSemiSyncCommand() (string, error) {
	conn, err := vttablet.TabletConn("", false)
	if err != nil {
		return "", err
	}
	defer conn.Close()
	semiSyncType, err := conn.SemiSyncExtensionLoaded()
	if err != nil {
		return "", err
	}
	switch semiSyncType {
	case mysql.SemiSyncTypeSource:
		return "SET GLOBAL rpl_semi_sync_source_enabled = false, GLOBAL rpl_semi_sync_replica_enabled = false", nil
	case mysql.SemiSyncTypeMaster:
		return "SET GLOBAL rpl_semi_sync_master_enabled = false, GLOBAL rpl_semi_sync_slave_enabled = false", nil
	default:
		return "", nil
	}
}

// ResetBinaryLogsCommand returns the commands to reset binary logs
func (vttablet *VttabletProcess) ResetBinaryLogsCommand() (string, error) {
	conn, err := vttablet.TabletConn("", false)
	if err != nil {
		return "", err
	}
	defer conn.Close()
	return conn.ResetBinaryLogsCommand(), nil
}

// QueryTabletMultiple lets you execute multiple queries -- without any
// results -- against the tablet.
func (vttablet *VttabletProcess) QueryTabletMultiple(queries []string, keyspace string, useDb bool) error {
	conn, err := vttablet.TabletConn(keyspace, useDb)
	if err != nil {
		return err
	}
	defer conn.Close()

	for _, query := range queries {
		log.Info(fmt.Sprintf("Executing query %s (on %s)", query, vttablet.Name))
		_, err := executeQuery(conn, query)
		if err != nil {
			return err
		}
	}
	return nil
}

// TabletConn opens a MySQL connection on this tablet
func (vttablet *VttabletProcess) TabletConn(keyspace string, useDb bool) (*mysql.Conn, error) {
	return vttablet.TabletConnWithContext(context.Background(), keyspace, useDb)
}

// TabletConnWithContext opens a MySQL connection on this tablet under the
// given context, so that a caller's deadline bounds connection establishment.
func (vttablet *VttabletProcess) TabletConnWithContext(ctx context.Context, keyspace string, useDb bool) (*mysql.Conn, error) {
	if !useDb {
		keyspace = ""
	}
	dbParams := NewConnParams(vttablet.DbPort, vttablet.DbPassword, path.Join(vttablet.Directory, "mysql.sock"), keyspace)
	return mysql.Connect(ctx, &dbParams)
}

func (vttablet *VttabletProcess) defaultConn(dbname string) (*mysql.Conn, error) {
	dbParams := mysql.ConnParams{
		Uname:      "vt_dba",
		UnixSocket: path.Join(vttablet.Directory, "mysql.sock"),
		DbName:     dbname,
	}
	if vttablet.DbPassword != "" {
		dbParams.Pass = vttablet.DbPassword
	}
	return vttablet.conn(&dbParams)
}

func (vttablet *VttabletProcess) conn(dbParams *mysql.ConnParams) (*mysql.Conn, error) {
	ctx := context.Background()
	return mysql.Connect(ctx, dbParams)
}

// QueryTabletWithDB lets you execute query on a specific DB in this tablet and get the result
func (vttablet *VttabletProcess) QueryTabletWithDB(query string, dbname string) (*sqltypes.Result, error) {
	conn, err := vttablet.defaultConn(dbname)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return executeQuery(conn, query)
}

// MultiQueryTabletWithDB lets you execute multiple queries on a specific DB in this tablet.
func (vttablet *VttabletProcess) MultiQueryTabletWithDB(query string, dbname string) error {
	conn, err := vttablet.defaultConn(dbname)
	if err != nil {
		return err
	}
	defer conn.Close()
	return executeMultiQuery(conn, query)
}

// executeQuery will retry the query up to 10 times with a small sleep in between each try.
// This allows the tests to be more robust in the face of transient failures.
func executeQuery(dbConn *mysql.Conn, query string) (*sqltypes.Result, error) {
	return executeQueryWithContext(context.Background(), dbConn, query)
}

// executeQueryWithContext is executeQuery that stops retrying, and returns
// the context's error, once the context is done.
func executeQueryWithContext(ctx context.Context, dbConn *mysql.Conn, query string) (*sqltypes.Result, error) {
	var (
		err    error
		result *sqltypes.Result
	)
	retries := 10
	retryDelay := 1 * time.Second
	for i := range retries {
		if i > 0 {
			// We only audit from 2nd attempt and onwards, otherwise this is just too verbose.
			log.Info(fmt.Sprintf("Executing query %s (attempt %d of %d)", query, (i + 1), retries))
		}
		result, err = dbConn.ExecuteFetch(query, 10000, true)
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		select {
		case <-time.After(retryDelay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	return result, err
}

// executeMultiQuery will retry the given multi query up to 10 times with a small sleep in between each try.
// This allows the tests to be more robust in the face of transient failures.
func executeMultiQuery(dbConn *mysql.Conn, query string) (err error) {
	// This is the only helper here that sends a batch, so it is the one that
	// asks for the capability rather than every connection the tests open. Both
	// callers close the connection when they return, so it never outlives the
	// batch it was needed for.
	if err := dbConn.SetMultiStatements(true); err != nil {
		return err
	}

	retries := 10
	retryDelay := 1 * time.Second
	for i := range retries {
		if i > 0 {
			// We only audit from 2nd attempt and onwards, otherwise this is just too verbose.
			log.Info(fmt.Sprintf("Executing query %s (attempt %d of %d)", query, (i + 1), retries))
		}
		err = dbConn.ExecuteFetchMultiDrain(query)
		if err == nil {
			break
		}
		time.Sleep(retryDelay)
	}

	return err
}

// GetDBVar returns first matching database variable's value
func (vttablet *VttabletProcess) GetDBVar(varName string, ksName string) (string, error) {
	return vttablet.getDBSystemValues("variables", varName, ksName)
}

// GetDBStatus returns first matching database variable's value
func (vttablet *VttabletProcess) GetDBStatus(status string, ksName string) (string, error) {
	return vttablet.getDBSystemValues("status", status, ksName)
}

func (vttablet *VttabletProcess) getDBSystemValues(placeholder string, value string, ksName string) (string, error) {
	output, err := vttablet.QueryTablet(fmt.Sprintf("show %s like '%s'", placeholder, value), ksName, true)
	if err != nil || output.Rows == nil {
		return "", err
	}
	if len(output.Rows) > 0 {
		return output.Rows[0][1].ToString(), nil
	}
	return "", nil
}

// WaitForVReplicationToCatchup waits for "workflow" to finish copying
func (vttablet *VttabletProcess) WaitForVReplicationToCatchup(t testing.TB, workflow, database string, sidecarDBName string, duration time.Duration) {
	t.Helper()
	if sidecarDBName == "" {
		sidecarDBName = sidecar.DefaultName
	}
	// Escape it if/as needed
	ics := sqlparser.NewIdentifierCS(sidecarDBName)
	sdbi := sqlparser.String(ics)
	queries := [3]string{
		sqlparser.BuildParsedQuery(`select count(*) from %s.vreplication where workflow = "%s" and db_name = "%s" and pos = ''`,
			sdbi, workflow, database).Query,
		sqlparser.BuildParsedQuery("select count(*) from information_schema.tables where table_schema='%s' and table_name='copy_state' limit 1", sidecarDBName).Query,
		sqlparser.BuildParsedQuery(`select count(*) from %s.copy_state where vrepl_id in (select id from %s.vreplication where workflow = "%s" and db_name = "%s" )`,
			sdbi, sdbi, workflow, database).Query,
	}
	results := [3]string{"[INT64(0)]", "[INT64(1)]", "[INT64(0)]"}

	conn, err := vttablet.defaultConn("")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	var lastChecked time.Time
	for ind, query := range queries {
		waitDuration := 500 * time.Millisecond
		for duration > 0 {
			log.Info(fmt.Sprintf("Executing query %s on %s", query, vttablet.TabletPath))
			lastChecked = time.Now()
			qr, err := executeQuery(conn, query)
			if err != nil {
				t.Fatal(err)
			}
			if qr != nil && qr.Rows != nil && len(qr.Rows) > 0 && fmt.Sprintf("%v", qr.Rows[0]) == string(results[ind]) {
				break
			} else {
				log.Info(fmt.Sprintf("In WaitForVReplicationToCatchup: %s %+v", query, qr.Rows))
			}
			time.Sleep(waitDuration)
			duration -= waitDuration
		}
		if duration <= 0 {
			t.Fatalf("WaitForVReplicationToCatchup timed out for workflow %s, keyspace %s", workflow, database)
		}
	}
	log.Info(fmt.Sprintf("WaitForVReplicationToCatchup succeeded at %v", lastChecked))
}

// BulkLoad performs a bulk load of rows into a given vttablet.
func (vttablet *VttabletProcess) BulkLoad(t testing.TB, db, table string, bulkInsert func(io.Writer)) {
	tmpbulk, err := os.CreateTemp(path.Join(vttablet.Directory, "tmp"), "bulk_load")
	if err != nil {
		t.Fatalf("failed to create tmp file for loading: %v", err)
	}
	defer os.Remove(tmpbulk.Name())

	log.Info(fmt.Sprintf("create temporary file for bulk loading %q", tmpbulk.Name()))
	bufStart := time.Now()

	bulkBuffer := bufio.NewWriter(tmpbulk)
	bulkInsert(bulkBuffer)
	bulkBuffer.Flush()

	pos, _ := tmpbulk.Seek(0, 1)
	bufFinish := time.Now()
	log.Info(fmt.Sprintf("bulk loading %d bytes from %q...", pos, tmpbulk.Name()))

	if err := tmpbulk.Close(); err != nil {
		t.Fatal(err)
	}

	conn, err := vttablet.defaultConn("vt_" + db)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	query := fmt.Sprintf("LOAD DATA INFILE '%s' INTO TABLE `%s` FIELDS TERMINATED BY ',' ENCLOSED BY '\"'", tmpbulk.Name(), table)
	_, err = executeQuery(conn, query)
	if err != nil {
		t.Fatal(err)
	}

	end := time.Now()
	log.Info(fmt.Sprintf("bulk insert successful (write tmp file = %v, mysql bulk load = %v, total = %v", bufFinish.Sub(bufStart), end.Sub(bufFinish), end.Sub(bufStart)))
}

// IsShutdown returns whether a vttablet is shutdown or not
func (vttablet *VttabletProcess) IsShutdown() bool {
	return vttablet.proc == nil
}

// ConfirmDataDirHasNoGlobalPerms confirms that no files in the tablet's data directory
// have any global/world/other permissions enabled.
func (vttablet *VttabletProcess) ConfirmDataDirHasNoGlobalPerms(t *testing.T) {
	datadir := vttablet.Directory
	if _, err := os.Stat(datadir); errors.Is(err, os.ErrNotExist) {
		t.Logf("Data directory %s no longer exists, skipping permissions check", datadir)
		return
	}

	allowedFiles := []string{
		// These are intentionally created with the world/other read bit set by mysqld itself
		// during the --initialize[-insecure] step.
		// See: https://dev.mysql.com/doc/mysql-security-excerpt/en/creating-ssl-rsa-files-using-mysql.html
		// "On Unix and Unix-like systems, the file access mode is 644 for certificate files
		// (that is, world readable) and 600 for key files (that is, accessible only by the
		// account that runs the server)."
		path.Join("data", "ca.pem"),
		path.Join("data", "client-cert.pem"),
		path.Join("data", "public_key.pem"),
		path.Join("data", "server-cert.pem"),
		// The domain socket must have global perms for anyone to use it.
		"mysql.sock",
		// These files are created by xtrabackup.
		path.Join("tmp", "xtrabackup_checkpoints"),
		path.Join("tmp", "xtrabackup_info"),
	}

	var matches []string
	fsys := os.DirFS(datadir)
	err := fs.WalkDir(fsys, ".", func(p string, d fs.DirEntry, _ error) error {
		// first check if the file should be skipped
		for _, name := range allowedFiles {
			if strings.HasSuffix(p, name) {
				return nil
			}
		}

		info, err := d.Info()
		if err != nil {
			return err
		}

		// check if any global bit is on the filemode
		if info.Mode()&0o007 != 0 {
			matches = append(matches, fmt.Sprintf(
				"%s (%s)",
				path.Join(datadir, p),
				info.Mode(),
			))
		}
		return nil
	})

	require.NoError(t, err, "Error walking directory")
	require.Empty(t, matches, "Found files with global permissions: %s\n", strings.Join(matches, "\n"))
}

// VttabletProcessInstance returns a VttabletProcess handle for vttablet process
// configured with the given Config.
// The process must be manually started by calling setup()
func VttabletProcessInstance(port, grpcPort, tabletUID int, cell, shard, keyspace string, vtctldPort int, tabletType string, topoPort int, hostname, tmpDirectory string, extraArgs []string, charset string) *VttabletProcess {
	base := VtProcessInstance("vttablet", "vttablet", topoPort, hostname)
	vttablet := &VttabletProcess{
		VtProcess:                   base,
		FileToLogQueries:            path.Join(tmpDirectory, fmt.Sprintf("/vt_%010d_querylog.txt", tabletUID)),
		Directory:                   path.Join(os.Getenv("VTDATAROOT"), fmt.Sprintf("/vt_%010d", tabletUID)),
		Cell:                        cell,
		TabletPath:                  fmt.Sprintf("%s-%010d", cell, tabletUID),
		ServiceMap:                  "grpc-queryservice,grpc-tabletmanager,grpc-updatestream,grpc-throttler",
		LogDir:                      tmpDirectory,
		Shard:                       shard,
		TabletHostname:              hostname,
		Keyspace:                    keyspace,
		TabletType:                  "replica",
		HealthCheckInterval:         5,
		Port:                        port,
		GrpcPort:                    grpcPort,
		VtctldAddress:               fmt.Sprintf("http://%s:%d", hostname, vtctldPort),
		ExtraArgs:                   extraArgs,
		SupportsBackup:              true,
		ServingStatus:               "NOT_SERVING",
		BackupStorageImplementation: "file",
		FileBackupStorageRoot:       path.Join(os.Getenv("VTDATAROOT"), "/backups"),
		TabletUID:                   tabletUID,
		Charset:                     charset,
	}

	if tabletType == "rdonly" {
		vttablet.TabletType = tabletType
	}
	vttablet.VerifyURL = fmt.Sprintf("http://%s:%d/debug/vars", hostname, port)
	vttablet.QueryzURL = fmt.Sprintf("http://%s:%d/queryz", hostname, port)
	vttablet.StatusDetailsURL = fmt.Sprintf("http://%s:%d/debug/status_details", hostname, port)
	vttablet.ConsolidationsURL = fmt.Sprintf("http://%s:%d/debug/consolidations", hostname, port)

	return vttablet
}
