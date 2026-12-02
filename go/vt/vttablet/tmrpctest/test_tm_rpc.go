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

package tmrpctest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"vitess.io/vitess/go/mysql/replication"

	"vitess.io/vitess/go/protoutil"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/hook"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/mysqlctl/tmutils"
	"vitess.io/vitess/go/vt/vttablet/tabletmanager"
	"vitess.io/vitess/go/vt/vttablet/tmclient"

	querypb "vitess.io/vitess/go/vt/proto/query"
	replicationdatapb "vitess.io/vitess/go/vt/proto/replicationdata"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
)

// fakeRPCTM implements tabletmanager.RPCTM and fills in all
// possible values in all APIs
type fakeRPCTM struct {
	t      testing.TB
	panics bool
	// slow if true will let Ping() sleep and effectively not respond to an RPC.
	slow bool
	// mu guards accesses of "slow".
	mu sync.Mutex
}

func (fra *fakeRPCTM) CreateVReplicationWorkflow(ctx context.Context, req *tabletmanagerdatapb.CreateVReplicationWorkflowRequest) (*tabletmanagerdatapb.CreateVReplicationWorkflowResponse, error) {
	// TODO implement me
	panic("implement me")
}

func (fra *fakeRPCTM) DeleteTableData(ctx context.Context, req *tabletmanagerdatapb.DeleteTableDataRequest) (*tabletmanagerdatapb.DeleteTableDataResponse, error) {
	// TODO implement me
	panic("implement me")
}

func (fra *fakeRPCTM) DeleteVReplicationWorkflow(ctx context.Context, req *tabletmanagerdatapb.DeleteVReplicationWorkflowRequest) (*tabletmanagerdatapb.DeleteVReplicationWorkflowResponse, error) {
	// TODO implement me
	panic("implement me")
}

func (fra *fakeRPCTM) HasVReplicationWorkflows(ctx context.Context, req *tabletmanagerdatapb.HasVReplicationWorkflowsRequest) (*tabletmanagerdatapb.HasVReplicationWorkflowsResponse, error) {
	// TODO implement me
	panic("implement me")
}

func (fra *fakeRPCTM) ReadVReplicationWorkflows(ctx context.Context, req *tabletmanagerdatapb.ReadVReplicationWorkflowsRequest) (*tabletmanagerdatapb.ReadVReplicationWorkflowsResponse, error) {
	// TODO implement me
	panic("implement me")
}

func (fra *fakeRPCTM) ReadVReplicationWorkflow(ctx context.Context, req *tabletmanagerdatapb.ReadVReplicationWorkflowRequest) (*tabletmanagerdatapb.ReadVReplicationWorkflowResponse, error) {
	// TODO implement me
	panic("implement me")
}

func (fra *fakeRPCTM) UpdateVReplicationWorkflow(ctx context.Context, req *tabletmanagerdatapb.UpdateVReplicationWorkflowRequest) (*tabletmanagerdatapb.UpdateVReplicationWorkflowResponse, error) {
	// TODO implement me
	panic("implement me")
}

func (fra *fakeRPCTM) UpdateVReplicationWorkflows(ctx context.Context, req *tabletmanagerdatapb.UpdateVReplicationWorkflowsRequest) (*tabletmanagerdatapb.UpdateVReplicationWorkflowsResponse, error) {
	// TODO implement me
	panic("implement me")
}

func (fra *fakeRPCTM) UpdateSequenceTables(ctx context.Context, req *tabletmanagerdatapb.UpdateSequenceTablesRequest) (*tabletmanagerdatapb.UpdateSequenceTablesResponse, error) {
	// TODO implement me
	panic("implement me")
}

func (fra *fakeRPCTM) GetMaxValueForSequences(ctx context.Context, req *tabletmanagerdatapb.GetMaxValueForSequencesRequest) (*tabletmanagerdatapb.GetMaxValueForSequencesResponse, error) {
	// TODO implement me
	panic("implement me")
}

func (fra *fakeRPCTM) ResetSequences(ctx context.Context, tables []string) error {
	// TODO implement me
	panic("implement me")
}

func (fra *fakeRPCTM) ValidateVReplicationPermissions(ctx context.Context, req *tabletmanagerdatapb.ValidateVReplicationPermissionsRequest) (*tabletmanagerdatapb.ValidateVReplicationPermissionsResponse, error) {
	// TODO implement me
	panic("implement me")
}

func (fra *fakeRPCTM) VDiff(ctx context.Context, req *tabletmanagerdatapb.VDiffRequest) (*tabletmanagerdatapb.VDiffResponse, error) {
	// TODO implement me
	panic("implement me")
}

func (fra *fakeRPCTM) LockTables(ctx context.Context) error {
	panic("implement me")
}

func (fra *fakeRPCTM) UnlockTables(ctx context.Context) error {
	panic("implement me")
}

func (fra *fakeRPCTM) MysqlHostMetrics(ctx context.Context, req *tabletmanagerdatapb.MysqlHostMetricsRequest) (*tabletmanagerdatapb.MysqlHostMetricsResponse, error) {
	// TODO implement me
	panic("implement me")
}

func (fra *fakeRPCTM) setSlow(slow bool) {
	fra.mu.Lock()
	fra.slow = slow
	fra.mu.Unlock()
}

// NewFakeRPCTM returns a fake tabletmanager.RPCTM that's just a mirror.
func NewFakeRPCTM(t testing.TB) tabletmanager.RPCTM {
	return &fakeRPCTM{
		t: t,
	}
}

// The way this test is organized is a repetition of:
// - static test data for a call
// - implementation of the tabletmanager.RPCTM method for fakeRPCTM
// - static test method for the call (client side)
// for each possible method of the interface.
// This makes the implementations all in the same spot.

var protoMessage = reflect.TypeFor[proto.Message]()

func compare(t testing.TB, name string, got, want any) {
	t.Helper()
	typ := reflect.TypeOf(got)
	if reflect.TypeOf(got) != reflect.TypeOf(want) {
		goto fail
	}
	switch {
	case typ.Implements(protoMessage):
		if !proto.Equal(got.(proto.Message), want.(proto.Message)) {
			goto fail
		}
	case typ.Kind() == reflect.Slice && typ.Elem().Implements(protoMessage):
		vx, vy := reflect.ValueOf(got), reflect.ValueOf(want)
		if vx.Len() != vy.Len() {
			goto fail
		}
		for i := 0; i < vx.Len(); i++ {
			if !proto.Equal(vx.Index(i).Interface().(proto.Message), vy.Index(i).Interface().(proto.Message)) {
				goto fail
			}
		}
	default:
		if !reflect.DeepEqual(got, want) {
			goto fail
		}
	}
	return
fail:
	t.Errorf("Unexpected %v:\ngot  %#v\nwant %#v", name, got, want)
}

func compareBool(t testing.TB, name string, got bool) {
	t.Helper()
	if !got {
		t.Errorf("Unexpected %v: got false expected true", name)
	}
}

func compareError(t *testing.T, name string, err error, got, want any) {
	t.Helper()
	if err != nil {
		t.Errorf("%v failed: %v", name, err)
	} else {
		compare(t, name+" result", got, want)
	}
}

var testLogString = "test log"

func logStuff(logger logutil.Logger, count int) {
	for range count {
		logger.Infof(testLogString)
	}
}

func compareLoggedStuff(t *testing.T, name string, stream logutil.EventStream, count int) error {
	t.Helper()
	for i := range count {
		le, err := stream.Recv()
		if err != nil {
			t.Errorf("No logged value for %v/%v", name, i)
			return err
		}
		if le.Value != testLogString {
			t.Errorf("Unexpected log response for %v: got %v expected %v", name, le.Value, testLogString)
		}
	}
	_, err := stream.Recv()
	if err == nil {
		t.Fatalf("log channel wasn't closed for %v", name)
	}
	if err == io.EOF {
		return nil
	}
	return err
}

func expectHandleRPCPanic(t *testing.T, name string, verbose bool, err error) {
	t.Helper()
	expected := fmt.Sprintf("HandleRPCPanic caught panic during %v with verbose %v", name, verbose)
	if err == nil || !strings.Contains(err.Error(), expected) {
		t.Fatalf("Expected a panic error with '%v' but got: %v", expected, err)
	}
}

//
// Various read-only methods
//

func (fra *fakeRPCTM) Ping(ctx context.Context, args string) string {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	fra.mu.Lock()
	slow := fra.slow
	fra.mu.Unlock()
	if slow {
		time.Sleep(time.Minute)
	}
	return args
}

func tmRPCTestPing(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.Ping(ctx, tablet)
	if err != nil {
		t.Errorf("Ping failed: %v", err)
	}
}

func tmRPCTestPingPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.Ping(ctx, tablet)
	expectHandleRPCPanic(t, "Ping", false /*verbose*/, err)
}

// tmRPCTestDialExpiredContext verifies that
// the context returns the right DeadlineExceeded Err() for
// RPCs failed due to an expired context before .Dial().
func tmRPCTestDialExpiredContext(ctx context.Context, t testing.TB, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	// Using a timeout of 0 here such that .Dial() will fail immediately.
	expiredCtx, cancel := context.WithTimeout(ctx, 0)
	defer cancel()
	err := client.Ping(expiredCtx, tablet)
	if err == nil {
		t.Fatal("tmRPCTestDialExpiredContext: RPC with expired context did not fail")
	}
	// The context was already expired when we created it. Here we only verify that it returns the expected error.
	select {
	case <-expiredCtx.Done():
		if err := expiredCtx.Err(); err != context.DeadlineExceeded {
			t.Errorf("tmRPCTestDialExpiredContext: got %v want context.DeadlineExceeded", err)
		}
	default:
		t.Errorf("tmRPCTestDialExpiredContext: context.Done() not closed")
	}
}

// tmRPCTestRPCTimeout verifies that
// the context returns the right DeadlineExceeded Err() for
// RPCs failed due to an expired context during execution.
func tmRPCTestRPCTimeout(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet, fakeTM *fakeRPCTM) {
	// We must use a timeout > 0 such that the context deadline hasn't expired
	// yet in grpctmclient.Client.dial().
	// NOTE: This might still race e.g. when test execution takes too long the
	//       context will be expired in dial() already. In such cases coverage
	//       will be reduced but the test will not flake.
	shortCtx, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
	defer cancel()
	fakeTM.setSlow(true)
	defer func() { fakeTM.setSlow(false) }()
	err := client.Ping(shortCtx, tablet)
	if err == nil {
		t.Fatal("tmRPCTestRPCTimeout: RPC with expired context did not fail")
	}
	select {
	case <-shortCtx.Done():
		if err := shortCtx.Err(); err != context.DeadlineExceeded {
			t.Errorf("tmRPCTestRPCTimeout: got %v want context.DeadlineExceeded", err)
		}
	case <-time.After(time.Second):
		t.Errorf("tmRPCTestRPCTimeout: context.Done() not closed within timeout")
	}
}

var (
	testGetSchemaTables        = []string{"table1", "table2"}
	testGetSchemaExcludeTables = []string{"etable1", "etable2", "etable3"}
	testGetSchemaReq           = &tabletmanagerdatapb.GetSchemaRequest{Tables: testGetSchemaTables, ExcludeTables: testGetSchemaExcludeTables, IncludeViews: true}
	testGetSchemaReply         = &tabletmanagerdatapb.SchemaDefinition{
		DatabaseSchema: "CREATE DATABASE {{.DatabaseName}}",
		TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
			{
				Name:              "table_name",
				Schema:            "create table_name",
				Columns:           []string{"col1", "col2"},
				PrimaryKeyColumns: []string{"col1"},
				Type:              tmutils.TableView,
				DataLength:        12,
				RowCount:          6,
			},
			{
				Name:              "table_name2",
				Schema:            "create table_name2",
				Columns:           []string{"col1"},
				PrimaryKeyColumns: []string{"col1"},
				Type:              tmutils.TableBaseTable,
				DataLength:        12,
				RowCount:          6,
			},
		},
	}
)

func (fra *fakeRPCTM) GetSchema(ctx context.Context, request *tabletmanagerdatapb.GetSchemaRequest) (*tabletmanagerdatapb.SchemaDefinition, error) {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	compare(fra.t, "GetSchema tables", request.Tables, testGetSchemaTables)
	compare(fra.t, "GetSchema excludeTables", request.ExcludeTables, testGetSchemaExcludeTables)
	compareBool(fra.t, "GetSchema includeViews", request.IncludeViews)
	return testGetSchemaReply, nil
}

func tmRPCTestGetSchema(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	result, err := client.GetSchema(ctx, tablet, testGetSchemaReq)
	compareError(t, "GetSchema", err, result, testGetSchemaReply)
}

func tmRPCTestGetSchemaPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	_, err := client.GetSchema(ctx, tablet, testGetSchemaReq)
	expectHandleRPCPanic(t, "GetSchema", false /*verbose*/, err)
}

var testGetPermissionsReply = &tabletmanagerdatapb.Permissions{
	UserPermissions: []*tabletmanagerdatapb.UserPermission{
		{
			Host:             "host1",
			User:             "user1",
			PasswordChecksum: 666,
			Privileges: map[string]string{
				"create": "yes",
				"delete": "no",
			},
		},
	},
	DbPermissions: []*tabletmanagerdatapb.DbPermission{
		{
			Host: "host2",
			Db:   "db1",
			User: "user2",
			Privileges: map[string]string{
				"create": "no",
				"delete": "yes",
			},
		},
	},
}

func (fra *fakeRPCTM) GetPermissions(ctx context.Context) (*tabletmanagerdatapb.Permissions, error) {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	return testGetPermissionsReply, nil
}

func tmRPCTestGetPermissions(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	result, err := client.GetPermissions(ctx, tablet)
	compareError(t, "GetPermissions", err, result, testGetPermissionsReply)
}

func tmRPCTestGetPermissionsPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	_, err := client.GetPermissions(ctx, tablet)
	expectHandleRPCPanic(t, "GetPermissions", false /*verbose*/, err)
}

var testGetGlobalStatusVarsReply = map[string]string{
	"a": "x",
	"b": "0",
}

func (fra *fakeRPCTM) GetGlobalStatusVars(ctx context.Context, variables []string) (map[string]string, error) {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	return testGetGlobalStatusVarsReply, nil
}

func tmRPCTestGetGlobalStatusVars(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	result, err := client.GetGlobalStatusVars(ctx, tablet, nil)
	compareError(t, "GetGlobalStatusVars", err, result, testGetGlobalStatusVarsReply)
}

func tmRPCTestGetGlobalStatusVarsPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	_, err := client.GetGlobalStatusVars(ctx, tablet, nil)
	expectHandleRPCPanic(t, "GetGlobalStatusVars", false /*verbose*/, err)
}

func tmRPCTestGetUnresolvedTransactions(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	_, err := client.GetUnresolvedTransactions(ctx, tablet, 0)
	require.NoError(t, err)
}

func tmRPCTestGetUnresolvedTransactionsPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	_, err := client.GetUnresolvedTransactions(ctx, tablet, 0)
	expectHandleRPCPanic(t, "GetUnresolvedTransactions", false /*verbose*/, err)
}

func tmRPCTestReadTransaction(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	_, err := client.ReadTransaction(ctx, tablet, "aa")
	require.NoError(t, err)
}

func tmRPCTestReadTransactionPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	_, err := client.ReadTransaction(ctx, tablet, "aa")
	expectHandleRPCPanic(t, "ReadTransaction", false /*verbose*/, err)
}

func tmRPCTestGetTransactionInfo(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	_, err := client.GetTransactionInfo(ctx, tablet, "aa")
	require.NoError(t, err)
}

func tmRPCTestGetTransactionInfoPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	_, err := client.GetTransactionInfo(ctx, tablet, "aa")
	expectHandleRPCPanic(t, "GetTransactionInfo", false /*verbose*/, err)
}

//
// Various read-write methods
//

var testSetReadOnlyExpectedValue bool

func (fra *fakeRPCTM) SetReadOnly(ctx context.Context, rdonly bool) error {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	if rdonly != testSetReadOnlyExpectedValue {
		fra.t.Errorf("Wrong SetReadOnly value: got %v expected %v", rdonly, testSetReadOnlyExpectedValue)
	}
	return nil
}

func tmRPCTestSetReadOnly(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	testSetReadOnlyExpectedValue = true
	err := client.SetReadOnly(ctx, tablet)
	if err != nil {
		t.Errorf("SetReadOnly failed: %v", err)
	}
	testSetReadOnlyExpectedValue = false
	err = client.SetReadWrite(ctx, tablet)
	if err != nil {
		t.Errorf("SetReadWrite failed: %v", err)
	}
}

func tmRPCTestSetReadOnlyPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.SetReadOnly(ctx, tablet)
	expectHandleRPCPanic(t, "SetReadOnly", true /*verbose*/, err)
	err = client.SetReadWrite(ctx, tablet)
	expectHandleRPCPanic(t, "SetReadWrite", true /*verbose*/, err)
}

var testChangeTagsValue = map[string]string{
	"test": "12345",
}

func (fra *fakeRPCTM) ChangeTags(ctx context.Context, tabletTags map[string]string, replace bool) (map[string]string, error) {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	compare(fra.t, "ChangeTags tabletType", tabletTags, testChangeTagsValue)
	return tabletTags, nil
}

func tmRPCTestChangeTags(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	_, err := client.ChangeTags(ctx, tablet, testChangeTagsValue, false)
	if err != nil {
		t.Errorf("ChangeTags failed: %v", err)
	}
}

func tmRPCTestChangeTagsPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	_, err := client.ChangeTags(ctx, tablet, testChangeTagsValue, false)
	expectHandleRPCPanic(t, "ChangeTags", true /*verbose*/, err)
}

var testChangeTypeValue = topodatapb.TabletType_REPLICA

func (fra *fakeRPCTM) ChangeType(ctx context.Context, tabletType topodatapb.TabletType, semiSync bool) error {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	compare(fra.t, "ChangeType tabletType", tabletType, testChangeTypeValue)
	return nil
}

func tmRPCTestChangeType(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.ChangeType(ctx, tablet, testChangeTypeValue, false)
	if err != nil {
		t.Errorf("ChangeType failed: %v", err)
	}
}

func tmRPCTestChangeTypePanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.ChangeType(ctx, tablet, testChangeTypeValue, false)
	expectHandleRPCPanic(t, "ChangeType", true /*verbose*/, err)
}

var testSleepDuration = time.Minute

func (fra *fakeRPCTM) Sleep(ctx context.Context, duration time.Duration) {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	compare(fra.t, "Sleep duration", duration, testSleepDuration)
}

func tmRPCTestSleep(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.Sleep(ctx, tablet, testSleepDuration)
	if err != nil {
		t.Errorf("Sleep failed: %v", err)
	}
}

func tmRPCTestSleepPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.Sleep(ctx, tablet, testSleepDuration)
	expectHandleRPCPanic(t, "Sleep", true /*verbose*/, err)
}

var testExecuteHookHook = &hook.Hook{
	Name:       "captain hook",
	Parameters: []string{"param1", "param2"},
	ExtraEnv: map[string]string{
		"boat": "blue",
		"sea":  "red",
	},
}

var testExecuteHookHookResult = &hook.HookResult{
	ExitStatus: hook.HOOK_STAT_FAILED,
	Stdout:     "out",
	Stderr:     "err",
}

func (fra *fakeRPCTM) ExecuteHook(ctx context.Context, hk *hook.Hook) *hook.HookResult {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	compare(fra.t, "ExecuteHook hook", hk, testExecuteHookHook)
	return testExecuteHookHookResult
}

func tmRPCTestExecuteHook(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	hr, err := client.ExecuteHook(ctx, tablet, testExecuteHookHook)
	compareError(t, "ExecuteHook", err, hr, testExecuteHookHookResult)
}

func tmRPCTestExecuteHookInvalidName(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	for _, name := range []string{"", "../etc/passwd", "/bin/ls"} {
		_, err := client.ExecuteHook(ctx, tablet, &hook.Hook{Name: name})
		assert.ErrorContains(t, err, "hook name must be a basename")
	}
}

func tmRPCTestExecuteHookPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	_, err := client.ExecuteHook(ctx, tablet, testExecuteHookHook)
	expectHandleRPCPanic(t, "ExecuteHook", true /*verbose*/, err)
}

var testRefreshStateCalled = false

func (fra *fakeRPCTM) RefreshState(ctx context.Context) error {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	if testRefreshStateCalled {
		fra.t.Errorf("RefreshState called multiple times?")
	}
	testRefreshStateCalled = true
	return nil
}

func tmRPCTestRefreshState(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.RefreshState(ctx, tablet)
	if err != nil {
		t.Errorf("RefreshState failed: %v", err)
	}
	if !testRefreshStateCalled {
		t.Errorf("RefreshState didn't call the server side")
	}
}

func tmRPCTestRefreshStatePanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.RefreshState(ctx, tablet)
	expectHandleRPCPanic(t, "RefreshState", true /*verbose*/, err)
}

func (fra *fakeRPCTM) RunHealthCheck(ctx context.Context) {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
}

func tmRPCTestRunHealthCheck(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.RunHealthCheck(ctx, tablet)
	if err != nil {
		t.Errorf("RunHealthCheck failed: %v", err)
	}
}

func tmRPCTestRunHealthCheckPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.RunHealthCheck(ctx, tablet)
	expectHandleRPCPanic(t, "RunHealthCheck", false /*verbose*/, err)
}

var testReloadSchemaCalled = false

func (fra *fakeRPCTM) ReloadSchema(ctx context.Context, waitPosition string) error {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	if testReloadSchemaCalled {
		fra.t.Errorf("ReloadSchema called multiple times?")
	}
	testReloadSchemaCalled = true
	return nil
}

func tmRPCTestReloadSchema(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.ReloadSchema(ctx, tablet, "")
	if err != nil {
		t.Errorf("ReloadSchema failed: %v", err)
	}
	if !testReloadSchemaCalled {
		t.Errorf("ReloadSchema didn't call the server side")
	}
}

func tmRPCTestReloadSchemaPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.ReloadSchema(ctx, tablet, "")
	expectHandleRPCPanic(t, "ReloadSchema", false /*verbose*/, err)
}

var (
	testPreflightSchema    = []string{"change table add table cloth"}
	testSchemaChangeResult = []*tabletmanagerdatapb.SchemaChangeResult{
		{
			BeforeSchema: testGetSchemaReply,
			AfterSchema:  testGetSchemaReply,
		},
	}
)

func (fra *fakeRPCTM) PreflightSchema(ctx context.Context, changes []string) ([]*tabletmanagerdatapb.SchemaChangeResult, error) {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	compare(fra.t, "PreflightSchema result", changes, testPreflightSchema)
	return testSchemaChangeResult, nil
}

func tmRPCTestPreflightSchema(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	scr, err := client.PreflightSchema(ctx, tablet, testPreflightSchema)
	compareError(t, "PreflightSchema", err, scr, testSchemaChangeResult)
}

func tmRPCTestPreflightSchemaPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	_, err := client.PreflightSchema(ctx, tablet, testPreflightSchema)
	expectHandleRPCPanic(t, "PreflightSchema", true /*verbose*/, err)
}

var testSchemaChange = &tmutils.SchemaChange{
	SQL:              "alter table add fruit basket",
	Force:            true,
	AllowReplication: true,
	BeforeSchema:     testGetSchemaReply,
	AfterSchema:      testGetSchemaReply,
}

func (fra *fakeRPCTM) ApplySchema(ctx context.Context, change *tmutils.SchemaChange) (*tabletmanagerdatapb.SchemaChangeResult, error) {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	if !change.Equal(testSchemaChange) {
		fra.t.Errorf("Unexpected ApplySchema change:\ngot  %#v\nwant %#v", change, testSchemaChange)
	}
	return testSchemaChangeResult[0], nil
}

func tmRPCTestApplySchema(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	scr, err := client.ApplySchema(ctx, tablet, testSchemaChange)
	compareError(t, "ApplySchema", err, scr, testSchemaChangeResult[0])
}

func tmRPCTestApplySchemaPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	_, err := client.ApplySchema(ctx, tablet, testSchemaChange)
	expectHandleRPCPanic(t, "ApplySchema", true /*verbose*/, err)
}

var testExecuteQueryQuery = []byte("drop table t")

func (fra *fakeRPCTM) ExecuteQuery(ctx context.Context, req *tabletmanagerdatapb.ExecuteQueryRequest) (*querypb.QueryResult, error) {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	compare(fra.t, "ExecuteQuery query", req.Query, testExecuteQueryQuery)

	return testExecuteFetchResult, nil
}

var (
	testExecuteFetchQuery   = []byte("fetch this invalid utf8 character \x80")
	testExecuteFetchMaxRows = uint64(100)
	testExecuteFetchResult  = &querypb.QueryResult{
		Fields: []*querypb.Field{
			{
				Name: "column1",
				Type: sqltypes.Blob,
			},
			{
				Name: "column2",
				Type: sqltypes.Datetime,
			},
		},
		RowsAffected: 10,
		InsertId:     32,
		Rows: []*querypb.Row{
			{
				Lengths: []int64{
					3,
					-1,
				},
				Values: []byte{
					'A', 'B', 'C',
				},
			},
		},
	}
)

func (fra *fakeRPCTM) ExecuteFetchAsDba(ctx context.Context, req *tabletmanagerdatapb.ExecuteFetchAsDbaRequest) (*querypb.QueryResult, error) {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	compare(fra.t, "ExecuteFetchAsDba query", req.Query, testExecuteFetchQuery)
	compare(fra.t, "ExecuteFetchAsDba maxrows", req.MaxRows, testExecuteFetchMaxRows)
	compareBool(fra.t, "ExecuteFetchAsDba disableBinlogs", req.DisableBinlogs)
	compareBool(fra.t, "ExecuteFetchAsDba reloadSchema", req.ReloadSchema)

	return testExecuteFetchResult, nil
}

func (fra *fakeRPCTM) ExecuteMultiFetchAsDba(ctx context.Context, req *tabletmanagerdatapb.ExecuteMultiFetchAsDbaRequest) ([]*querypb.QueryResult, error) {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	compare(fra.t, "ExecuteMultiFetchAsDba query", req.Sql, testExecuteFetchQuery)
	compare(fra.t, "ExecuteMultiFetchAsDba maxrows", req.MaxRows, testExecuteFetchMaxRows)
	compareBool(fra.t, "ExecuteMultiFetchAsDba disableBinlogs", req.DisableBinlogs)
	compareBool(fra.t, "ExecuteMultiFetchAsDba reloadSchema", req.ReloadSchema)

	return []*querypb.QueryResult{testExecuteFetchResult}, nil
}

func (fra *fakeRPCTM) ExecuteFetchAsAllPrivs(ctx context.Context, req *tabletmanagerdatapb.ExecuteFetchAsAllPrivsRequest) (*querypb.QueryResult, error) {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	compare(fra.t, "ExecuteFetchAsAllPrivs query", req.Query, testExecuteFetchQuery)
	compare(fra.t, "ExecuteFetchAsAllPrivs maxrows", req.MaxRows, testExecuteFetchMaxRows)
	compareBool(fra.t, "ExecuteFetchAsAllPrivs reloadSchema", req.ReloadSchema)

	return testExecuteFetchResult, nil
}

func (fra *fakeRPCTM) ExecuteFetchAsApp(ctx context.Context, req *tabletmanagerdatapb.ExecuteFetchAsAppRequest) (*querypb.QueryResult, error) {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	compare(fra.t, "ExecuteFetchAsApp query", req.Query, testExecuteFetchQuery)
	compare(fra.t, "ExecuteFetchAsApp maxrows", req.MaxRows, testExecuteFetchMaxRows)
	return testExecuteFetchResult, nil
}

func (fra *fakeRPCTM) GetUnresolvedTransactions(ctx context.Context, abandonAgeSeconds int64) ([]*querypb.TransactionMetadata, error) {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	return nil, nil
}

func (fra *fakeRPCTM) ReadTransaction(ctx context.Context, req *tabletmanagerdatapb.ReadTransactionRequest) (*querypb.TransactionMetadata, error) {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	return nil, nil
}

func (fra *fakeRPCTM) GetTransactionInfo(ctx context.Context, req *tabletmanagerdatapb.GetTransactionInfoRequest) (*tabletmanagerdatapb.GetTransactionInfoResponse, error) {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	return nil, nil
}

func (fra *fakeRPCTM) ConcludeTransaction(ctx context.Context, req *tabletmanagerdatapb.ConcludeTransactionRequest) error {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	return nil
}

func tmRPCTestExecuteFetch(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	// using pool
	qr, err := client.ExecuteFetchAsDba(ctx, tablet, true, &tabletmanagerdatapb.ExecuteFetchAsDbaRequest{
		Query:          testExecuteFetchQuery,
		MaxRows:        uint64(testExecuteFetchMaxRows),
		DisableBinlogs: true,
		ReloadSchema:   true,
	})
	compareError(t, "ExecuteFetchAsDba", err, qr, testExecuteFetchResult)
	qr, err = client.ExecuteFetchAsApp(ctx, tablet, true, &tabletmanagerdatapb.ExecuteFetchAsAppRequest{
		Query:   testExecuteFetchQuery,
		MaxRows: uint64(testExecuteFetchMaxRows),
	})
	compareError(t, "ExecuteFetchAsApp", err, qr, testExecuteFetchResult)

	// not using pool
	qr, err = client.ExecuteFetchAsDba(ctx, tablet, false, &tabletmanagerdatapb.ExecuteFetchAsDbaRequest{
		Query:          testExecuteFetchQuery,
		MaxRows:        uint64(testExecuteFetchMaxRows),
		DisableBinlogs: true,
		ReloadSchema:   true,
	})
	compareError(t, "ExecuteFetchAsDba", err, qr, testExecuteFetchResult)
	qr, err = client.ExecuteFetchAsApp(ctx, tablet, false, &tabletmanagerdatapb.ExecuteFetchAsAppRequest{
		Query:   testExecuteFetchQuery,
		MaxRows: uint64(testExecuteFetchMaxRows),
	})
	compareError(t, "ExecuteFetchAsApp", err, qr, testExecuteFetchResult)
	qr, err = client.ExecuteFetchAsAllPrivs(ctx, tablet, &tabletmanagerdatapb.ExecuteFetchAsAllPrivsRequest{
		Query:        testExecuteFetchQuery,
		MaxRows:      uint64(testExecuteFetchMaxRows),
		ReloadSchema: true,
	})
	compareError(t, "ExecuteFetchAsAllPrivs", err, qr, testExecuteFetchResult)
}

func tmRPCTestExecuteFetchPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	// using pool
	_, err := client.ExecuteFetchAsDba(ctx, tablet, true, &tabletmanagerdatapb.ExecuteFetchAsDbaRequest{
		Query:          testExecuteFetchQuery,
		MaxRows:        uint64(testExecuteFetchMaxRows),
		DisableBinlogs: true,
	})
	expectHandleRPCPanic(t, "ExecuteFetchAsDba", false /*verbose*/, err)
	_, err = client.ExecuteFetchAsApp(ctx, tablet, true, &tabletmanagerdatapb.ExecuteFetchAsAppRequest{
		Query:   testExecuteFetchQuery,
		MaxRows: uint64(testExecuteFetchMaxRows),
	})
	expectHandleRPCPanic(t, "ExecuteFetchAsApp", false /*verbose*/, err)

	// not using pool
	_, err = client.ExecuteFetchAsDba(ctx, tablet, false, &tabletmanagerdatapb.ExecuteFetchAsDbaRequest{
		Query:          testExecuteFetchQuery,
		MaxRows:        uint64(testExecuteFetchMaxRows),
		DisableBinlogs: true,
	})
	expectHandleRPCPanic(t, "ExecuteFetchAsDba", false /*verbose*/, err)
	_, err = client.ExecuteFetchAsApp(ctx, tablet, false, &tabletmanagerdatapb.ExecuteFetchAsAppRequest{
		Query:   testExecuteFetchQuery,
		MaxRows: uint64(testExecuteFetchMaxRows),
	})
	expectHandleRPCPanic(t, "ExecuteFetchAsApp", false /*verbose*/, err)
	_, err = client.ExecuteFetchAsAllPrivs(ctx, tablet, &tabletmanagerdatapb.ExecuteFetchAsAllPrivsRequest{
		Query:   testExecuteFetchQuery,
		MaxRows: uint64(testExecuteFetchMaxRows),
	})
	expectHandleRPCPanic(t, "ExecuteFetchAsAllPrivs", false /*verbose*/, err)
}

//
// Replication related methods
//

var testReplicationStatus = &replicationdatapb.Status{
	Position:              "MariaDB/1-345-789",
	IoState:               int32(replication.ReplicationStateRunning),
	SqlState:              int32(replication.ReplicationStateRunning),
	ReplicationLagSeconds: 654,
	SourceHost:            "source.host",
	SourcePort:            3366,
	ConnectRetry:          12,
}

var testFullStatus = &replicationdatapb.FullStatus{
	ReplicationStatus: testReplicationStatus,
}

var testPrimaryStatus = &replicationdatapb.PrimaryStatus{Position: "MariaDB/1-345-789"}

func (fra *fakeRPCTM) PrimaryStatus(ctx context.Context) (*replicationdatapb.PrimaryStatus, error) {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	return testPrimaryStatus, nil
}

func (fra *fakeRPCTM) ReplicationStatus(ctx context.Context) (*replicationdatapb.Status, error) {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	return testReplicationStatus, nil
}

func tmRPCTestReplicationStatus(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	rs, err := client.ReplicationStatus(ctx, tablet)
	compareError(t, "ReplicationStatus", err, rs, testReplicationStatus)
}

func tmRPCTestReplicationStatusPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	_, err := client.ReplicationStatus(ctx, tablet)
	expectHandleRPCPanic(t, "ReplicationStatus", false /*verbose*/, err)
}

func (fra *fakeRPCTM) FullStatus(ctx context.Context) (*replicationdatapb.FullStatus, error) {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	return testFullStatus, nil
}

func tmRPCTestFullStatus(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	rs, err := client.FullStatus(ctx, tablet)
	compareError(t, "FullStatus", err, rs, testFullStatus)
}

func tmRPCTestFullStatusPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	_, err := client.FullStatus(ctx, tablet)
	expectHandleRPCPanic(t, "FullStatus", false /*verbose*/, err)
}

var testReplicationPosition = "MariaDB/5-456-890"

func (fra *fakeRPCTM) PrimaryPosition(ctx context.Context) (string, error) {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	return testReplicationPosition, nil
}

func (fra *fakeRPCTM) WaitForPosition(ctx context.Context, pos string) error {
	panic("unimplemented")
}

func tmRPCTestPrimaryPosition(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	rs, err := client.PrimaryPosition(ctx, tablet)
	compareError(t, "PrimaryPosition", err, rs, testReplicationPosition)
}

func tmRPCTestPrimaryPositionPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	_, err := client.PrimaryPosition(ctx, tablet)
	expectHandleRPCPanic(t, "PrimaryPosition", false /*verbose*/, err)
}

var testStopReplicationCalled = false

func (fra *fakeRPCTM) StopReplication(ctx context.Context) error {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	testStopReplicationCalled = true
	return nil
}

func tmRPCTestStopReplication(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.StopReplication(ctx, tablet)
	compareError(t, "StopReplication", err, true, testStopReplicationCalled)
}

func tmRPCTestStopReplicationPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.StopReplication(ctx, tablet)
	expectHandleRPCPanic(t, "StopReplication", true /*verbose*/, err)
}

var testStopReplicationMinimumWaitTime = time.Hour

func (fra *fakeRPCTM) StopReplicationMinimum(ctx context.Context, position string, waitTime time.Duration) (string, error) {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	compare(fra.t, "StopReplicationMinimum position", position, testReplicationPosition)
	compare(fra.t, "StopReplicationMinimum waitTime", waitTime, testStopReplicationMinimumWaitTime)
	return testReplicationPositionReturned, nil
}

func tmRPCTestStopReplicationMinimum(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	pos, err := client.StopReplicationMinimum(ctx, tablet, testReplicationPosition, testStopReplicationMinimumWaitTime)
	compareError(t, "StopReplicationMinimum", err, pos, testReplicationPositionReturned)
}

func tmRPCTestStopReplicationMinimumPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	_, err := client.StopReplicationMinimum(ctx, tablet, testReplicationPosition, testStopReplicationMinimumWaitTime)
	expectHandleRPCPanic(t, "StopReplicationMinimum", true /*verbose*/, err)
}

var testStartReplicationCalled = false

func (fra *fakeRPCTM) StartReplication(ctx context.Context, semiSync bool) error {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	testStartReplicationCalled = true
	return nil
}

var testRestartReplicationCalled = false

func (fra *fakeRPCTM) RestartReplication(ctx context.Context, semiSync bool) error {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	testRestartReplicationCalled = true
	return nil
}

func tmRPCTestRestartReplication(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.RestartReplication(ctx, tablet, false)
	compareError(t, "RestartReplication", err, true, testRestartReplicationCalled)
}

func tmRPCTestRestartReplicationPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.RestartReplication(ctx, tablet, false)
	expectHandleRPCPanic(t, "RestartReplication", true /*verbose*/, err)
}

func tmRPCTestStartReplication(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.StartReplication(ctx, tablet, false)
	compareError(t, "StartReplication", err, true, testStartReplicationCalled)
}

func tmRPCTestStartReplicationPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.StartReplication(ctx, tablet, false)
	expectHandleRPCPanic(t, "StartReplication", true /*verbose*/, err)
}

var testStartReplicationUntilAfterCalledWith = ""

func (fra *fakeRPCTM) StartReplicationUntilAfter(ctx context.Context, position string, waitTime time.Duration) error {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	testStartReplicationUntilAfterCalledWith = position
	return nil
}

func tmRPCTestStartReplicationUntilAfter(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.StartReplicationUntilAfter(ctx, tablet, "test-position", time.Minute)
	compareError(t, "StartReplicationUntilAfter", err, "test-position", testStartReplicationUntilAfterCalledWith)
}

var testGetReplicasResult = []string{"replica1", "replica22"}

func (fra *fakeRPCTM) GetReplicas(ctx context.Context) ([]string, error) {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	return testGetReplicasResult, nil
}

func tmRPCTestGetReplicas(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	s, err := client.GetReplicas(ctx, tablet)
	compareError(t, "GetReplicas", err, s, testGetReplicasResult)
}

func tmRPCTestGetReplicasPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	_, err := client.GetReplicas(ctx, tablet)
	expectHandleRPCPanic(t, "GetReplicas", false /*verbose*/, err)
}

var testVRQuery = "query"

func (fra *fakeRPCTM) VReplicationExec(ctx context.Context, query string) (*querypb.QueryResult, error) {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	compare(fra.t, "VReplicationExec query", query, testVRQuery)
	return testExecuteFetchResult, nil
}

func tmRPCTestVReplicationExec(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	rp, err := client.VReplicationExec(ctx, tablet, testVRQuery)
	compareError(t, "VReplicationExec", err, rp, testExecuteFetchResult)
}

func tmRPCTestVReplicationExecPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	_, err := client.VReplicationExec(ctx, tablet, testVRQuery)
	expectHandleRPCPanic(t, "VReplicationExec", true /*verbose*/, err)
}

var (
	wfpid  = int32(3)
	wfppos = ""
)

func (fra *fakeRPCTM) VReplicationWaitForPos(ctx context.Context, id int32, pos string) error {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	compare(fra.t, "VReplicationWaitForPos id", id, wfpid)
	compare(fra.t, "VReplicationWaitForPos pos", pos, wfppos)
	return nil
}

func tmRPCTestVReplicationWaitForPos(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.VReplicationWaitForPos(ctx, tablet, wfpid, wfppos)
	compareError(t, "VReplicationWaitForPos", err, true, true)
}

func tmRPCTestVReplicationWaitForPosPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.VReplicationWaitForPos(ctx, tablet, wfpid, wfppos)
	expectHandleRPCPanic(t, "VReplicationWaitForPos", true /*verbose*/, err)
}

//
// Reparenting related functions
//

var testResetReplicationCalled = false

func (fra *fakeRPCTM) ResetReplication(ctx context.Context) error {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	testResetReplicationCalled = true
	return nil
}

func tmRPCTestResetReplication(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.ResetReplication(ctx, tablet)
	compareError(t, "ResetReplication", err, true, testResetReplicationCalled)
}

func tmRPCTestResetReplicationPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.ResetReplication(ctx, tablet)
	expectHandleRPCPanic(t, "ResetReplication", true /*verbose*/, err)
}

func (fra *fakeRPCTM) InitPrimary(ctx context.Context, semiSync bool) (string, error) {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	return testReplicationPosition, nil
}

func tmRPCTestInitPrimary(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	rp, err := client.InitPrimary(ctx, tablet, false)
	compareError(t, "InitPrimary", err, rp, testReplicationPosition)
}

func tmRPCTestInitPrimaryPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	_, err := client.InitPrimary(ctx, tablet, false)
	expectHandleRPCPanic(t, "InitPrimary", true /*verbose*/, err)
}

var (
	testPopulateReparentJournalCalled       = false
	testTimeCreatedNS                 int64 = 4569900
	testWaitPosition                        = "test wait position"
	testActionName                          = "TestActionName"
	testPrimaryAlias                        = &topodatapb.TabletAlias{
		Cell: "ce",
		Uid:  372,
	}
)

func (fra *fakeRPCTM) PopulateReparentJournal(ctx context.Context, timeCreatedNS int64, actionName string, tabletAlias *topodatapb.TabletAlias, position string) error {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	compare(fra.t, "PopulateReparentJournal timeCreatedNS", timeCreatedNS, testTimeCreatedNS)
	compare(fra.t, "PopulateReparentJournal actionName", actionName, testActionName)
	compare(fra.t, "PopulateReparentJournal primaryAlias", tabletAlias, testPrimaryAlias)
	compare(fra.t, "PopulateReparentJournal pos", position, testReplicationPosition)
	testPopulateReparentJournalCalled = true
	return nil
}

var testReparentJournalLen int32 = 10

func (fra *fakeRPCTM) ReadReparentJournalInfo(context.Context) (int32, error) {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	return testReparentJournalLen, nil
}

func tmRPCTestPopulateReparentJournal(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.PopulateReparentJournal(ctx, tablet, testTimeCreatedNS, testActionName, testPrimaryAlias, testReplicationPosition)
	compareError(t, "PopulateReparentJournal", err, true, testPopulateReparentJournalCalled)
}

func tmRPCTestPopulateReparentJournalPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.PopulateReparentJournal(ctx, tablet, testTimeCreatedNS, testActionName, testPrimaryAlias, testReplicationPosition)
	expectHandleRPCPanic(t, "PopulateReparentJournal", true /*verbose*/, err)
}

func tmRPCTestReadReparentJournalInfo(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	length, err := client.ReadReparentJournalInfo(ctx, tablet)
	compareError(t, "ReadReparentJournalInfo", err, length, testReparentJournalLen)
}

func tmRPCTestReadReparentJournalInfoPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	_, err := client.ReadReparentJournalInfo(ctx, tablet)
	expectHandleRPCPanic(t, "ReadReparentJournalInfo", true /*verbose*/, err)
}

func tmRPCTestWaitForPositionPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.WaitForPosition(ctx, tablet, testReplicationPosition)
	expectHandleRPCPanic(t, "WaitForPosition", true /*verbose*/, err)
}

var testInitReplicaCalled = false

func (fra *fakeRPCTM) InitReplica(ctx context.Context, parent *topodatapb.TabletAlias, position string, timeCreatedNS int64, semiSync bool) error {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	compare(fra.t, "InitReplica parent", parent, testPrimaryAlias)
	compare(fra.t, "InitReplica pos", position, testReplicationPosition)
	compare(fra.t, "InitReplica timeCreatedNS", timeCreatedNS, testTimeCreatedNS)
	testInitReplicaCalled = true
	return nil
}

func tmRPCTestInitReplica(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.InitReplica(ctx, tablet, testPrimaryAlias, testReplicationPosition, testTimeCreatedNS, false)
	compareError(t, "InitReplica", err, true, testInitReplicaCalled)
}

func tmRPCTestInitReplicaPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.InitReplica(ctx, tablet, testPrimaryAlias, testReplicationPosition, testTimeCreatedNS, false)
	expectHandleRPCPanic(t, "InitReplica", true /*verbose*/, err)
}

func (fra *fakeRPCTM) DemotePrimary(ctx context.Context, force bool) (*replicationdatapb.PrimaryStatus, error) {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	return testPrimaryStatus, nil
}

func tmRPCTestDemotePrimary(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	PrimaryStatus, err := client.DemotePrimary(ctx, tablet, false)
	compareError(t, "DemotePrimary", err, PrimaryStatus.Position, testPrimaryStatus.Position)
}

func tmRPCTestDemotePrimaryPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	_, err := client.DemotePrimary(ctx, tablet, false)
	expectHandleRPCPanic(t, "DemotePrimary", true /*verbose*/, err)
}

var testUndoDemotePrimaryCalled = false

func (fra *fakeRPCTM) UndoDemotePrimary(ctx context.Context, semiSync bool) error {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	return nil
}

func tmRPCTestUndoDemotePrimary(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.UndoDemotePrimary(ctx, tablet, false)
	testUndoDemotePrimaryCalled = true
	compareError(t, "UndoDemotePrimary", err, true, testUndoDemotePrimaryCalled)
}

func tmRPCTestUndoDemotePrimaryPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.UndoDemotePrimary(ctx, tablet, false)
	expectHandleRPCPanic(t, "UndoDemotePrimary", true /*verbose*/, err)
}

var testReplicationPositionReturned = "MariaDB/5-567-3456"

var testReplicaWasPromotedCalled = false

func (fra *fakeRPCTM) ReplicaWasPromoted(ctx context.Context) error {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	testReplicaWasPromotedCalled = true
	return nil
}

func tmRPCTestReplicaWasPromoted(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.ReplicaWasPromoted(ctx, tablet)
	compareError(t, "ReplicaWasPromoted", err, true, testReplicaWasPromotedCalled)
}

func tmRPCTestReplicaWasPromotedPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.ReplicaWasPromoted(ctx, tablet)
	expectHandleRPCPanic(t, "ReplicaWasPromoted", true /*verbose*/, err)
}

var testResetReplicationParametersCalled = false

func (fra *fakeRPCTM) ResetReplicationParameters(ctx context.Context) error {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	testResetReplicationParametersCalled = true
	return nil
}

func tmRPCTestResetReplicationParameters(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.ResetReplicationParameters(ctx, tablet)
	compareError(t, "ResetReplicationParameters", err, true, testResetReplicationParametersCalled)
}

func tmRPCTestResetReplicationParametersPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.ResetReplicationParameters(ctx, tablet)
	expectHandleRPCPanic(t, "ResetReplicationParameters", true /*verbose*/, err)
}

var (
	testSetReplicationSourceCalled         = false
	testForceStartReplica                  = true
	testHeartbeatInterval          float64 = 4.2
)

func (fra *fakeRPCTM) SetReplicationSource(ctx context.Context, parent *topodatapb.TabletAlias, timeCreatedNS int64, waitPosition string, forceStartReplica bool, semiSync bool, heartbeatInterval float64) error {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	compare(fra.t, "SetReplicationSource parent", parent, testPrimaryAlias)
	compare(fra.t, "SetReplicationSource timeCreatedNS", timeCreatedNS, testTimeCreatedNS)
	compare(fra.t, "SetReplicationSource waitPosition", waitPosition, testWaitPosition)
	compare(fra.t, "SetReplicationSource forceStartReplica", forceStartReplica, testForceStartReplica)
	compare(fra.t, "SetReplicationSource heartbeatInterval", heartbeatInterval, testHeartbeatInterval)
	testSetReplicationSourceCalled = true
	return nil
}

func tmRPCTestSetReplicationSource(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.SetReplicationSource(ctx, tablet, testPrimaryAlias, testTimeCreatedNS, testWaitPosition, testForceStartReplica, false, testHeartbeatInterval)
	compareError(t, "SetReplicationSource", err, true, testSetReplicationSourceCalled)
}

func tmRPCTestSetReplicationSourcePanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.SetReplicationSource(ctx, tablet, testPrimaryAlias, testTimeCreatedNS, testWaitPosition, testForceStartReplica, false, 0)
	expectHandleRPCPanic(t, "SetReplicationSource", true /*verbose*/, err)
}

func (fra *fakeRPCTM) StopReplicationAndGetStatus(ctx context.Context, stopReplicationMode replicationdatapb.StopReplicationMode) (tabletmanager.StopReplicationAndGetStatusResponse, error) {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	return tabletmanager.StopReplicationAndGetStatusResponse{
		Status: &replicationdatapb.StopReplicationStatus{
			Before: testReplicationStatus,
			After:  testReplicationStatus,
		},
	}, nil
}

var testReplicaWasRestartedParent = &topodatapb.TabletAlias{
	Cell: "prison",
	Uid:  42,
}
var testReplicaWasRestartedCalled = false

func (fra *fakeRPCTM) ReplicaWasRestarted(ctx context.Context, parent *topodatapb.TabletAlias) error {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	compare(fra.t, "ReplicaWasRestarted parent", parent, testReplicaWasRestartedParent)
	testReplicaWasRestartedCalled = true
	return nil
}

func tmRPCTestReplicaWasRestarted(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.ReplicaWasRestarted(ctx, tablet, testReplicaWasRestartedParent)
	compareError(t, "ReplicaWasRestarted", err, true, testReplicaWasRestartedCalled)
}

func tmRPCTestReplicaWasRestartedPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	err := client.ReplicaWasRestarted(ctx, tablet, testReplicaWasRestartedParent)
	expectHandleRPCPanic(t, "ReplicaWasRestarted", true /*verbose*/, err)
}

func tmRPCTestStopReplicationAndGetStatus(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	rp, err := client.StopReplicationAndGetStatus(ctx, tablet, replicationdatapb.StopReplicationMode_IOANDSQLTHREAD)
	compareError(t, "StopReplicationAndGetStatus", err, rp, &replicationdatapb.StopReplicationStatus{Before: testReplicationStatus, After: testReplicationStatus})
	rp, err = client.StopReplicationAndGetStatus(ctx, tablet, replicationdatapb.StopReplicationMode_IOTHREADONLY)
	compareError(t, "StopReplicationAndGetStatus", err, rp, &replicationdatapb.StopReplicationStatus{Before: testReplicationStatus, After: testReplicationStatus})
}

func tmRPCTestStopReplicationAndGetStatusPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	_, err := client.StopReplicationAndGetStatus(ctx, tablet, replicationdatapb.StopReplicationMode_IOANDSQLTHREAD)
	expectHandleRPCPanic(t, "StopReplicationAndGetStatus", true /*verbose*/, err)
}

func (fra *fakeRPCTM) PromoteReplica(ctx context.Context, semiSync bool) (string, error) {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	return testReplicationPosition, nil
}

func tmRPCTestPromoteReplica(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	rp, err := client.PromoteReplica(ctx, tablet, false)
	compareError(t, "PromoteReplica", err, rp, testReplicationPosition)
}

func tmRPCTestPromoteReplicaPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	_, err := client.PromoteReplica(ctx, tablet, false)
	expectHandleRPCPanic(t, "PromoteReplica", true /*verbose*/, err)
}

//
// Backup / restore related methods
//

var (
	testBackupConcurrency       = int32(24)
	testBackupAllowPrimary      = false
	testBackupCalled            = false
	testRestoreFromBackupCalled = false
)

func (fra *fakeRPCTM) Backup(ctx context.Context, logger logutil.Logger, request *tabletmanagerdatapb.BackupRequest) error {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	compare(fra.t, "Backup args", request.Concurrency, testBackupConcurrency)
	compare(fra.t, "Backup args", request.AllowPrimary, testBackupAllowPrimary)
	logStuff(logger, 10)
	testBackupCalled = true
	return nil
}

func (fra *fakeRPCTM) IsBackupRunning() bool {
	return false
}

func tmRPCTestBackup(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	req := &tabletmanagerdatapb.BackupRequest{Concurrency: testBackupConcurrency, AllowPrimary: testBackupAllowPrimary}
	stream, err := client.Backup(ctx, tablet, req)
	if err != nil {
		t.Fatalf("Backup failed: %v", err)
	}
	err = compareLoggedStuff(t, "Backup", stream, 10)
	compareError(t, "Backup", err, true, testBackupCalled)
}

func tmRPCTestBackupPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	req := &tabletmanagerdatapb.BackupRequest{Concurrency: testBackupConcurrency, AllowPrimary: testBackupAllowPrimary}
	stream, err := client.Backup(ctx, tablet, req)
	if err != nil {
		t.Fatalf("Backup failed: %v", err)
	}
	e, err := stream.Recv()
	if err == nil {
		t.Fatalf("Unexpected Backup logs: %v", e)
	}
	expectHandleRPCPanic(t, "Backup", true /*verbose*/, err)
}

//
// Buffer pool warm-up related methods
//

var (
	testBufferPoolMysqlShutdownTimeout = protoutil.DurationToProto(7 * time.Second)
	testBufferPoolLoadTimeout          = protoutil.DurationToProto(9 * time.Second)

	testLoadBufferPoolPagesFromPrimaryRequest = &tabletmanagerdatapb.LoadBufferPoolPagesFromPrimaryRequest{
		MysqlShutdownTimeout: testBufferPoolMysqlShutdownTimeout,
		LoadTimeout:          testBufferPoolLoadTimeout,
	}
	testRestartWithBufferPoolPrewarmRequest = &tabletmanagerdatapb.RestartWithBufferPoolPrewarmRequest{
		MysqlShutdownTimeout: testBufferPoolMysqlShutdownTimeout,
		LoadTimeout:          testBufferPoolLoadTimeout,
	}
	testBufferPoolPagesMessages = []*tabletmanagerdatapb.SendBufferPoolPagesResponse{
		{Tablespaces: []*tabletmanagerdatapb.BufferPoolTablespace{{Id: 5, Name: "vt_ks/t"}}},
		{Pages: []byte("5,1\n")},
	}
	testBufferPoolPageLoadStatus = &tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse{
		Phase:       tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse_LOADING,
		PagesLoaded: 1,
		PagesTotal:  2,
	}

	testLoadBufferPoolPagesFromPrimaryCalled = false
	testRestartWithBufferPoolPrewarmCalled   = false
)

func (fra *fakeRPCTM) LoadBufferPoolPagesFromPrimary(ctx context.Context, req *tabletmanagerdatapb.LoadBufferPoolPagesFromPrimaryRequest) (*tabletmanagerdatapb.LoadBufferPoolPagesFromPrimaryResponse, error) {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	compare(fra.t, "LoadBufferPoolPagesFromPrimary args", req, testLoadBufferPoolPagesFromPrimaryRequest)
	testLoadBufferPoolPagesFromPrimaryCalled = true
	return &tabletmanagerdatapb.LoadBufferPoolPagesFromPrimaryResponse{}, nil
}

func tmRPCTestLoadBufferPoolPagesFromPrimary(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	rp, err := client.LoadBufferPoolPagesFromPrimary(ctx, tablet, testLoadBufferPoolPagesFromPrimaryRequest)
	compareError(t, "LoadBufferPoolPagesFromPrimary", err, rp, &tabletmanagerdatapb.LoadBufferPoolPagesFromPrimaryResponse{})
	assert.True(t, testLoadBufferPoolPagesFromPrimaryCalled)
}

func tmRPCTestLoadBufferPoolPagesFromPrimaryPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	_, err := client.LoadBufferPoolPagesFromPrimary(ctx, tablet, testLoadBufferPoolPagesFromPrimaryRequest)
	expectHandleRPCPanic(t, "LoadBufferPoolPagesFromPrimary", true /*verbose*/, err)
}

func (fra *fakeRPCTM) RestartWithBufferPoolPrewarm(ctx context.Context, req *tabletmanagerdatapb.RestartWithBufferPoolPrewarmRequest) (*tabletmanagerdatapb.RestartWithBufferPoolPrewarmResponse, error) {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	compare(fra.t, "RestartWithBufferPoolPrewarm args", req, testRestartWithBufferPoolPrewarmRequest)
	testRestartWithBufferPoolPrewarmCalled = true
	return &tabletmanagerdatapb.RestartWithBufferPoolPrewarmResponse{}, nil
}

func tmRPCTestRestartWithBufferPoolPrewarm(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	rp, err := client.RestartWithBufferPoolPrewarm(ctx, tablet, testRestartWithBufferPoolPrewarmRequest)
	compareError(t, "RestartWithBufferPoolPrewarm", err, rp, &tabletmanagerdatapb.RestartWithBufferPoolPrewarmResponse{})
	assert.True(t, testRestartWithBufferPoolPrewarmCalled)
}

func tmRPCTestRestartWithBufferPoolPrewarmPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	_, err := client.RestartWithBufferPoolPrewarm(ctx, tablet, testRestartWithBufferPoolPrewarmRequest)
	expectHandleRPCPanic(t, "RestartWithBufferPoolPrewarm", true /*verbose*/, err)
}

func (fra *fakeRPCTM) SendBufferPoolPages(ctx context.Context, req *tabletmanagerdatapb.SendBufferPoolPagesRequest, send func(*tabletmanagerdatapb.SendBufferPoolPagesResponse) error) error {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	for _, msg := range testBufferPoolPagesMessages {
		if err := send(msg); err != nil {
			return err
		}
	}
	return nil
}

func tmRPCTestSendBufferPoolPages(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	stream, err := client.SendBufferPoolPages(ctx, tablet, &tabletmanagerdatapb.SendBufferPoolPagesRequest{})
	require.NoError(t, err)
	for i, want := range testBufferPoolPagesMessages {
		got, err := stream.Recv()
		require.NoError(t, err, "message %d", i)
		compare(t, fmt.Sprintf("SendBufferPoolPages message %d", i), got, want)
	}
	_, err = stream.Recv()
	require.ErrorIs(t, err, io.EOF)
}

func tmRPCTestSendBufferPoolPagesPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	stream, err := client.SendBufferPoolPages(ctx, tablet, &tabletmanagerdatapb.SendBufferPoolPagesRequest{})
	require.NoError(t, err)
	_, err = stream.Recv()
	expectHandleRPCPanic(t, "SendBufferPoolPages", true /*verbose*/, err)
}

func (fra *fakeRPCTM) GetBufferPoolPageLoadStatus(ctx context.Context, req *tabletmanagerdatapb.GetBufferPoolPageLoadStatusRequest) (*tabletmanagerdatapb.GetBufferPoolPageLoadStatusResponse, error) {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	return testBufferPoolPageLoadStatus, nil
}

func tmRPCTestGetBufferPoolPageLoadStatus(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	rp, err := client.GetBufferPoolPageLoadStatus(ctx, tablet, &tabletmanagerdatapb.GetBufferPoolPageLoadStatusRequest{})
	compareError(t, "GetBufferPoolPageLoadStatus", err, rp, testBufferPoolPageLoadStatus)
}

func tmRPCTestGetBufferPoolPageLoadStatusPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet) {
	_, err := client.GetBufferPoolPageLoadStatus(ctx, tablet, &tabletmanagerdatapb.GetBufferPoolPageLoadStatusRequest{})
	expectHandleRPCPanic(t, "GetBufferPoolPageLoadStatus", false /*verbose*/, err)
}

func (fra *fakeRPCTM) RestoreFromBackup(ctx context.Context, logger logutil.Logger, request *tabletmanagerdatapb.RestoreFromBackupRequest) error {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}
	logStuff(logger, 10)
	testRestoreFromBackupCalled = true
	return nil
}

func (fra *fakeRPCTM) CheckThrottler(ctx context.Context, req *tabletmanagerdatapb.CheckThrottlerRequest) (*tabletmanagerdatapb.CheckThrottlerResponse, error) {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}

	// TODO implement me
	panic("implement me")
}

func (fra *fakeRPCTM) GetThrottlerStatus(ctx context.Context, req *tabletmanagerdatapb.GetThrottlerStatusRequest) (*tabletmanagerdatapb.GetThrottlerStatusResponse, error) {
	if fra.panics {
		panic(errors.New("test-triggered panic"))
	}

	// TODO implement me
	panic("implement me")
}

func tmRPCTestRestoreFromBackup(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.RestoreFromBackupRequest) {
	stream, err := client.RestoreFromBackup(ctx, tablet, req)
	if err != nil {
		t.Fatalf("RestoreFromBackup failed: %v", err)
	}
	err = compareLoggedStuff(t, "RestoreFromBackup", stream, 10)
	compareError(t, "RestoreFromBackup", err, true, testRestoreFromBackupCalled)
}

func tmRPCTestRestoreFromBackupPanic(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.RestoreFromBackupRequest) {
	stream, err := client.RestoreFromBackup(ctx, tablet, req)
	if err != nil {
		t.Fatalf("RestoreFromBackup failed: %v", err)
	}
	e, err := stream.Recv()
	if err == nil {
		t.Fatalf("Unexpected RestoreFromBackup logs: %v", e)
	}
	expectHandleRPCPanic(t, "RestoreFromBackup", true /*verbose*/, err)
}

func tmRPCTestCheckThrottler(ctx context.Context, t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet, req *tabletmanagerdatapb.CheckThrottlerRequest) {
	_, err := client.CheckThrottler(ctx, tablet, req)
	expectHandleRPCPanic(t, "CheckThrottler", false /*verbose*/, err)
}

//
// RPC helpers
//

// HandleRPCPanic is part of the RPCTM interface
func (fra *fakeRPCTM) HandleRPCPanic(ctx context.Context, name string, args, reply any, verbose bool, err *error) {
	if x := recover(); x != nil {
		// Use the panic case to make sure 'name' and 'verbose' are right.
		*err = fmt.Errorf("HandleRPCPanic caught panic during %v with verbose %v", name, verbose)
	}
}

// methods to test individual API calls

// Run will run the test suite using the provided client and
// the provided tablet. Tablet's vt address needs to be configured so
// the client will connect to a server backed by our RPCTM (returned
// by NewFakeRPCTM)
func Run(t *testing.T, client tmclient.TabletManagerClient, tablet *topodatapb.Tablet, fakeTM tabletmanager.RPCTM) {
	ctx := context.Background()

	restoreFromBackupRequest := &tabletmanagerdatapb.RestoreFromBackupRequest{
		BackupTime: protoutil.TimeToProto(time.Time{}),
	}
	checkThrottlerRequest := &tabletmanagerdatapb.CheckThrottlerRequest{
		AppName: "test",
	}

	// Test RPC specific methods of the interface.
	tmRPCTestDialExpiredContext(ctx, t, client, tablet)
	tmRPCTestRPCTimeout(ctx, t, client, tablet, fakeTM.(*fakeRPCTM))

	// Various read-only methods
	tmRPCTestPing(ctx, t, client, tablet)
	tmRPCTestGetSchema(ctx, t, client, tablet)
	tmRPCTestGetPermissions(ctx, t, client, tablet)
	tmRPCTestGetGlobalStatusVars(ctx, t, client, tablet)
	tmRPCTestGetUnresolvedTransactions(ctx, t, client, tablet)
	tmRPCTestReadTransaction(ctx, t, client, tablet)
	tmRPCTestGetTransactionInfo(ctx, t, client, tablet)

	// Various read-write methods
	tmRPCTestSetReadOnly(ctx, t, client, tablet)
	tmRPCTestChangeType(ctx, t, client, tablet)
	tmRPCTestSleep(ctx, t, client, tablet)
	tmRPCTestExecuteHook(ctx, t, client, tablet)
	tmRPCTestExecuteHookInvalidName(ctx, t, client, tablet)
	tmRPCTestRefreshState(ctx, t, client, tablet)
	tmRPCTestRunHealthCheck(ctx, t, client, tablet)
	tmRPCTestReloadSchema(ctx, t, client, tablet)
	tmRPCTestPreflightSchema(ctx, t, client, tablet)
	tmRPCTestApplySchema(ctx, t, client, tablet)
	tmRPCTestExecuteFetch(ctx, t, client, tablet)

	// Replication related methods
	tmRPCTestPrimaryPosition(ctx, t, client, tablet)

	tmRPCTestReplicationStatus(ctx, t, client, tablet)
	tmRPCTestFullStatus(ctx, t, client, tablet)
	tmRPCTestPrimaryPosition(ctx, t, client, tablet)
	tmRPCTestStopReplication(ctx, t, client, tablet)
	tmRPCTestStopReplicationMinimum(ctx, t, client, tablet)
	tmRPCTestStartReplication(ctx, t, client, tablet)
	tmRPCTestRestartReplication(ctx, t, client, tablet)
	tmRPCTestStartReplicationUntilAfter(ctx, t, client, tablet)
	tmRPCTestGetReplicas(ctx, t, client, tablet)

	// VReplication methods
	tmRPCTestVReplicationExec(ctx, t, client, tablet)
	tmRPCTestVReplicationWaitForPos(ctx, t, client, tablet)

	// Reparenting related functions
	tmRPCTestResetReplication(ctx, t, client, tablet)
	tmRPCTestInitPrimary(ctx, t, client, tablet)
	tmRPCTestPopulateReparentJournal(ctx, t, client, tablet)
	tmRPCTestReadReparentJournalInfo(ctx, t, client, tablet)
	tmRPCTestDemotePrimary(ctx, t, client, tablet)
	tmRPCTestUndoDemotePrimary(ctx, t, client, tablet)
	tmRPCTestSetReplicationSource(ctx, t, client, tablet)
	tmRPCTestStopReplicationAndGetStatus(ctx, t, client, tablet)
	tmRPCTestPromoteReplica(ctx, t, client, tablet)

	tmRPCTestInitReplica(ctx, t, client, tablet)
	tmRPCTestReplicaWasPromoted(ctx, t, client, tablet)
	tmRPCTestReplicaWasRestarted(ctx, t, client, tablet)
	tmRPCTestResetReplicationParameters(ctx, t, client, tablet)

	// Backup / restore related methods
	tmRPCTestBackup(ctx, t, client, tablet)
	tmRPCTestRestoreFromBackup(ctx, t, client, tablet, restoreFromBackupRequest)

	// Buffer pool warm-up related methods
	tmRPCTestLoadBufferPoolPagesFromPrimary(ctx, t, client, tablet)
	tmRPCTestRestartWithBufferPoolPrewarm(ctx, t, client, tablet)
	tmRPCTestSendBufferPoolPages(ctx, t, client, tablet)
	tmRPCTestGetBufferPoolPageLoadStatus(ctx, t, client, tablet)

	// Throttler related methods
	tmRPCTestCheckThrottler(ctx, t, client, tablet, checkThrottlerRequest)

	//
	// Tests panic handling everywhere now
	//
	fakeTM.(*fakeRPCTM).panics = true

	// Various read-only methods
	tmRPCTestPingPanic(ctx, t, client, tablet)
	tmRPCTestGetSchemaPanic(ctx, t, client, tablet)
	tmRPCTestGetPermissionsPanic(ctx, t, client, tablet)
	tmRPCTestGetGlobalStatusVarsPanic(ctx, t, client, tablet)
	tmRPCTestGetUnresolvedTransactionsPanic(ctx, t, client, tablet)
	tmRPCTestReadTransactionPanic(ctx, t, client, tablet)
	tmRPCTestGetTransactionInfoPanic(ctx, t, client, tablet)

	// Various read-write methods
	tmRPCTestSetReadOnlyPanic(ctx, t, client, tablet)
	tmRPCTestChangeTypePanic(ctx, t, client, tablet)
	tmRPCTestSleepPanic(ctx, t, client, tablet)
	tmRPCTestExecuteHookPanic(ctx, t, client, tablet)
	tmRPCTestRefreshStatePanic(ctx, t, client, tablet)
	tmRPCTestRunHealthCheckPanic(ctx, t, client, tablet)
	tmRPCTestReloadSchemaPanic(ctx, t, client, tablet)
	tmRPCTestPreflightSchemaPanic(ctx, t, client, tablet)
	tmRPCTestApplySchemaPanic(ctx, t, client, tablet)
	tmRPCTestExecuteFetchPanic(ctx, t, client, tablet)

	// Replication related methods
	tmRPCTestPrimaryPositionPanic(ctx, t, client, tablet)
	tmRPCTestReplicationStatusPanic(ctx, t, client, tablet)
	tmRPCTestFullStatusPanic(ctx, t, client, tablet)
	tmRPCTestStopReplicationPanic(ctx, t, client, tablet)
	tmRPCTestStopReplicationMinimumPanic(ctx, t, client, tablet)
	tmRPCTestStartReplicationPanic(ctx, t, client, tablet)
	tmRPCTestRestartReplicationPanic(ctx, t, client, tablet)
	tmRPCTestGetReplicasPanic(ctx, t, client, tablet)
	// VReplication methods
	tmRPCTestVReplicationExecPanic(ctx, t, client, tablet)
	tmRPCTestVReplicationWaitForPosPanic(ctx, t, client, tablet)

	// Reparenting related functions
	tmRPCTestResetReplicationPanic(ctx, t, client, tablet)
	tmRPCTestInitPrimaryPanic(ctx, t, client, tablet)
	tmRPCTestPopulateReparentJournalPanic(ctx, t, client, tablet)
	tmRPCTestReadReparentJournalInfoPanic(ctx, t, client, tablet)
	tmRPCTestWaitForPositionPanic(ctx, t, client, tablet)
	tmRPCTestDemotePrimaryPanic(ctx, t, client, tablet)
	tmRPCTestUndoDemotePrimaryPanic(ctx, t, client, tablet)
	tmRPCTestSetReplicationSourcePanic(ctx, t, client, tablet)
	tmRPCTestStopReplicationAndGetStatusPanic(ctx, t, client, tablet)
	tmRPCTestPromoteReplicaPanic(ctx, t, client, tablet)

	tmRPCTestInitReplicaPanic(ctx, t, client, tablet)
	tmRPCTestReplicaWasPromotedPanic(ctx, t, client, tablet)
	tmRPCTestResetReplicationParametersPanic(ctx, t, client, tablet)
	tmRPCTestReplicaWasRestartedPanic(ctx, t, client, tablet)
	// Backup / restore related methods
	tmRPCTestBackupPanic(ctx, t, client, tablet)
	tmRPCTestRestoreFromBackupPanic(ctx, t, client, tablet, restoreFromBackupRequest)

	// Buffer pool warm-up related methods
	tmRPCTestLoadBufferPoolPagesFromPrimaryPanic(ctx, t, client, tablet)
	tmRPCTestRestartWithBufferPoolPrewarmPanic(ctx, t, client, tablet)
	tmRPCTestSendBufferPoolPagesPanic(ctx, t, client, tablet)
	tmRPCTestGetBufferPoolPageLoadStatusPanic(ctx, t, client, tablet)

	client.Close()
}
