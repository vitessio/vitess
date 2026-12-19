/*
Copyright 2022 The Vitess Authors.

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

package topoconncache

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/test/endtoend/cluster"
	"vitess.io/vitess/go/test/endtoend/throttler"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/throttlerapp"
)

/*
1. In steady state check the numbers of tablets through 'ListAllTablets'.
2. Now delete 'zone2' and 'ListAllTablets' should return only primary tablets
3. Add the cell back with same name but at different location in topo.
4. 'ListAllTablets' should return all the new tablets.
*/
func TestVtctldListAllTablets(t *testing.T) {
	testURL(t, vtctldHealthCheckURL(), "vtctld health check url")

	testListAllTablets(t)
	testRepointUnderVTGate(t)
	testFailedRepoint(t)
	deleteCell(t)
	addCellback(t)
	testThrottlerInventoryReads(t)
}

// testThrottlerInventoryReads enables the tablet throttler and counts each
// primary's topo operations on the global cell over three of its inventory
// refreshes. It checks each primary first, so that the throttler is active and
// refreshes every 10s rather than at the dormant pace. A refresh reads the shard's tablets with
// one List of the cells and one Get of the shard record, whatever the
// number of cells and tablets in the shard (here two cells and three
// tablets): it reads each cell's CellInfo once, from the List, rather than
// once per replication graph and tablet record through ConnForCell.
func testThrottlerInventoryReads(t *testing.T) {
	throttler.EnableLagThrottlerAndWaitForStatus(t, clusterInstance)

	primaries := []*cluster.Vttablet{shard1Primary, shard2Primary}
	start := make(map[string]map[string]float64, len(primaries))
	now := make(map[string]map[string]float64, len(primaries))
	for _, primary := range primaries {
		ops, ok := globalTopoOps(primary)
		require.True(t, ok, "reading %s's vars", primary.Alias)
		start[primary.Alias] = ops
	}
	// An enabled throttler that nobody checks is dormant and refreshes its
	// inventory once a minute. Empty CheckFlags request heartbeats, which ends
	// dormancy: the throttler refreshes at once and then every 10 seconds, for a
	// minute after the check, which is ample for the three refreshes counted below.
	for _, primary := range primaries {
		_, err := throttler.CheckThrottler(&clusterInstance.VtctldClientProcess, primary, throttlerapp.TestingName, &throttle.CheckFlags{})
		require.NoError(t, err, "checking %s's throttler", primary.Alias)
	}
	require.Eventually(t, func() bool {
		for _, primary := range primaries {
			ops, ok := globalTopoOps(primary)
			if !ok {
				return false
			}
			now[primary.Alias] = ops
			if ops["List"]-start[primary.Alias]["List"] < 3 {
				return false
			}
		}
		return true
	}, time.Minute, time.Second, "waiting for three inventory refreshes on each primary: global topo operations at start %v, now %v", start, now)

	for _, primary := range primaries {
		t.Run(primary.Alias, func(t *testing.T) {
			lists := now[primary.Alias]["List"] - start[primary.Alias]["List"]
			assert.Zero(t, now[primary.Alias]["ListDir"]-start[primary.Alias]["ListDir"], "ListDir of the cells over %v refreshes", lists)
			// One Get of the shard record per refresh, give or take a
			// refresh in flight at either sample.
			assert.InDelta(t, lists, now[primary.Alias]["Get"]-start[primary.Alias]["Get"], 1, "global Gets over %v refreshes", lists)
		})
	}
}

// globalTopoOps returns the tablet's count of topo operations on the global
// cell, by operation, from its TopologyConnOperations vars.
func globalTopoOps(tablet *cluster.Vttablet) (map[string]float64, bool) {
	vars := tablet.VttabletProcess.GetVars()
	if vars == nil {
		return nil, false
	}
	ops, _ := vars["TopologyConnOperations"].(map[string]any)
	histograms, _ := ops["Histograms"].(map[string]any)
	counts := make(map[string]float64)
	for key, histogram := range histograms {
		// A key is <operation>.<cell>.
		op, cell, found := strings.Cut(key, ".")
		if !found || cell != topo.GlobalCell {
			continue
		}
		h, _ := histogram.(map[string]any)
		counts[op], _ = h["Count"].(float64)
	}
	return counts, true
}

func vtctldHealthCheckURL() string {
	return fmt.Sprintf("http://%s:%d/debug/health", clusterInstance.Hostname, clusterInstance.VtctldHTTPPort)
}

// testRepointUnderVTGate re-points cell1 to another address of the same topo server, so that only vtgate's
// connection to the cell is replaced, and checks that vtgate's SrvVSchema watch follows: a VSchema change applied
// after the re-point reaches vtgate. Closing the replaced connection used to end etcd2 watches without an error, and
// vtgate kept serving the VSchema it had until it was restarted.
func testRepointUnderVTGate(t *testing.T) {
	// vtgate's tablet watcher reads cell1 every second, which replaces the connection soon after the re-point.
	extraArgs := clusterInstance.VtGateExtraArgs
	clusterInstance.VtGateExtraArgs = append(slices.Clone(extraArgs), "--tablet-refresh-interval", "1s")
	defer func() { clusterInstance.VtGateExtraArgs = extraArgs }()
	require.NoError(t, clusterInstance.StartVtgate())
	defer func() {
		require.NoError(t, clusterInstance.VtgateProcess.TearDown())
	}()

	// closedWatches counts the srvtopo watches in vtgate that ended because their connection was closed. Only the
	// replacement of vtgate's connection to the cell closes one while vtgate runs.
	closedWatches := func() int {
		logs, err := os.ReadFile(clusterInstance.VtgateProcess.ErrorLog)
		if err != nil {
			return 0
		}
		n := 0
		for line := range strings.SplitSeq(string(logs), "\n") {
			if strings.Contains(line, "ResilientWatch stream failed") && strings.Contains(line, "connection closed") {
				n++
			}
		}
		return n
	}

	vtctld := clusterInstance.VtctldClientProcess
	out, err := vtctld.ExecuteCommandWithOutput("GetCellInfo", cell1)
	require.NoError(t, err)
	var cellInfo struct {
		ServerAddress string `json:"server_address"`
	}
	require.NoError(t, json.Unmarshal([]byte(out), &cellInfo), out)
	original := cellInfo.ServerAddress
	var other string
	switch {
	case strings.HasPrefix(original, "localhost:"):
		other = "127.0.0.1:" + strings.TrimPrefix(original, "localhost:")
	case strings.HasPrefix(original, "127.0.0.1:"):
		other = "localhost:" + strings.TrimPrefix(original, "127.0.0.1:")
	default:
		require.FailNow(t, "unexpected cell1 server address", original)
	}

	require.Zero(t, closedWatches(), "vtgate logged a closed watch before the re-point")
	require.NoError(t, vtctld.ExecuteCommand("UpdateCellInfo", "--server-address", other, cell1))
	defer func() {
		require.NoError(t, vtctld.ExecuteCommand("UpdateCellInfo", "--server-address", original, cell1))
	}()
	// vtgate's tablet watcher reads the cell, which replaces vtgate's connection to it and closes the old one. The
	// watches on the old connection then end with a connection-closed error, which srvtopo logs and retries on the
	// new connection. Waiting for that makes sure that the VSchema change below can only reach vtgate through a watch
	// on the new connection.
	require.Eventually(t, func() bool {
		return closedWatches() > 0
	}, 30*time.Second, 200*time.Millisecond, "vtgate's srvtopo watches did not end with a closed-connection error when its connection to cell1 was replaced")

	newTable := tableName + "_repoint"
	require.NoError(t, vtctld.ApplyVSchema(keyspaceName, fmt.Sprintf(vSchemaTwoTables, tableName, newTable)))
	// Restore the keyspace's VSchema for the steps that follow, also if this step fails.
	defer func() {
		require.NoError(t, vtctld.ApplyVSchema(keyspaceName, fmt.Sprintf(vSchema, tableName)))
	}()
	require.Eventually(t, func() bool {
		vs, err := clusterInstance.VtgateProcess.ReadVSchema()
		if err != nil {
			return false
		}
		keyspaces, _ := (*vs).(map[string]any)["keyspaces"].(map[string]any)
		keyspace, _ := keyspaces[keyspaceName].(map[string]any)
		tables, _ := keyspace["tables"].(map[string]any)
		_, ok := tables[newTable]
		return ok
	}, 30*time.Second, 500*time.Millisecond, "vtgate did not pick up a VSchema change made after cell1 was re-pointed")
}

// testFailedRepoint points cell2 at an address that refuses connections, as a typo in UpdateCellInfo would, and
// checks that vtctld's reads of the cell fail rather than crash it, and that once the cell is pointed back,
// vtctld serves it again. Before topo.Server.ConnForCell kept the cached connection when connecting to the new
// address failed, the second read closed an already closed connection and vtctld panicked.
func testFailedRepoint(t *testing.T) {
	vtctld := clusterInstance.VtctldClientProcess
	// Nothing listens on port 1, so the connection is refused, and etcd2topo's Create reports that.
	err := vtctld.ExecuteCommand("UpdateCellInfo", "--server-address", "127.0.0.1:1", cell2)
	require.NoError(t, err)

	for range 2 {
		_, err = vtctld.ExecuteCommandWithOutput("GetTablets", "--cell", cell2)
		require.Error(t, err, "GetTablets found tablets in a cell whose topo server is unreachable")
	}
	// Stop here if vtctld died, rather than retry the commands below against it until the test times out.
	require.Equal(t, 200, getStatusForURL(vtctldHealthCheckURL()), "vtctld did not answer its health check after the failed re-point")

	err = vtctld.ExecuteCommand("UpdateCellInfo", "--server-address", vtctld.TopoServerAddress, cell2)
	require.NoError(t, err)
	testListAllTablets(t)
}

func testListAllTablets(t *testing.T) {
	// first w/o any filters, aside from cell
	result, err := clusterInstance.VtctldClientProcess.ExecuteCommandWithOutput("GetTablets")
	require.NoError(t, err)

	tablets := getAllTablets()
	tabletsFromCMD := strings.Split(result, "\n")
	tabletCountFromCMD := 0
	for _, line := range tabletsFromCMD {
		if len(line) > 0 {
			tabletCountFromCMD = tabletCountFromCMD + 1
			assert.Contains(t, tablets, strings.Split(line, " ")[0])
		}
	}
	assert.Equal(t, len(tablets), tabletCountFromCMD)
}

func deleteCell(t *testing.T) {
	// delete all tablets for cell2
	deleteTablet(t, shard1Replica)
	deleteTablet(t, shard2Replica)
	deleteTablet(t, shard1Rdonly)
	deleteTablet(t, shard2Rdonly)

	// Delete cell2 info from topo
	res, err := clusterInstance.VtctldClientProcess.ExecuteCommandWithOutput("DeleteCellInfo", "--force", cell2)
	t.Log(res)
	require.NoError(t, err)

	// update clusterInstance to remaining vttablets and shards
	shard1.Vttablets = []*cluster.Vttablet{shard1Primary}
	shard2.Vttablets = []*cluster.Vttablet{shard2Primary}
	clusterInstance.Keyspaces[0].Shards = []cluster.Shard{shard1, shard2}

	// Now list all tablets
	result, err := clusterInstance.VtctldClientProcess.ExecuteCommandWithOutput("GetTablets")
	require.NoError(t, err)

	tablets := getAllTablets()
	tabletsFromCMD := strings.Split(result, "\n")
	tabletCountFromCMD := 0

	for _, line := range tabletsFromCMD {
		if len(line) > 0 {
			tabletCountFromCMD = tabletCountFromCMD + 1
			assert.Contains(t, tablets, strings.Split(line, " ")[0])
		}
	}
	assert.Equal(t, len(tablets), tabletCountFromCMD)
}

func deleteTablet(t *testing.T, tablet *cluster.Vttablet) {
	var wg sync.WaitGroup
	wg.Add(1)
	go func(tablet *cluster.Vttablet) {
		defer wg.Done()
		_ = tablet.VttabletProcess.TearDown()
		_ = tablet.MysqlctlProcess.Stop()
		tablet.MysqlctlProcess.CleanupFiles(tablet.TabletUID)
	}(tablet)
	wg.Wait()

	err := clusterInstance.VtctldClientProcess.ExecuteCommand("DeleteTablets", tablet.Alias)
	require.NoError(t, err)
}

func addCellback(t *testing.T) {
	// creating new cell , with same name as previously deleted one but at a different root path.
	clusterInstance.VtctldClientProcess.TopoRootPath = "/org1/obj1/"

	err := clusterInstance.VtctldClientProcess.AddCellInfo(cell2)
	require.NoError(t, err)

	// create new vttablets
	shard1Replica = clusterInstance.NewVttabletInstance("replica", 0, cell2)
	shard1Rdonly = clusterInstance.NewVttabletInstance("rdonly", 0, cell2)
	shard2Replica = clusterInstance.NewVttabletInstance("replica", 0, cell2)
	shard2Rdonly = clusterInstance.NewVttabletInstance("rdonly", 0, cell2)

	// update clusterInstance to new vttablets and shards
	shard1.Vttablets = []*cluster.Vttablet{shard1Primary, shard1Replica, shard1Rdonly}
	shard2.Vttablets = []*cluster.Vttablet{shard2Primary, shard2Replica, shard2Rdonly}
	clusterInstance.Keyspaces[0].Shards = []cluster.Shard{shard1, shard2}

	// create sql process for vttablets
	var mysqlProcs []*exec.Cmd
	for _, tablet := range []*cluster.Vttablet{shard1Replica, shard1Rdonly, shard2Replica, shard2Rdonly} {
		mysqlctlProcess, err := cluster.MysqlCtlProcessInstance(tablet.TabletUID, tablet.MySQLPort, clusterInstance.TmpDirectory)
		require.NoError(t, err)
		tablet.MysqlctlProcess = *mysqlctlProcess
		tablet.VttabletProcess = cluster.VttabletProcessInstance(tablet.HTTPPort,
			tablet.GrpcPort,
			tablet.TabletUID,
			tablet.Cell,
			"",
			keyspaceName,
			clusterInstance.VtctldProcess.Port,
			tablet.Type,
			clusterInstance.TopoPort,
			hostname,
			clusterInstance.TmpDirectory,
			commonTabletArg,
			clusterInstance.DefaultCharset,
		)
		tablet.VttabletProcess.SupportsBackup = true
		proc, err := tablet.MysqlctlProcess.StartProcess()
		require.NoError(t, err)
		mysqlProcs = append(mysqlProcs, proc)
	}
	for _, proc := range mysqlProcs {
		err := proc.Wait()
		require.NoError(t, err)
	}

	for _, tablet := range []*cluster.Vttablet{shard1Replica, shard1Rdonly} {
		tablet.VttabletProcess.Shard = shard1.Name
		// The tablet should come up as serving since the primary for the shard already exists
		tablet.VttabletProcess.ServingStatus = "SERVING"
		err := tablet.VttabletProcess.Setup()
		require.NoError(t, err)
	}

	for _, tablet := range []*cluster.Vttablet{shard2Replica, shard2Rdonly} {
		tablet.VttabletProcess.Shard = shard2.Name
		// The tablet should come up as serving since the primary for the shard already exists
		tablet.VttabletProcess.ServingStatus = "SERVING"
		err := tablet.VttabletProcess.Setup()
		require.NoError(t, err)
	}

	shard1.Vttablets = append(shard1.Vttablets, shard1Replica)
	shard1.Vttablets = append(shard1.Vttablets, shard1Rdonly)
	shard2.Vttablets = append(shard2.Vttablets, shard2Replica)
	shard2.Vttablets = append(shard2.Vttablets, shard1Rdonly)

	result, err := clusterInstance.VtctldClientProcess.ExecuteCommandWithOutput("GetTablets")
	require.NoError(t, err)

	tablets := getAllTablets()
	tabletsFromCMD := strings.Split(result, "\n")
	tabletCountFromCMD := 0
	for _, line := range tabletsFromCMD {
		if len(line) > 0 {
			tabletCountFromCMD = tabletCountFromCMD + 1
			assert.Contains(t, tablets, strings.Split(line, " ")[0])
		}
	}
	assert.Equal(t, len(tablets), tabletCountFromCMD)
}

func getAllTablets() []string {
	tablets := make([]string, 0)
	for _, ks := range clusterInstance.Keyspaces {
		for _, shard := range ks.Shards {
			for _, tablet := range shard.Vttablets {
				tablets = append(tablets, tablet.Alias)
			}
		}
	}
	return tablets
}
