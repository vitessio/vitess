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

package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/protoutil"
	"vitess.io/vitess/go/sqltypes"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
	_ "vitess.io/vitess/go/vt/vtctl/grpcvtctldclient"
	"vitess.io/vitess/go/vt/vtctl/vtctldclient"
)

//go:embed index.html
var indexHTML []byte

const (
	vtctldAAddr = "127.0.0.1:15991"
	vtctldBAddr = "127.0.0.1:15992"
	vtgateAAddr = "127.0.0.1:15306"
	vtgateBAddr = "127.0.0.1:15307"
	vtgateAHTTP = "http://127.0.0.1:15001/debug/vars"
	vtgateBHTTP = "http://127.0.0.1:15002/debug/vars"
	workflow    = "to_fed"
	keyspace    = "commerce"
)

// workerState tracks a persistent MySQL TCP load generator against one vtgate.
type workerState struct {
	mu sync.Mutex

	name string

	addr string

	running bool

	stopCh chan struct{}

	acked int

	errors int

	lastErr string

	lastLatMs float64

	maxLatMs float64

	recentLatMs []float64

	payloads map[string]bool
}

func newWorkerState(name, addr string) *workerState {
	return &workerState{
		name:     name,
		addr:     addr,
		payloads: make(map[string]bool),
	}
}

func (w *workerState) start(logEvent func(level, msg string)) error {
	w.mu.Lock()
	if w.running {
		w.mu.Unlock()
		return nil
	}
	conn, err := connectMySQL(w.addr, keyspace)
	if err != nil {
		w.mu.Unlock()
		return err
	}
	stopCh := make(chan struct{})
	w.running = true
	w.stopCh = stopCh
	w.mu.Unlock()

	logEvent("info", fmt.Sprintf("Started persistent TCP load worker %s -> %s", w.name, w.addr))

	go func() {
		defer conn.Close()
		ticker := time.NewTicker(40 * time.Millisecond)
		defer ticker.Stop()
		seq := 0
		for {
			select {
			case <-stopCh:
				return
			case <-ticker.C:
				seq++
				payload := fmt.Sprintf("%s-%d-%d", w.name, time.Now().UnixNano(), seq)
				start := time.Now()
				_, err := conn.ExecuteFetch(fmt.Sprintf("INSERT INTO orders (payload, writer) VALUES ('%s', '%s')", payload, w.name), 1, false)
				latMs := float64(time.Since(start).Microseconds()) / 1000.0

				w.mu.Lock()
				w.lastLatMs = latMs
				if latMs > w.maxLatMs {
					w.maxLatMs = latMs
				}
				w.recentLatMs = append(w.recentLatMs, latMs)
				if len(w.recentLatMs) > 60 {
					w.recentLatMs = w.recentLatMs[len(w.recentLatMs)-60:]
				}
				if err != nil {
					w.errors++
					w.lastErr = err.Error()
				} else {
					w.acked++
					w.payloads[payload] = true
				}
				w.mu.Unlock()
			}
		}
	}()
	return nil
}

func (w *workerState) stop(logEvent func(level, msg string)) {
	w.mu.Lock()
	if !w.running {
		w.mu.Unlock()
		return
	}
	close(w.stopCh)
	w.running = false
	w.mu.Unlock()
	logEvent("info", "Stopped load worker "+w.name)
}

func (w *workerState) reset() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.running {
		close(w.stopCh)
		w.running = false
	}
	w.acked = 0
	w.errors = 0
	w.lastErr = ""
	w.lastLatMs = 0
	w.maxLatMs = 0
	w.recentLatMs = nil
	w.payloads = make(map[string]bool)
}

type workerSnapshot struct {
	Name        string    `json:"name"`
	Running     bool      `json:"running"`
	Acked       int       `json:"acked"`
	Errors      int       `json:"errors"`
	LastErr     string    `json:"lastErr"`
	LastLatMs   float64   `json:"lastLatMs"`
	MaxLatMs    float64   `json:"maxLatMs"`
	RecentLatMs []float64 `json:"recentLatMs"`
}

func (w *workerState) snapshot() workerSnapshot {
	w.mu.Lock()
	defer w.mu.Unlock()
	rec := make([]float64, len(w.recentLatMs))
	copy(rec, w.recentLatMs)
	return workerSnapshot{
		Name:        w.name,
		Running:     w.running,
		Acked:       w.acked,
		Errors:      w.errors,
		LastErr:     w.lastErr,
		LastLatMs:   w.lastLatMs,
		MaxLatMs:    w.maxLatMs,
		RecentLatMs: rec,
	}
}

type bufferMetrics struct {
	RequestsBuffered  map[string]float64 `json:"requestsBuffered"`
	SwitchedStops     map[string]float64 `json:"switchedStops"`
	FailoverDurations map[string]float64 `json:"failoverDurations"`
}

type clusterSnapshot struct {
	Up            bool              `json:"up"`
	PrimaryRows   int64             `json:"primaryRows"`
	PrimaryDenied bool              `json:"primaryDenied"`
	VTGatePrimary int64             `json:"vtgatePrimaryServerId"`
	VTGateReplica int64             `json:"vtgateReplicaServerId"`
	RoutingRules  map[string]string `json:"routingRules"`
	ExternalPeers []string          `json:"externalPeers"`
	Buffer        bufferMetrics     `json:"buffer"`
}

type migrationSnapshot struct {
	Active               bool   `json:"active"`
	Completed            bool   `json:"completed"`
	WritesSwitched       bool   `json:"writesSwitched"`
	ReplicaReadsSwitched bool   `json:"replicaReadsSwitched"`
	ForwardStatus        string `json:"forwardStatus"`
	ForwardPos           string `json:"forwardPos"`
	ReverseStatus        string `json:"reverseStatus"`
	ReversePos           string `json:"reversePos"`
}

type logEntry struct {
	Time  string `json:"time"`
	Level string `json:"level"`
	Msg   string `json:"msg"`
}

type fullState struct {
	Timestamp   string            `json:"timestamp"`
	ClusterA    clusterSnapshot   `json:"clusterA"`
	ClusterB    clusterSnapshot   `json:"clusterB"`
	Migration   migrationSnapshot `json:"migration"`
	WorkerA     workerSnapshot    `json:"workerA"`
	WorkerB     workerSnapshot    `json:"workerB"`
	TrackedRows int               `json:"trackedRows"`
	Events      []logEntry        `json:"events"`
	Busy        bool              `json:"busy"`
	BusyAction  string            `json:"busyAction"`
}

type app struct {
	pocDir string

	mu sync.Mutex

	clientA vtctldclient.VtctldClient

	clientB vtctldclient.VtctldClient

	workerA *workerState

	workerB *workerState

	extraPayloads map[string]bool

	completed bool

	busy bool

	busyAction string

	events []logEntry
}

func newApp(pocDir string) *app {
	return &app{
		pocDir:        pocDir,
		workerA:       newWorkerState("workerA", vtgateAAddr),
		workerB:       newWorkerState("workerB", vtgateBAddr),
		extraPayloads: make(map[string]bool),
	}
}

func (a *app) logEvent(level, msg string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.events = append(a.events, logEntry{
		Time:  time.Now().Format("15:04:05.000"),
		Level: level,
		Msg:   msg,
	})
	if len(a.events) > 80 {
		a.events = a.events[len(a.events)-80:]
	}
}

func (a *app) getClients(ctx context.Context) (vtctldclient.VtctldClient, vtctldclient.VtctldClient) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.clientA == nil {
		if c, err := vtctldclient.New(ctx, "grpc", vtctldAAddr); err == nil {
			a.clientA = c
		}
	}
	if a.clientB == nil {
		if c, err := vtctldclient.New(ctx, "grpc", vtctldBAddr); err == nil {
			a.clientB = c
		}
	}
	return a.clientA, a.clientB
}

func (a *app) resetClients() {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.clientA != nil {
		_ = a.clientA.Close()
		a.clientA = nil
	}
	if a.clientB != nil {
		_ = a.clientB.Close()
		a.clientB = nil
	}
}

func (a *app) pollCluster(ctx context.Context, client vtctldclient.VtctldClient, vtgateAddr, vtgateHTTP string) clusterSnapshot {
	snap := clusterSnapshot{
		RoutingRules: make(map[string]string),
		Buffer: bufferMetrics{
			RequestsBuffered:  make(map[string]float64),
			SwitchedStops:     make(map[string]float64),
			FailoverDurations: make(map[string]float64),
		},
	}
	if client == nil {
		return snap
	}

	pCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()

	if _, err := client.GetCellInfoNames(pCtx, &vtctldatapb.GetCellInfoNamesRequest{}); err != nil {
		return snap
	}
	snap.Up = true

	if shardResp, err := client.GetShard(pCtx, &vtctldatapb.GetShardRequest{Keyspace: keyspace, ShardName: "0"}); err == nil && shardResp.Shard != nil {
		for _, tc := range shardResp.Shard.Shard.GetTabletControls() {
			if tc.TabletType == topodatapb.TabletType_PRIMARY && len(tc.DeniedTables) > 0 {
				snap.PrimaryDenied = true
			}
		}
	}

	if rr, err := client.GetKeyspaceRoutingRules(pCtx, &vtctldatapb.GetKeyspaceRoutingRulesRequest{}); err == nil && rr.KeyspaceRoutingRules != nil {
		for _, r := range rr.KeyspaceRoutingRules.Rules {
			if r.ToExternalCluster != "" {
				snap.RoutingRules[r.FromKeyspace] = r.ToExternalCluster + "/" + r.ToKeyspace
			} else {
				snap.RoutingRules[r.FromKeyspace] = r.ToKeyspace
			}
		}
	}

	if mounts, err := client.MountList(pCtx, &vtctldatapb.MountListRequest{}); err == nil {
		snap.ExternalPeers = mounts.Names
	}

	if qr, err := client.ExecuteFetchAsDBA(pCtx, &vtctldatapb.ExecuteFetchAsDBARequest{
		TabletAlias: &topodatapb.TabletAlias{Cell: "zone1", Uid: 101},
		Query:       "SELECT COUNT(*) FROM vt_commerce.orders",
		MaxRows:     1,
	}); err == nil && qr.Result != nil {
		res := sqltypes.Proto3ToResult(qr.Result)
		if len(res.Rows) > 0 {
			snap.PrimaryRows, _ = res.Rows[0][0].ToInt64()
		}
	}

	if id, err := queryServerID(vtgateAddr, keyspace+"@primary"); err == nil {
		snap.VTGatePrimary = id
	}
	if id, err := queryServerID(vtgateAddr, keyspace+"@replica"); err == nil {
		snap.VTGateReplica = id
	}
	snap.Buffer = fetchBufferMetrics(vtgateHTTP)
	return snap
}

func (a *app) buildState(ctx context.Context) fullState {
	clientA, clientB := a.getClients(ctx)

	var wg sync.WaitGroup
	var cA, cB clusterSnapshot
	var mig migrationSnapshot

	wg.Add(3)
	go func() {
		defer wg.Done()
		cA = a.pollCluster(ctx, clientA, vtgateAAddr, vtgateAHTTP)
	}()
	go func() {
		defer wg.Done()
		cB = a.pollCluster(ctx, clientB, vtgateBAddr, vtgateBHTTP)
	}()
	go func() {
		defer wg.Done()
		if clientB == nil {
			return
		}
		mCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
		defer cancel()
		st, err := clientB.ClusterMigrateStatus(mCtx, &vtctldatapb.ClusterMigrateStatusRequest{
			TargetKeyspace: keyspace,
			Workflow:       workflow,
		})
		if err != nil || st == nil {
			return
		}
		mig.Active = true
		mig.WritesSwitched = st.WritesSwitched
		mig.ReplicaReadsSwitched = st.ReplicaReadsSwitched
		mig.ForwardStatus, mig.ForwardPos = extractStreamState(st.ForwardStatus)
		mig.ReverseStatus, mig.ReversePos = extractStreamState(st.ReverseStatus)
	}()
	wg.Wait()

	a.mu.Lock()
	mig.Completed = a.completed
	events := append([]logEntry(nil), a.events...)
	busy := a.busy
	busyAction := a.busyAction
	extraCount := len(a.extraPayloads)
	a.mu.Unlock()

	wA := a.workerA.snapshot()
	wB := a.workerB.snapshot()

	return fullState{
		Timestamp:   time.Now().Format("15:04:05"),
		ClusterA:    cA,
		ClusterB:    cB,
		Migration:   mig,
		WorkerA:     wA,
		WorkerB:     wB,
		TrackedRows: wA.Acked + wB.Acked + extraCount,
		Events:      events,
		Busy:        busy,
		BusyAction:  busyAction,
	}
}

func extractStreamState(ws *vtctldatapb.WorkflowStatusResponse) (status, pos string) {
	if ws == nil {
		return "None", ""
	}
	for _, ss := range ws.ShardStreams {
		for _, st := range ss.Streams {
			return st.Status, st.Position
		}
	}
	return "None", ""
}

func (a *app) withAction(name string, fn func(ctx context.Context) (string, error)) (string, error) {
	a.mu.Lock()
	if a.busy {
		a.mu.Unlock()
		return "", fmt.Errorf("another action (%s) is already running", a.busyAction)
	}
	a.busy = true
	a.busyAction = name
	a.mu.Unlock()

	defer func() {
		a.mu.Lock()
		a.busy = false
		a.busyAction = ""
		a.mu.Unlock()
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	msg, err := fn(ctx)
	if err != nil {
		a.logEvent("error", fmt.Sprintf("%s failed: %v", name, err))
		return "", err
	}
	a.logEvent("ok", fmt.Sprintf("%s: %s", name, msg))
	return msg, nil
}

func (a *app) handleAction(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	action := strings.TrimPrefix(r.URL.Path, "/api/action/")
	var (
		msg string
		err error
	)

	switch action {
	case "workerA/start":
		err = a.workerA.start(a.logEvent)
		msg = "workerA started"
	case "workerA/stop":
		a.workerA.stop(a.logEvent)
		msg = "workerA stopped"
	case "workerB/start":
		err = a.workerB.start(a.logEvent)
		msg = "workerB started"
	case "workerB/stop":
		a.workerB.stop(a.logEvent)
		msg = "workerB stopped"

	case "seed":
		msg, err = a.withAction("Seed 50 rows", func(ctx context.Context) (string, error) {
			conn, err := connectMySQL(vtgateAAddr, keyspace)
			if err != nil {
				return "", err
			}
			defer conn.Close()
			base := time.Now().UnixNano()
			for i := 1; i <= 50; i++ {
				p := fmt.Sprintf("seed-%d-%d", base, i)
				if _, err := conn.ExecuteFetch(fmt.Sprintf("INSERT INTO orders (payload, writer) VALUES ('%s', 'seed')", p), 1, false); err != nil {
					return "", err
				}
				a.mu.Lock()
				a.extraPayloads[p] = true
				a.mu.Unlock()
			}
			return "inserted 50 seed rows on Cluster A", nil
		})

	case "create":
		msg, err = a.withAction("ClusterMigrate create", func(ctx context.Context) (string, error) {
			_, clientB := a.getClients(ctx)
			if clientB == nil {
				return "", errors.New("vtctld-b not connected")
			}
			_, err := clientB.ClusterMigrateCreate(ctx, &vtctldatapb.ClusterMigrateCreateRequest{
				Workflow:       workflow,
				SourceKeyspace: keyspace,
				TargetKeyspace: keyspace,
				SourceCluster:  "cluster_a",
				TargetCluster:  "cluster_b",
				SourceTopo: &topodatapb.TopoConfig{
					TopoType: "etcd2",
					Server:   "etcd-a:2379",
					Root:     "/vitess/a/global",
					Cells:    []string{"zone1"},
				},
				TargetTopo: &topodatapb.TopoConfig{
					TopoType: "etcd2",
					Server:   "etcd-b:2379",
					Root:     "/vitess/b/global",
					Cells:    []string{"zone1"},
				},
				Cells:       []string{"zone1"},
				TabletTypes: []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
				AutoStart:   true,
			})
			if err != nil {
				return "", err
			}
			a.mu.Lock()
			a.completed = false
			a.mu.Unlock()
			return "registered peers, pre-warmed vtgates, started VReplication A -> B", nil
		})

	case "switch-reads":
		msg, err = a.withAction("SwitchTraffic (REPLICA)", func(ctx context.Context) (string, error) {
			_, clientB := a.getClients(ctx)
			resp, err := clientB.ClusterMigrateSwitchTraffic(ctx, &vtctldatapb.ClusterMigrateSwitchTrafficRequest{
				TargetKeyspace: keyspace,
				Workflow:       workflow,
				TabletTypes:    []topodatapb.TabletType{topodatapb.TabletType_REPLICA},
				Timeout:        protoutil.DurationToProto(30 * time.Second),
			})
			if err != nil {
				return "", err
			}
			return resp.CurrentState, nil
		})

	case "switch-writes":
		msg, err = a.withAction("SwitchTraffic (PRIMARY)", func(ctx context.Context) (string, error) {
			_, clientB := a.getClients(ctx)
			resp, err := clientB.ClusterMigrateSwitchTraffic(ctx, &vtctldatapb.ClusterMigrateSwitchTrafficRequest{
				TargetKeyspace: keyspace,
				Workflow:       workflow,
				TabletTypes:    []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
				Timeout:        protoutil.DurationToProto(30 * time.Second),
			})
			if err != nil {
				return "", err
			}
			return resp.CurrentState, nil
		})

	case "reverse-writes":
		msg, err = a.withAction("ReverseTraffic (PRIMARY)", func(ctx context.Context) (string, error) {
			_, clientB := a.getClients(ctx)
			resp, err := clientB.ClusterMigrateReverseTraffic(ctx, &vtctldatapb.ClusterMigrateSwitchTrafficRequest{
				TargetKeyspace: keyspace,
				Workflow:       workflow,
				TabletTypes:    []topodatapb.TabletType{topodatapb.TabletType_PRIMARY},
				Timeout:        protoutil.DurationToProto(30 * time.Second),
			})
			if err != nil {
				return "", err
			}
			return resp.CurrentState, nil
		})

	case "reverse-reads":
		msg, err = a.withAction("ReverseTraffic (REPLICA)", func(ctx context.Context) (string, error) {
			_, clientB := a.getClients(ctx)
			resp, err := clientB.ClusterMigrateReverseTraffic(ctx, &vtctldatapb.ClusterMigrateSwitchTrafficRequest{
				TargetKeyspace: keyspace,
				Workflow:       workflow,
				TabletTypes:    []topodatapb.TabletType{topodatapb.TabletType_REPLICA},
				Timeout:        protoutil.DurationToProto(30 * time.Second),
			})
			if err != nil {
				return "", err
			}
			return resp.CurrentState, nil
		})

	case "tx-test":
		msg, err = a.withAction("Multi-statement Tx on vtgate-a", func(ctx context.Context) (string, error) {
			conn, err := connectMySQL(vtgateAAddr, keyspace)
			if err != nil {
				return "", err
			}
			defer conn.Close()
			idQR, err := conn.ExecuteFetch("SELECT @@server_id", 1, false)
			if err != nil {
				return "", err
			}
			srvID, _ := idQR.Rows[0][0].ToInt64()
			if _, err := conn.ExecuteFetch("BEGIN", 1, false); err != nil {
				return "", err
			}
			p1 := fmt.Sprintf("tx-%d-1", time.Now().UnixNano())
			p2 := fmt.Sprintf("tx-%d-2", time.Now().UnixNano())
			if _, err := conn.ExecuteFetch(fmt.Sprintf("INSERT INTO orders (payload, writer) VALUES ('%s', 'tx')", p1), 1, false); err != nil {
				_, _ = conn.ExecuteFetch("ROLLBACK", 1, false)
				return "", err
			}
			if _, err := conn.ExecuteFetch(fmt.Sprintf("INSERT INTO orders (payload, writer) VALUES ('%s', 'tx')", p2), 1, false); err != nil {
				_, _ = conn.ExecuteFetch("ROLLBACK", 1, false)
				return "", err
			}
			if _, err := conn.ExecuteFetch("COMMIT", 1, false); err != nil {
				return "", err
			}
			a.mu.Lock()
			a.extraPayloads[p1] = true
			a.extraPayloads[p2] = true
			a.mu.Unlock()
			return fmt.Sprintf("BEGIN + 2 INSERTs + COMMIT succeeded on server_id=%d through vtgate-a", srvID), nil
		})

	case "complete":
		msg, err = a.withAction("ClusterMigrate complete", func(ctx context.Context) (string, error) {
			a.workerA.stop(a.logEvent)
			_, clientB := a.getClients(ctx)
			resp, err := clientB.ClusterMigrateComplete(ctx, &vtctldatapb.ClusterMigrateCompleteRequest{
				TargetKeyspace: keyspace,
				Workflow:       workflow,
				CleanupSource:  true,
			})
			if err != nil {
				return "", err
			}
			a.mu.Lock()
			a.completed = true
			a.mu.Unlock()
			return resp.Summary, nil
		})

	case "destroy-a":
		msg, err = a.withAction("Destroy Cluster A & verify parity", func(ctx context.Context) (string, error) {
			a.workerA.stop(a.logEvent)
			a.workerB.stop(a.logEvent)
			cmd := exec.CommandContext(ctx, "docker", "rm", "-f", "cm-vtgate-a", "cm-vtctld-a", "cm-tablet-a1", "cm-tablet-a2", "cm-etcd-a")
			if out, err := cmd.CombinedOutput(); err != nil {
				return "", fmt.Errorf("%w: %s", err, string(out))
			}

			expected := make(map[string]bool)
			a.workerA.mu.Lock()
			for p := range a.workerA.payloads {
				expected[p] = true
			}
			a.workerA.mu.Unlock()
			a.workerB.mu.Lock()
			for p := range a.workerB.payloads {
				expected[p] = true
			}
			a.workerB.mu.Unlock()
			a.mu.Lock()
			for p := range a.extraPayloads {
				expected[p] = true
			}
			a.mu.Unlock()

			conn, err := connectMySQL(vtgateBAddr, keyspace)
			if err != nil {
				return "", err
			}
			defer conn.Close()
			qr, err := conn.ExecuteFetch("SELECT payload FROM orders", 200000, false)
			if err != nil {
				return "", err
			}
			seen := make(map[string]int, len(qr.Rows))
			for _, row := range qr.Rows {
				seen[row[0].ToString()]++
			}
			missing, dupes := 0, 0
			for p := range expected {
				if seen[p] == 0 {
					missing++
				} else if seen[p] > 1 {
					dupes++
				}
			}
			if missing > 0 || dupes > 0 {
				return "", fmt.Errorf("parity mismatch: expected=%d actual=%d missing=%d dupes=%d", len(expected), len(seen), missing, dupes)
			}
			return fmt.Sprintf("Cluster A destroyed! Verified %d/%d acknowledged rows on standalone Cluster B (0 missing, 0 dupes)", len(expected), len(seen)), nil
		})

	case "reset":
		msg, err = a.withAction("Reset both Docker clusters", func(ctx context.Context) (string, error) {
			a.workerA.reset()
			a.workerB.reset()
			a.resetClients()
			a.mu.Lock()
			a.extraPayloads = make(map[string]bool)
			a.completed = false
			a.mu.Unlock()
			cmd := exec.CommandContext(ctx, filepath.Join(a.pocDir, "up.sh"))
			out, err := cmd.CombinedOutput()
			if err != nil {
				return "", fmt.Errorf("%w: %s", err, string(out))
			}
			return "rebuilt fresh Cluster A and Cluster B (MySQL 8.4 + etcd)", nil
		})

	default:
		http.Error(w, "unknown action: "+action, http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": err.Error()})
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "message": msg})
}

func connectMySQL(addr, db string) (*mysql.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	parts := strings.Split(addr, ":")
	port, _ := strconv.Atoi(parts[1])
	return mysql.Connect(ctx, &mysql.ConnParams{
		Host:   parts[0],
		Port:   port,
		Uname:  "root",
		DbName: db,
	})
}

func queryServerID(addr, dbTarget string) (int64, error) {
	conn, err := connectMySQL(addr, dbTarget)
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	qr, err := conn.ExecuteFetch("SELECT @@server_id", 1, false)
	if err != nil || len(qr.Rows) == 0 {
		return 0, fmt.Errorf("server_id query failed: %v", err)
	}
	return qr.Rows[0][0].ToInt64()
}

func fetchBufferMetrics(url string) bufferMetrics {
	bm := bufferMetrics{
		RequestsBuffered:  make(map[string]float64),
		SwitchedStops:     make(map[string]float64),
		FailoverDurations: make(map[string]float64),
	}
	client := &http.Client{Timeout: 800 * time.Millisecond}
	resp, err := client.Get(url)
	if err != nil {
		return bm
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return bm
	}
	var raw map[string]any
	if err := json.Unmarshal(body, &raw); err != nil {
		return bm
	}
	if m, ok := raw["BufferRequestsBuffered"].(map[string]any); ok {
		for k, v := range m {
			if f, ok := v.(float64); ok {
				bm.RequestsBuffered[k] = f
			}
		}
	}
	if m, ok := raw["BufferStops"].(map[string]any); ok {
		for k, v := range m {
			if before, ok0 := strings.CutSuffix(k, ".MoveTablesSwitchedTraffic"); ok0 {
				if f, ok := v.(float64); ok {
					bm.SwitchedStops[before] = f
				}
			}
		}
	}
	if m, ok := raw["BufferLastFailoverDurationMs"].(map[string]any); ok {
		for k, v := range m {
			if f, ok := v.(float64); ok {
				bm.FailoverDurations[k] = f
			}
		}
	}
	return bm
}

func main() {
	listen := flag.String("listen", "127.0.0.1:18080", "HTTP listen address")
	pocDir := flag.String("poc-dir", "examples/cluster_migrate_poc", "path to cluster_migrate_poc scripts")
	flag.Parse()

	absDir, err := filepath.Abs(*pocDir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "resolve poc-dir: %v\n", err)
		os.Exit(1)
	}

	application := newApp(absDir)
	application.logEvent("info", "Live visualizer connected to Docker Vitess clusters (Cluster A :15306, Cluster B :15307)")

	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(indexHTML)
	})
	mux.HandleFunc("/api/state", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		st := application.buildState(r.Context())
		_ = json.NewEncoder(w).Encode(st)
	})
	mux.HandleFunc("/api/action/", application.handleAction)

	fmt.Printf("ClusterMigrate Live Visualizer listening on http://%s\n", *listen)
	if err := http.ListenAndServe(*listen, mux); err != nil {
		fmt.Fprintf(os.Stderr, "server error: %v\n", err)
		os.Exit(1)
	}
}
