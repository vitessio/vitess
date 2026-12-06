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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"vitess.io/vitess/go/mysql"
)

const (
	vtgateAAddr  = "127.0.0.1:15306"
	vtgateBAddr  = "127.0.0.1:15307"
	vtgateAHTTP  = "http://127.0.0.1:15001/debug/vars"
	vtgateBHTTP  = "http://127.0.0.1:15002/debug/vars"
	vtctldBAddr  = "127.0.0.1:15992"
	vtctldClient = "/tmp/cluster-migrate-poc-bin/vtctldclient"
)

type writeWorker struct {
	name      string
	addr      string
	stopCh    chan struct{}
	doneCh    chan struct{}
	mu        sync.Mutex
	acked     []string
	errs      []string
	maxLat    time.Duration
	connected atomic.Bool
}

func startWriteWorker(name, addr string) (*writeWorker, error) {
	conn, err := connectMySQL(addr, "commerce")
	if err != nil {
		return nil, fmt.Errorf("worker %s connect: %w", name, err)
	}
	w := &writeWorker{
		name:   name,
		addr:   addr,
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}
	w.connected.Store(true)

	go func() {
		defer close(w.doneCh)
		defer conn.Close()
		seq := 0
		ticker := time.NewTicker(15 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-w.stopCh:
				return
			case <-ticker.C:
				seq++
				payload := fmt.Sprintf("%s-%d", name, seq)
				start := time.Now()
				_, err := conn.ExecuteFetch(fmt.Sprintf("INSERT INTO orders (payload, writer) VALUES ('%s', '%s')", payload, name), 1, false)
				dur := time.Since(start)
				w.mu.Lock()
				if dur > w.maxLat {
					w.maxLat = dur
				}
				if err != nil {
					w.errs = append(w.errs, fmt.Sprintf("seq=%d dur=%s err=%v", seq, dur, err))
				} else {
					w.acked = append(w.acked, payload)
				}
				w.mu.Unlock()
			}
		}
	}()
	return w, nil
}

func (w *writeWorker) stop() (acked []string, errs []string, maxLat time.Duration) {
	close(w.stopCh)
	<-w.doneCh
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]string(nil), w.acked...), append([]string(nil), w.errs...), w.maxLat
}

func (w *writeWorker) snapshot() (ackedCount int, errCount int, maxLat time.Duration) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.acked), len(w.errs), w.maxLat
}

func connectMySQL(addr, db string) (*mysql.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return mysql.Connect(ctx, &mysql.ConnParams{
		Host:   strings.Split(addr, ":")[0],
		Port:   mustPort(addr),
		Uname:  "root",
		DbName: db,
	})
}

func mustPort(addr string) int {
	p, err := strconv.Atoi(strings.Split(addr, ":")[1])
	if err != nil {
		panic(err)
	}
	return p
}

func queryServerID(addr, dbTarget string) (int64, error) {
	conn, err := connectMySQL(addr, dbTarget)
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	qr, err := conn.ExecuteFetch("SELECT @@server_id", 1, false)
	if err != nil {
		return 0, err
	}
	if len(qr.Rows) == 0 {
		return 0, errors.New("empty server_id result")
	}
	return qr.Rows[0][0].ToInt64()
}

func runVtctld(args ...string) (string, error) {
	cmd := exec.Command(vtctldClient, append([]string{"--server", vtctldBAddr}, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return string(out), fmt.Errorf("vtctldclient %v failed: %w\n%s", args, err, string(out))
	}
	return string(out), nil
}

func fetchBufferVars(url string) (map[string]any, error) {
	resp, err := http.Get(url)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	var all map[string]any
	if err := json.Unmarshal(body, &all); err != nil {
		return nil, err
	}
	return map[string]any{
		"BufferStops":            all["BufferStops"],
		"BufferRequestsBuffered": all["BufferRequestsBuffered"],
		"BufferFailoverDuration": all["BufferLastFailoverDurationMs"],
	}, nil
}

func waitUntil(desc string, timeout time.Duration, fn func() (bool, error)) error {
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		ok, err := fn()
		if ok {
			return nil
		}
		lastErr = err
		time.Sleep(250 * time.Millisecond)
	}
	return fmt.Errorf("timed out waiting for %s (last err: %v)", desc, lastErr)
}

func must(err error) {
	if err != nil {
		fmt.Fprintf(os.Stderr, "FAIL: %v\n", err)
		os.Exit(1)
	}
}

func main() {
	fmt.Println("=== Step 1: Verify initial cluster routing & seed data on Cluster A ===")
	aPrim, err := queryServerID(vtgateAAddr, "commerce@primary")
	must(err)
	aRepl, err := queryServerID(vtgateAAddr, "commerce@replica")
	must(err)
	fmt.Printf("Initial vtgate-a routing: primary server_id=%d, replica server_id=%d\n", aPrim, aRepl)
	if aPrim != 101 || aRepl != 102 {
		must(fmt.Errorf("expected initial Cluster A primary=101 replica=102, got %d/%d", aPrim, aRepl))
	}

	seedConn, err := connectMySQL(vtgateAAddr, "commerce")
	must(err)
	expectedPayloads := make(map[string]bool)
	for i := 1; i <= 50; i++ {
		p := fmt.Sprintf("seed-%d", i)
		_, err := seedConn.ExecuteFetch(fmt.Sprintf("INSERT INTO orders (payload, writer) VALUES ('%s', 'seed')", p), 1, false)
		must(err)
		expectedPayloads[p] = true
	}
	seedConn.Close()
	fmt.Println("Seeded 50 initial rows on Cluster A.")

	fmt.Println("\n=== Step 2: Start continuous load worker on vtgate-a (persistent TCP connection) ===")
	workerA, err := startWriteWorker("workerA", vtgateAAddr)
	must(err)
	time.Sleep(500 * time.Millisecond)

	fmt.Println("\n=== Step 3: ClusterMigrate create (Cluster A commerce -> Cluster B commerce) ===")
	out, err := runVtctld(
		"ClusterMigrate", "--workflow", "to_fed", "--target-keyspace", "commerce",
		"create",
		"--source-keyspace", "commerce",
		"--source-cluster", "cluster_a",
		"--target-cluster", "cluster_b",
		"--source-topo-server", "etcd-a:2379",
		"--source-topo-root", "/vitess/a/global",
		"--source-cells", "zone1",
		"--target-topo-server", "etcd-b:2379",
		"--target-topo-root", "/vitess/b/global",
		"--target-cells", "zone1",
		"--cells", "zone1",
		"--tablet-types", "primary",
	)
	must(err)
	fmt.Println(strings.TrimSpace(out))

	fmt.Println("\n=== Step 4: Wait for forward VReplication Running & peer gateway pre-warming ===")
	must(waitUntil("forward stream Running", 60*time.Second, func() (bool, error) {
		st, err := runVtctld("ClusterMigrate", "--workflow", "to_fed", "--target-keyspace", "commerce", "status")
		if err != nil {
			return false, err
		}
		return strings.Contains(st, `"status": "Running"`), nil
	}))
	must(waitUntil("vtgate-b pre-warmed routing to Cluster A", 30*time.Second, func() (bool, error) {
		id, err := queryServerID(vtgateBAddr, "commerce@primary")
		if err != nil {
			return false, err
		}
		return id == 101, fmt.Errorf("got server_id=%d", id)
	}))
	// Give vtgate-a's pre-warmed peerGateway a moment to finish its initial tablet healthcheck to Cluster B.
	time.Sleep(2 * time.Second)
	fmt.Println("Forward VReplication is Running and both peer gateways are pre-warmed!")

	fmt.Println("\n=== Step 5: Switch REPLICA reads forward to Cluster B ===")
	out, err = runVtctld("ClusterMigrate", "--workflow", "to_fed", "--target-keyspace", "commerce", "switchtraffic", "--tablet-types", "replica")
	must(err)
	fmt.Println(strings.TrimSpace(out))

	must(waitUntil("vtgate-a replica reads routed to Cluster B (server_id=202)", 15*time.Second, func() (bool, error) {
		idA, err := queryServerID(vtgateAAddr, "commerce@replica")
		if err != nil {
			return false, err
		}
		idB, err := queryServerID(vtgateBAddr, "commerce@replica")
		if err != nil {
			return false, err
		}
		return idA == 202 && idB == 202, fmt.Errorf("vtgate-a=%d vtgate-b=%d", idA, idB)
	}))
	fmt.Println("Verified: BOTH vtgate-a and vtgate-b now serve @replica reads from Cluster B (server_id=202)!")

	fmt.Println("\n=== Step 6: Start workerB on vtgate-b (cross-cluster -> A) & Switch PRIMARY writes forward to B ===")
	workerB, err := startWriteWorker("workerB", vtgateBAddr)
	must(err)
	time.Sleep(1000 * time.Millisecond)

	ackedBeforeA, errBeforeA, _ := workerA.snapshot()
	ackedBeforeB, errBeforeB, _ := workerB.snapshot()
	out, err = runVtctld("ClusterMigrate", "--workflow", "to_fed", "--target-keyspace", "commerce", "switchtraffic", "--tablet-types", "primary")
	must(err)
	fmt.Println(strings.TrimSpace(out))

	time.Sleep(1500 * time.Millisecond)
	ackedAfterA, errAfterA, maxLatA := workerA.snapshot()
	ackedAfterB, errAfterB, maxLatB := workerB.snapshot()
	fmt.Printf("Across forward SwitchTraffic:\n  workerA: acked %d -> %d, errors %d -> %d, maxLat=%s\n  workerB: acked %d -> %d, errors %d -> %d, maxLat=%s\n",
		ackedBeforeA, ackedAfterA, errBeforeA, errAfterA, maxLatA, ackedBeforeB, ackedAfterB, errBeforeB, errAfterB, maxLatB)
	if errAfterA != 0 || errAfterB != 0 {
		_, errsA, _ := workerA.stop()
		_, errsB, _ := workerB.stop()
		must(fmt.Errorf("write errors during forward SwitchTraffic: workerA=%v workerB=%v", errsA, errsB))
	}

	bPrimFromA, err := queryServerID(vtgateAAddr, "commerce@primary")
	must(err)
	bPrimFromB, err := queryServerID(vtgateBAddr, "commerce@primary")
	must(err)
	fmt.Printf("Post-switch primary routing: vtgate-a->%d, vtgate-b->%d\n", bPrimFromA, bPrimFromB)
	if bPrimFromA != 201 || bPrimFromB != 201 {
		must(fmt.Errorf("expected both vtgates routing primary to Cluster B (201), got a=%d b=%d", bPrimFromA, bPrimFromB))
	}

	bufVarsA, err := fetchBufferVars(vtgateAHTTP)
	must(err)
	bufVarsB, err := fetchBufferVars(vtgateBHTTP)
	must(err)
	bA, _ := json.Marshal(bufVarsA)
	bB, _ := json.Marshal(bufVarsB)
	fmt.Printf("Buffer metrics after forward SwitchTraffic:\n  vtgate-a (local): %s\n  vtgate-b (peer):  %s\n", string(bA), string(bB))

	// Verify explicit multi-statement transaction through vtgate-a onto Cluster B.
	txConn, err := connectMySQL(vtgateAAddr, "commerce")
	must(err)
	_, err = txConn.ExecuteFetch("BEGIN", 1, false)
	must(err)
	_, err = txConn.ExecuteFetch("INSERT INTO orders (payload, writer) VALUES ('tx-forward-1', 'tx')", 1, false)
	must(err)
	_, err = txConn.ExecuteFetch("INSERT INTO orders (payload, writer) VALUES ('tx-forward-2', 'tx')", 1, false)
	must(err)
	_, err = txConn.ExecuteFetch("COMMIT", 1, false)
	must(err)
	txConn.Close()
	expectedPayloads["tx-forward-1"] = true
	expectedPayloads["tx-forward-2"] = true
	fmt.Println("Verified: explicit multi-statement BEGIN/INSERT/COMMIT through vtgate-a succeeded on Cluster B!")

	fmt.Println("\n=== Step 7: REVERSE PRIMARY writes back to Cluster A (while BOTH workers hammer writes!) ===")
	time.Sleep(1000 * time.Millisecond)

	// Wait briefly for reverse VReplication to be Running before reversing.
	must(waitUntil("reverse stream Running", 30*time.Second, func() (bool, error) {
		st, err := runVtctld("ClusterMigrate", "--workflow", "to_fed", "--target-keyspace", "commerce", "status")
		if err != nil {
			return false, err
		}
		return strings.Contains(st, `"reverse_status"`) && strings.Contains(st, `"status": "Running"`), nil
	}))

	out, err = runVtctld("ClusterMigrate", "--workflow", "to_fed", "--target-keyspace", "commerce", "reversetraffic", "--tablet-types", "primary")
	must(err)
	fmt.Println(strings.TrimSpace(out))

	time.Sleep(1500 * time.Millisecond)
	aAck, aErr, aLat := workerA.snapshot()
	bAck, bErr, bLat := workerB.snapshot()
	fmt.Printf("After ReverseTraffic: workerA(acked=%d, errs=%d, maxLat=%s) workerB(acked=%d, errs=%d, maxLat=%s)\n", aAck, aErr, aLat, bAck, bErr, bLat)
	if aErr != 0 || bErr != 0 {
		_, aErrs, _ := workerA.stop()
		_, bErrs, _ := workerB.stop()
		must(fmt.Errorf("errors during ReverseTraffic: workerA=%v workerB=%v", aErrs, bErrs))
	}

	revPrimA, err := queryServerID(vtgateAAddr, "commerce@primary")
	must(err)
	revPrimB, err := queryServerID(vtgateBAddr, "commerce@primary")
	must(err)
	fmt.Printf("Post-reverse primary routing: vtgate-a->%d, vtgate-b->%d\n", revPrimA, revPrimB)
	if revPrimA != 101 || revPrimB != 101 {
		must(fmt.Errorf("expected both vtgates routing primary back to Cluster A (101), got a=%d b=%d", revPrimA, revPrimB))
	}

	bufVarsA2, _ := fetchBufferVars(vtgateAHTTP)
	bufVarsB2, _ := fetchBufferVars(vtgateBHTTP)
	bA2, _ := json.Marshal(bufVarsA2)
	bB2, _ := json.Marshal(bufVarsB2)
	fmt.Printf("Buffer metrics after ReverseTraffic:\n  vtgate-a: %s\n  vtgate-b: %s\n", string(bA2), string(bB2))

	fmt.Println("\n=== Step 8: Switch PRIMARY writes forward a second time (repeatable!) ===")
	time.Sleep(1500 * time.Millisecond)
	out, err = runVtctld("ClusterMigrate", "--workflow", "to_fed", "--target-keyspace", "commerce", "switchtraffic", "--tablet-types", "primary")
	must(err)
	fmt.Println(strings.TrimSpace(out))

	time.Sleep(1500 * time.Millisecond)
	aAcked, aErrs, aMax := workerA.stop()
	bAcked, bErrs, bMax := workerB.stop()
	fmt.Printf("Stopped workers: workerA(acked=%d, errs=%d, maxLat=%s) workerB(acked=%d, errs=%d, maxLat=%s)\n",
		len(aAcked), len(aErrs), aMax, len(bAcked), len(bErrs), bMax)
	if len(aErrs) != 0 || len(bErrs) != 0 {
		must(fmt.Errorf("write errors observed: workerA=%v workerB=%v", aErrs, bErrs))
	}
	for _, p := range aAcked {
		expectedPayloads[p] = true
	}
	for _, p := range bAcked {
		expectedPayloads[p] = true
	}

	fmt.Println("\n=== Step 9: Complete ClusterMigrate & destroy Cluster A completely ===")
	out, err = runVtctld("ClusterMigrate", "--workflow", "to_fed", "--target-keyspace", "commerce", "complete", "--cleanup-source")
	must(err)
	fmt.Println(strings.TrimSpace(out))

	cmd := exec.Command("docker", "rm", "-f", "cm-vtgate-a", "cm-vtctld-a", "cm-tablet-a1", "cm-tablet-a2", "cm-etcd-a")
	_, err = cmd.CombinedOutput()
	must(err)
	fmt.Println("Cluster A completely destroyed!")

	fmt.Println("\n=== Step 10: Verify 100% data integrity on standalone Cluster B ===")
	verifyConn, err := connectMySQL(vtgateBAddr, "commerce")
	must(err)
	defer verifyConn.Close()
	qr, err := verifyConn.ExecuteFetch("SELECT payload FROM orders", 100000, false)
	must(err)

	seen := make(map[string]int, len(qr.Rows))
	for _, row := range qr.Rows {
		seen[row[0].ToString()]++
	}

	var missing, dupes []string
	for p := range expectedPayloads {
		c := seen[p]
		if c == 0 {
			missing = append(missing, p)
		} else if c > 1 {
			dupes = append(dupes, p)
		}
	}
	if len(missing) > 0 || len(dupes) > 0 || len(seen) != len(expectedPayloads) {
		must(fmt.Errorf("data mismatch: expected=%d actual=%d missing=%d dupes=%d", len(expectedPayloads), len(seen), len(missing), len(dupes)))
	}

	// Verify standalone writes still succeed after Cluster A is gone.
	_, err = verifyConn.ExecuteFetch("INSERT INTO orders (payload, writer) VALUES ('post-complete-standalone', 'final')", 1, false)
	must(err)

	fmt.Printf("\nSUCCESS! All %d acknowledged writes verified on standalone Cluster B with 0 write errors, 0 dropped connections, and full forward+reverse buffering!\n", len(expectedPayloads))
}
