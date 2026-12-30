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

package etcd2topo

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"vitess.io/vitess/go/vt/topo"
)

// fakeLeaseID is the lease that fakeEtcd grants.
const fakeLeaseID = 42

// fakeEtcd stands in for a load balancer in front of an etcd cluster. The first
// connection leads to a member without a leader, and later ones to a healthy
// member.
type fakeEtcd struct {
	etcdserverpb.UnimplementedKVServer
	etcdserverpb.UnimplementedLeaseServer

	addr string

	// stalled handles a linearizable read on the member without a leader.
	stalled func(ctx context.Context, key string) error

	// write handles a write on the member without a leader. If nil, the write
	// succeeds.
	write func(ctx context.Context) error

	// lease handles a lease grant or revoke on the member without a leader. If nil,
	// it succeeds.
	lease func(ctx context.Context) error

	// keepAliveErr is how the member without a leader ends a lease keepalive. If
	// nil, the keepalive succeeds.
	keepAliveErr error

	grpcServer *grpc.Server

	mu sync.Mutex
	// clients holds the address of each connection, in order of first use.
	clients []string
	// revoked holds the leases that have been revoked.
	revoked []int64
}

func newFakeEtcd(t *testing.T, stalled func(ctx context.Context, key string) error) *fakeEtcd {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	f := &fakeEtcd{addr: listener.Addr().String(), stalled: stalled, grpcServer: grpc.NewServer()}
	etcdserverpb.RegisterKVServer(f.grpcServer, f)
	etcdserverpb.RegisterLeaseServer(f.grpcServer, f)
	go f.grpcServer.Serve(listener)
	t.Cleanup(f.grpcServer.Stop)
	return f
}

// onStalled returns whether a call reached the member without a leader.
func (f *fakeEtcd) onStalled(ctx context.Context) bool {
	p, _ := peer.FromContext(ctx)
	f.mu.Lock()
	defer f.mu.Unlock()
	if !slices.Contains(f.clients, p.Addr.String()) {
		f.clients = append(f.clients, p.Addr.String())
	}
	return f.clients[0] == p.Addr.String()
}

func (f *fakeEtcd) Range(ctx context.Context, req *etcdserverpb.RangeRequest) (*etcdserverpb.RangeResponse, error) {
	if f.onStalled(ctx) && !req.Serializable {
		if err := f.stalled(ctx, string(req.Key)); err != nil {
			return nil, err
		}
	}
	return &etcdserverpb.RangeResponse{
		Header: &etcdserverpb.ResponseHeader{},
		Kvs:    []*mvccpb.KeyValue{{Key: req.Key, Value: []byte("value")}},
		Count:  1,
	}, nil
}

func (f *fakeEtcd) Txn(ctx context.Context, req *etcdserverpb.TxnRequest) (*etcdserverpb.TxnResponse, error) {
	if f.onStalled(ctx) && f.write != nil {
		if err := f.write(ctx); err != nil {
			return nil, err
		}
	}
	return &etcdserverpb.TxnResponse{Header: &etcdserverpb.ResponseHeader{}, Succeeded: true}, nil
}

func (f *fakeEtcd) LeaseGrant(ctx context.Context, req *etcdserverpb.LeaseGrantRequest) (*etcdserverpb.LeaseGrantResponse, error) {
	if f.onStalled(ctx) && f.lease != nil {
		if err := f.lease(ctx); err != nil {
			return nil, err
		}
	}
	return &etcdserverpb.LeaseGrantResponse{Header: &etcdserverpb.ResponseHeader{}, ID: fakeLeaseID, TTL: req.TTL}, nil
}

func (f *fakeEtcd) LeaseRevoke(ctx context.Context, req *etcdserverpb.LeaseRevokeRequest) (*etcdserverpb.LeaseRevokeResponse, error) {
	if f.onStalled(ctx) && f.lease != nil {
		if err := f.lease(ctx); err != nil {
			return nil, err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.revoked = append(f.revoked, req.ID)
	return &etcdserverpb.LeaseRevokeResponse{Header: &etcdserverpb.ResponseHeader{}}, nil
}

func (f *fakeEtcd) LeaseKeepAlive(stream etcdserverpb.Lease_LeaseKeepAliveServer) error {
	req, err := stream.Recv()
	if err != nil {
		return err
	}
	if f.onStalled(stream.Context()) && f.keepAliveErr != nil {
		return f.keepAliveErr
	}
	return stream.Send(&etcdserverpb.LeaseKeepAliveResponse{
		Header: &etcdserverpb.ResponseHeader{},
		ID:     req.ID,
		TTL:    30,
	})
}

func (f *fakeEtcd) connections() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.clients)
}

// hang behaves like a member that has not yet given up on finding its leader.
func hang(ctx context.Context, key string) error {
	<-ctx.Done()
	return ctx.Err()
}

// TestReconnectWhenMemberReportsTimeout checks that a read succeeds within a
// single call when the member it first reaches gives up on finding its leader.
func TestReconnectWhenMemberReportsTimeout(t *testing.T) {
	for _, memberErr := range []error{
		rpctypes.ErrGRPCNoLeader,
		rpctypes.ErrGRPCTimeout,
		rpctypes.ErrGRPCTimeoutDueToLeaderFail,
		rpctypes.ErrGRPCTimeoutDueToConnectionLost,
	} {
		t.Run(memberErr.Error(), func(t *testing.T) {
			etcd := newFakeEtcd(t, func(context.Context, string) error { return memberErr })
			server, err := NewServer(etcd.addr, "/vitess")
			require.NoError(t, err)
			t.Cleanup(server.Close)

			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			contents, _, err := server.Get(ctx, "key")
			require.NoError(t, err)
			assert.Equal(t, "value", string(contents))
			assert.Equal(t, 2, etcd.connections())
		})
	}
}

// TestNoReconnectWithSeveralEndpoints checks that a client that lists several
// members keeps its connections when they report timeouts.
func TestNoReconnectWithSeveralEndpoints(t *testing.T) {
	// Each member fails its first linearizable read, so the read below only succeeds
	// once a member that has failed one serves another.
	newMember := func() *fakeEtcd {
		var reads atomic.Int64
		return newFakeEtcd(t, func(context.Context, string) error {
			if reads.Add(1) == 1 {
				return rpctypes.ErrGRPCTimeout
			}
			return nil
		})
	}
	first, second := newMember(), newMember()
	server, err := NewServer(first.addr+","+second.addr, "/vitess")
	require.NoError(t, err)
	t.Cleanup(server.Close)

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	_, _, err = server.Get(ctx, "key")
	require.NoError(t, err)
	assert.LessOrEqual(t, first.connections(), 1)
	assert.LessOrEqual(t, second.connections(), 1)
}

// TestReconnectWhenMemberTimesOutWrite checks that a write succeeds within a
// single call when the member it first reaches has no leader to pass it to. That
// member reports the same error as when the caller's deadline passes.
func TestReconnectWhenMemberTimesOutWrite(t *testing.T) {
	etcd := newFakeEtcd(t, nil)
	etcd.write = func(context.Context) error {
		return context.DeadlineExceeded
	}
	server := newResettingClient(t, etcd, 0)

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	_, err := server.Create(ctx, "new", nil)
	require.NoError(t, err)
	assert.Equal(t, 2, etcd.connections())
}

// newResettingClient returns a client that treats a call as stalled after
// minStall.
func newResettingClient(t *testing.T, etcd *fakeEtcd, minStall time.Duration) *Server {
	resetter := newConnResetter()
	resetter.minStall = minStall
	endpoints := []string{etcd.addr}
	cli, err := clientv3.New(clientv3.Config{
		Endpoints: endpoints,
		// This also limits the wait for a lease's first keepalive response.
		DialTimeout: 30 * time.Second,
		DialOptions: resetter.dialOptions(endpoints),
	})
	require.NoError(t, err)
	resetter.setClient(cli)
	t.Cleanup(func() { cli.Close() })
	return &Server{cli: cli, root: "/", running: make(chan struct{})}
}

// connect makes the client connect to the member without a leader, so that the
// time this takes doesn't count against a later call's deadline. It uses a
// serializable read, which a member answers without its leader.
func connect(t *testing.T, server *Server) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	_, err := server.cli.Get(ctx, "/key", clientv3.WithSerializable())
	require.NoError(t, err)
}

// TestReconnectWhenCallerGivesUp checks that a call the member never answers
// makes the next call use a new connection, whether the caller's deadline
// passes or the caller cancels the call.
func TestReconnectWhenCallerGivesUp(t *testing.T) {
	// The wait is much longer than the stall, to leave a slow test runner time to
	// send the call.
	const (
		wait     = 500 * time.Millisecond
		minStall = time.Millisecond
	)
	testcases := []struct {
		name    string
		giveUp  func(ctx context.Context) (context.Context, context.CancelFunc)
		errCode topo.ErrorCode
	}{{
		name: "deadline",
		giveUp: func(ctx context.Context) (context.Context, context.CancelFunc) {
			return context.WithTimeout(ctx, wait)
		},
		errCode: topo.Timeout,
	}, {
		name: "cancel",
		giveUp: func(ctx context.Context) (context.Context, context.CancelFunc) {
			ctx, cancel := context.WithCancel(ctx)
			time.AfterFunc(wait, cancel)
			return ctx, cancel
		},
		errCode: topo.Interrupted,
	}}
	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			etcd := newFakeEtcd(t, hang)
			server := newResettingClient(t, etcd, minStall)

			connect(t, server)

			ctx, cancel := tc.giveUp(t.Context())
			defer cancel()
			_, _, err := server.Get(ctx, "key")
			require.True(t, topo.IsErrType(err, tc.errCode), "unexpected error: %v", err)

			ctx, cancel = context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			_, _, err = server.Get(ctx, "key")
			require.NoError(t, err)
			assert.Equal(t, 2, etcd.connections())
		})
	}
}

// TestReconnectIgnoresSerializableReads checks that a member without a leader
// still counts as stalled when it answers a serializable read in the meantime.
func TestReconnectIgnoresSerializableReads(t *testing.T) {
	var stalledCalls atomic.Int64
	reached := make(chan struct{})
	release := make(chan struct{})
	etcd := newFakeEtcd(t, func(context.Context, string) error {
		if stalledCalls.Add(1) == 1 {
			close(reached)
		}
		<-release
		return rpctypes.ErrGRPCTimeout
	})
	server := newResettingClient(t, etcd, time.Hour)

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, _, err := server.Get(ctx, "key")
		done <- err
	}()
	<-reached
	_, err := server.cli.Get(ctx, "/other", clientv3.WithSerializable())
	close(release)
	require.NoError(t, err)
	require.NoError(t, <-done)
	assert.Equal(t, 2, etcd.connections())
	// The etcd client retries the read, so there would also be two connections if
	// only a second failure made it reconnect.
	assert.EqualValues(t, 1, stalledCalls.Load())
}

// TestNoReconnect checks that a call that fails for reasons other than a stalled
// member leaves the connection alone.
func TestNoReconnect(t *testing.T) {
	const wait = 200 * time.Millisecond

	t.Run("deadline too short", func(t *testing.T) {
		etcd := newFakeEtcd(t, hang)
		server := newResettingClient(t, etcd, time.Hour)
		connect(t, server)

		for range 2 {
			ctx, cancel := context.WithTimeout(t.Context(), wait)
			_, _, err := server.Get(ctx, "key")
			cancel()
			require.True(t, topo.IsErrType(err, topo.Timeout), "unexpected error: %v", err)
		}
		assert.Equal(t, 1, etcd.connections())
	})

	t.Run("etcd error", func(t *testing.T) {
		etcd := newFakeEtcd(t, func(context.Context, string) error {
			return rpctypes.ErrGRPCPermissionDenied
		})
		// Without a minimum, only the kind of error can prevent the reconnect.
		server := newResettingClient(t, etcd, 0)

		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		for range 2 {
			_, _, err := server.Get(ctx, "key")
			require.ErrorIs(t, err, rpctypes.ErrPermissionDenied)
		}
		assert.Equal(t, 1, etcd.connections())
	})

	t.Run("other calls succeed", func(t *testing.T) {
		reached := make(chan struct{}, 1)
		etcd := newFakeEtcd(t, func(ctx context.Context, key string) error {
			if key != "/slow" {
				return nil
			}
			reached <- struct{}{}
			return hang(ctx, key)
		})
		server := newResettingClient(t, etcd, wait/2)

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			_, _, err := server.Get(ctx, "slow")
			done <- err
		}()
		<-reached
		_, _, err := server.Get(t.Context(), "fast")
		require.NoError(t, err)
		time.AfterFunc(wait, cancel)
		require.True(t, topo.IsErrType(<-done, topo.Interrupted))

		_, _, err = server.Get(t.Context(), "fast")
		require.NoError(t, err)
		assert.Equal(t, 1, etcd.connections())
	})
}

// TestReconnectCountsTimeSinceConnecting checks that the time a call waited for a
// connection does not count against that connection, but the time after that does.
func TestReconnectCountsTimeSinceConnecting(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { listener.Close() })

	resetter := newConnResetter()
	conn, err := resetter.dial(t.Context(), listener.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })

	p := &peer.Peer{Addr: conn.RemoteAddr(), LocalAddr: conn.LocalAddr()}
	callErr := status.FromContextError(context.DeadlineExceeded).Err()
	resetter.reconnectIfStalled(p, time.Now().Add(-time.Hour), true, "method", callErr)
	require.Equal(t, 0, resetter.reconnects)

	resetter.conns[listener.Addr().String()].dialed = time.Now().Add(-time.Minute)
	resetter.reconnectIfStalled(p, time.Now().Add(-time.Hour), true, "method", callErr)
	require.Equal(t, 1, resetter.reconnects)
}

// TestConnResetterDialOptions checks which endpoints keep gRPC's own dialer, and
// that this depends on the number of different endpoints in the topo address.
func TestConnResetterDialOptions(t *testing.T) {
	const proxyEnv = "ETCD2TOPO_TEST_PROXY"
	if os.Getenv(proxyEnv) != "" {
		assert.Empty(t, newConnResetter().dialOptions([]string{"etcd.example.com:2379"}))
		for _, endpoint := range []string{"direct.example.com:2379", "https://direct.example.com:2379/"} {
			assert.NotEmpty(t, newConnResetter().dialOptions([]string{endpoint}), endpoint)
		}
		return
	}

	for _, endpoint := range []string{"localhost:2379", "http://localhost:2379", "https://localhost:2379", "unix-etcd:2379", "http:2379", "[::1]:2379"} {
		assert.NotEmpty(t, newConnResetter().dialOptions([]string{endpoint}), endpoint)
	}
	// The names that a reconnect would give these aren't valid, or lead elsewhere.
	for _, endpoint := range []string{"[fe80::1%eth0]:2379", "localhost:etcd-client", "user@localhost:2379"} {
		assert.Empty(t, newConnResetter().dialOptions([]string{endpoint}), endpoint)
	}
	for _, endpoint := range []string{"unix:///tmp/etcd.sock", "unixs:///tmp/etcd.sock", "unix:etcd.sock", "unixs:etcd.sock", "UNIX:/tmp/etcd.sock"} {
		assert.Empty(t, newConnResetter().dialOptions([]string{endpoint}), endpoint)
	}
	for _, address := range []string{
		"localhost:2379,",
		",localhost:2379",
		"localhost:2379, ",
		"localhost:2379,localhost:2379",
		"http://localhost:2379/, localhost:2379",
		"https://localhost:2379,localhost:2379",
	} {
		assert.NotEmpty(t, newConnResetter().dialOptions(strings.Split(address, ",")), address)
	}
	for _, address := range []string{
		"",
		"localhost:2379,localhost:22379",
		"http:2379,localhost:2379",
		"localhost:2379,localhost:22379,localhost:2379",
		"localhost:2379,unix:etcd.sock",
	} {
		assert.Empty(t, newConnResetter().dialOptions(strings.Split(address, ",")), address)
	}

	// Go reads the proxy settings once per process, so check them in another one.
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestConnResetterDialOptions$")
	cmd.Env = append(os.Environ(), proxyEnv+"=1",
		"HTTPS_PROXY=http://proxy.example.com:3128", "NO_PROXY=direct.example.com")
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", output)
}

// TestReconnectWhenLockCheckFails checks that a lock check, which uses a stream,
// makes the next call use a new connection when the member has no leader or
// can't confirm that it is the leader, but not when it fails for another reason.
func TestReconnectWhenLockCheckFails(t *testing.T) {
	testcases := []struct {
		name            string
		memberErr       error
		wantConnections int
	}{
		{name: "no leader", memberErr: rpctypes.ErrGRPCNoLeader, wantConnections: 2},
		{name: "stuck leader", memberErr: status.Error(codes.Unknown, "not a primary lessor"), wantConnections: 2},
		{name: "other error", memberErr: rpctypes.ErrGRPCPermissionDenied, wantConnections: 1},
	}
	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			etcd := newFakeEtcd(t, func(context.Context, string) error { return nil })
			etcd.keepAliveErr = tc.memberErr
			server := newResettingClient(t, etcd, 0)

			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			lock := &etcdLockDescriptor{s: server, leaseID: 1}
			require.Error(t, lock.Check(ctx))
			_, _, err := server.Get(ctx, "key")
			require.NoError(t, err)
			assert.Equal(t, tc.wantConnections, etcd.connections())
		})
	}
}

// TestReconnectWhenKeepAliveFails checks that the client can keep a lease alive in
// the background when the member it first reaches has no leader.
func TestReconnectWhenKeepAliveFails(t *testing.T) {
	etcd := newFakeEtcd(t, nil)
	etcd.keepAliveErr = rpctypes.ErrGRPCNoLeader
	server := newResettingClient(t, etcd, 100*time.Millisecond)

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	responses, err := server.cli.KeepAlive(ctx, 1)
	require.NoError(t, err)
	require.NotNil(t, <-responses)
	assert.Equal(t, 2, etcd.connections())
}

// TestStreamStalled checks how long a connection must have been of no use before
// the member ending a stream makes the client replace it.
func TestStreamStalled(t *testing.T) {
	now := time.Now()
	testcases := []struct {
		name       string
		dialed     time.Time
		lastServed time.Time
		wantKept   bool
	}{
		{name: "just dialed", dialed: now, wantKept: true},
		{name: "just served", dialed: now.Add(-time.Hour), lastServed: now, wantKept: true},
		{name: "never served", dialed: now.Add(-time.Minute)},
		{name: "served long ago", dialed: now.Add(-time.Hour), lastServed: now.Add(-time.Minute)},
	}
	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			client, member := net.Pipe()
			defer client.Close()
			defer member.Close()
			resetter := newConnResetter()
			resetter.minStall = 30 * time.Second
			resetter.conns["etcd"] = &trackedConn{Conn: client, dialed: tc.dialed, lastServed: tc.lastServed}
			p := &peer.Peer{Addr: client.RemoteAddr(), LocalAddr: client.LocalAddr()}
			resetter.streamStalled(p, "method", rpctypes.ErrGRPCNoLeader)
			assert.Equal(t, tc.wantKept, resetter.conns["etcd"] != nil)
		})
	}
}

// TestStreamStalledBackoff checks how often a client reconnects when the member
// keeps refusing its lease keepalive stream: less and less often, until a
// connection turns out to be of use.
func TestStreamStalledBackoff(t *testing.T) {
	const (
		addr = "etcd"
		// retryInterval is how often the client reopens the stream. The waits aren't
		// multiples of it, so a connection lasts a bit longer than its wait.
		retryInterval = 700 * time.Millisecond
	)
	// dial tracks a new connection. The peer has the addresses that a call on it
	// would report.
	dial := func(t *testing.T, resetter *connResetter) *peer.Peer {
		client, member := net.Pipe()
		t.Cleanup(func() {
			client.Close()
			member.Close()
		})
		resetter.conns[addr] = &trackedConn{Conn: client, dialed: time.Now()}
		return &peer.Peer{Addr: client.RemoteAddr(), LocalAddr: client.LocalAddr()}
	}
	// refuse refuses the stream until the client replaces the connection, and returns how
	// long that took.
	refuse := func(t *testing.T, resetter *connResetter, p *peer.Peer) time.Duration {
		start := time.Now()
		for time.Since(start) <= time.Hour {
			resetter.streamStalled(p, "method", rpctypes.ErrGRPCNoLeader)
			if resetter.conns[addr] == nil {
				return time.Since(start)
			}
			time.Sleep(retryInterval)
		}
		require.Fail(t, "the connection was never replaced")
		return 0
	}
	// assertWait checks that a connection was replaced at the first refusal after wait.
	assertWait := func(t *testing.T, wait, lasted time.Duration) {
		assert.GreaterOrEqual(t, lasted, wait)
		assert.Less(t, lasted, wait+retryInterval)
	}
	// backOff refuses the stream on new connections until the wait has reached its
	// limit, and returns how long each of them lasted.
	backOff := func(t *testing.T, resetter *connResetter) []time.Duration {
		var lasted []time.Duration
		for range 10 {
			lasted = append(lasted, refuse(t, resetter, dial(t, resetter)))
		}
		assertWait(t, maxStreamWait, lasted[9])
		return lasted
	}

	t.Run("wait grows up to a limit", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			lasted := backOff(t, newConnResetter())
			// The first connection is replaced as early as it would be without a backoff.
			assertWait(t, minStallDuration, lasted[0])
			for i, previous := range lasted[:9] {
				assert.GreaterOrEqual(t, lasted[i+1], min((previous-retryInterval)*3/2, maxStreamWait))
				assert.LessOrEqual(t, lasted[i+1], min(previous*5/2, maxStreamWait)+retryInterval)
			}
		})
	})

	t.Run("clients spread out", func(t *testing.T) {
		waits := make(map[time.Duration]bool)
		for range 10 {
			resetter := newConnResetter()
			resetter.backOff(addr, &trackedConn{dialed: time.Now()})
			waits[resetter.streamWaits[addr]] = true
		}
		assert.Greater(t, len(waits), 1)
	})

	t.Run("served call ends the backoff", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			resetter := newConnResetter()
			backOff(t, resetter)
			p := dial(t, resetter)
			resetter.markServed(p)
			assertWait(t, minStallDuration, refuse(t, resetter, p))
			// The replaced connection was of use, so the next one starts afresh too.
			assertWait(t, minStallDuration, refuse(t, resetter, dial(t, resetter)))
		})
	})

	t.Run("idle connection ends the backoff", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			resetter := newConnResetter()
			backOff(t, resetter)
			p := dial(t, resetter)
			time.Sleep(time.Hour)
			assert.Zero(t, refuse(t, resetter, p))
			assertWait(t, minStallDuration, refuse(t, resetter, dial(t, resetter)))
		})
	})

	// The client also dials when a connection is lost for another reason.
	t.Run("lost connection", func(t *testing.T) {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		t.Cleanup(func() { listener.Close() })
		addr := listener.Addr().String()

		resetter := newConnResetter()
		resetter.streamWaits[addr] = maxStreamWait
		for _, tc := range []struct {
			age  time.Duration
			want time.Duration
		}{
			{age: streamWaitExpiry / 2, want: maxStreamWait},
			{age: streamWaitExpiry + time.Second, want: 0},
		} {
			resetter.conns[addr] = &trackedConn{dialed: time.Now().Add(-tc.age)}
			conn, err := resetter.dial(t.Context(), addr)
			require.NoError(t, err)
			conn.Close()
			assert.Equal(t, tc.want, resetter.streamWaits[addr], "after %v", tc.age)
		}
	})
}

// TestReconnectWithCallInFlight checks what a stalled call does to a write or a
// longer read in flight. If the reader gave up, the member may only be slow, so the
// call in flight gets to finish, and its success keeps the connection. The same goes for
// a failed lock check. If the member itself reports that a read timed out, the client
// reconnects at once. A longer read, a lease grant or an unlock then moves to the new
// connection, but another write can still succeed on the previous one.
func TestReconnectWithCallInFlight(t *testing.T) {
	write := func(ctx context.Context, server *Server) error {
		_, err := server.Create(ctx, "new", nil)
		return err
	}
	longRead := func(ctx context.Context, server *Server) error {
		_, _, err := server.Get(ctx, "long")
		return err
	}
	grant := func(ctx context.Context, server *Server) error {
		_, err := server.cli.Grant(ctx, 30)
		return err
	}
	unlock := func(ctx context.Context, server *Server) error {
		return (&etcdLockDescriptor{s: server, leaseID: fakeLeaseID}).Unlock(ctx)
	}
	testcases := []struct {
		name            string
		memberErr       error
		lockCheck       bool
		inFlight        func(ctx context.Context, server *Server) error
		moves           bool
		inFlightErr     error
		wantConnections int
	}{{
		name:            "reader gives up and write succeeds",
		inFlight:        write,
		wantConnections: 1,
	}, {
		name:            "reader gives up and longer read succeeds",
		inFlight:        longRead,
		wantConnections: 1,
	}, {
		// This error doesn't show a stall by itself.
		name:            "reader gives up and write fails",
		inFlight:        write,
		inFlightErr:     rpctypes.ErrGRPCNoSpace,
		wantConnections: 2,
	}, {
		name:            "lock check fails and write succeeds",
		lockCheck:       true,
		inFlight:        write,
		wantConnections: 1,
	}, {
		name:            "member times out during write",
		memberErr:       rpctypes.ErrGRPCTimeout,
		inFlight:        write,
		wantConnections: 2,
	}, {
		name:            "member times out during longer read",
		memberErr:       rpctypes.ErrGRPCTimeout,
		inFlight:        longRead,
		moves:           true,
		wantConnections: 2,
	}, {
		name:            "member times out during lease grant",
		memberErr:       rpctypes.ErrGRPCTimeout,
		inFlight:        grant,
		moves:           true,
		wantConnections: 2,
	}, {
		name:            "member times out during unlock",
		memberErr:       rpctypes.ErrGRPCTimeout,
		inFlight:        unlock,
		moves:           true,
		wantConnections: 2,
	}, {
		name:            "member reports deadline exceeded",
		memberErr:       context.DeadlineExceeded,
		inFlight:        write,
		wantConnections: 2,
	}}
	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			readCtx, readCancel := context.WithCancel(ctx)
			defer readCancel()
			reached := make(chan struct{})
			release := make(chan struct{})
			inFlight := func(ctx context.Context) error {
				close(reached)
				select {
				case <-release:
				case <-ctx.Done():
				}
				return tc.inFlightErr
			}
			etcd := newFakeEtcd(t, func(ctx context.Context, key string) error {
				if key == "/long" {
					return inFlight(ctx)
				}
				if key != "/slow" {
					return nil
				}
				if tc.memberErr != nil {
					return tc.memberErr
				}
				readCancel()
				return hang(ctx, key)
			})
			etcd.keepAliveErr = rpctypes.ErrGRPCNoLeader
			etcd.write = inFlight
			etcd.lease = inFlight
			server := newResettingClient(t, etcd, 0)

			done := make(chan error, 1)
			go func() { done <- tc.inFlight(ctx, server) }()
			select {
			case <-reached:
			case <-ctx.Done():
				require.Fail(t, "the call in flight did not reach etcd")
			}
			var err error
			wantCode := topo.Interrupted
			if tc.lockCheck {
				lock := &etcdLockDescriptor{s: server, leaseID: 1}
				err = lock.Check(ctx)
				wantCode = topo.Timeout
			} else {
				_, _, err = server.Get(readCtx, "slow")
			}
			if tc.memberErr != nil {
				// The read was retried on the new connection.
				require.NoError(t, err)
				if tc.moves {
					// So is the call in flight, without waiting for the member.
					require.NoError(t, <-done)
				} else {
					// A new write doesn't wait for the one in flight.
					_, err = server.Create(ctx, "later", nil)
					require.NoError(t, err)
					require.Empty(t, done)
					close(release)
					require.NoError(t, <-done)
				}
			} else {
				require.True(t, topo.IsErrType(err, wantCode), "unexpected error: %v", err)
				close(release)
				if err := <-done; tc.inFlightErr == nil {
					require.NoError(t, err)
				} else {
					require.True(t, topo.IsErrType(err, topo.ResourceExhausted), "unexpected error: %v", err)
				}
			}

			_, _, err = server.Get(ctx, "fast")
			require.NoError(t, err)
			assert.Equal(t, tc.wantConnections, etcd.connections())
		})
	}
}

// TestReconnectMovesStreams checks with a real etcd, and with TLS, that a watch and a
// lock survive a reconnect. The etcd client and gRPC don't document what this relies
// on, so this also shows whether a new version of them still works that way.
func TestReconnectMovesStreams(t *testing.T) {
	address, certs := startEtcdWithTLS(t)
	tlsConfig, err := newTLSConfig(address, certs.ClientCert, certs.ClientKey, certs.ServerCA)
	require.NoError(t, err)
	resetter := newConnResetter()
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{address},
		DialTimeout: 30 * time.Second,
		DialOptions: resetter.dialOptions([]string{address}),
		TLS:         tlsConfig,
	})
	require.NoError(t, err)
	resetter.setClient(cli)
	server := &Server{cli: cli, root: "/", running: make(chan struct{})}
	defer server.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	_, err = server.Create(ctx, "file", []byte("0"))
	require.NoError(t, err)
	lock, err := server.LockName(ctx, "name", "contents")
	require.NoError(t, err)
	// The lock is the latest change, so the watch doesn't report the file's creation.
	_, changes, err := server.Watch(ctx, "file")
	require.NoError(t, err)

	for _, contents := range []string{"1", "2"} {
		resetter.mu.Lock()
		previous := resetter.conns[resetter.host]
		require.NotNil(t, previous)
		resetter.reconnect(resetter.host, previous, &stall{err: rpctypes.ErrGRPCNoLeader})
		resetter.mu.Unlock()

		_, err = server.Update(ctx, "file", []byte(contents), nil)
		require.NoError(t, err)
		select {
		case change := <-changes:
			require.NoError(t, change.Err)
			assert.Equal(t, contents, string(change.Contents))
		case <-ctx.Done():
			require.Fail(t, "the watch did not move to the new connection")
		}
		require.NoError(t, lock.Check(ctx))
		// gRPC closes the previous connection because nothing uses it any longer.
		assert.Eventually(t, func() bool {
			return errors.Is(previous.SetDeadline(time.Time{}), net.ErrClosed)
		}, maxWriteWait/2, time.Millisecond)
		resetter.mu.Lock()
		assert.NotNil(t, resetter.conns[resetter.host])
		resetter.mu.Unlock()
	}
	require.NoError(t, lock.Unlock(ctx))
}

// TestFailedLockRevokesLease checks that a lock that fails while etcd creates its
// file revokes the lease, since etcd may still create the file, and that it
// reports a timeout if the connection was lost.
func TestFailedLockRevokesLease(t *testing.T) {
	testcases := []struct {
		name    string
		giveUp  bool
		errCode topo.ErrorCode
	}{
		{name: "caller gives up", giveUp: true, errCode: topo.Interrupted},
		{name: "connection error", errCode: topo.Timeout},
	}
	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			etcd := newFakeEtcd(t, nil)
			reached := make(chan struct{})
			etcd.write = func(ctx context.Context) error {
				close(reached)
				if !tc.giveUp {
					// This is what gRPC reports for a lost connection.
					return status.Error(codes.Unavailable, "error reading from server: EOF")
				}
				<-ctx.Done()
				return nil
			}
			server := newResettingClient(t, etcd, 0)

			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			lockCtx, lockCancel := context.WithCancel(ctx)
			defer lockCancel()
			done := make(chan error, 1)
			go func() {
				_, err := server.LockName(lockCtx, "name", "contents")
				done <- err
			}()
			select {
			case <-reached:
			case <-ctx.Done():
				require.Fail(t, "the write did not reach etcd")
			}
			if tc.giveUp {
				lockCancel()
			}
			err := <-done
			require.True(t, topo.IsErrType(err, tc.errCode), "unexpected error: %v", err)

			etcd.mu.Lock()
			defer etcd.mu.Unlock()
			assert.Equal(t, []int64{fakeLeaseID}, etcd.revoked)
		})
	}
}

// TestCloseDuringLock checks that a lock fails, rather than panics, when the
// server is closed while etcd creates the lock's file.
func TestCloseDuringLock(t *testing.T) {
	etcd := newFakeEtcd(t, nil)
	reached := make(chan struct{})
	etcd.write = func(ctx context.Context) error {
		close(reached)
		<-ctx.Done()
		return nil
	}
	server, err := NewServer(etcd.addr, "/")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := server.LockName(ctx, "name", "contents")
		done <- err
	}()
	select {
	case <-reached:
	case <-ctx.Done():
		require.Fail(t, "the write did not reach etcd")
	}
	server.Close()
	err = <-done
	require.True(t, topo.IsErrType(err, topo.Interrupted), "unexpected error: %v", err)
}

// TestMaxCallWait checks that a call that never ends delays replacing a stalled
// connection only for so long, and that the wait starts again when the connection
// serves a call and stalls later.
func TestMaxCallWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, member := net.Pipe()
		defer client.Close()
		defer member.Close()
		resetter := newConnResetter()
		resetter.calls = 1
		resetter.conns["etcd"] = &trackedConn{Conn: client, dialed: time.Now()}
		p := &peer.Peer{Addr: client.RemoteAddr(), LocalAddr: client.LocalAddr()}
		giveUp := func() {
			time.Sleep(minStallDuration)
			callErr := status.FromContextError(context.DeadlineExceeded).Err()
			resetter.mu.Lock()
			defer resetter.mu.Unlock()
			resetter.reconnectIfStalled(p, time.Now().Add(-minStallDuration), true, "method", callErr)
		}
		isKept := func() bool {
			synctest.Wait()
			resetter.mu.Lock()
			defer resetter.mu.Unlock()
			return resetter.conns["etcd"] != nil
		}

		giveUp()
		resetter.mu.Lock()
		resetter.markServed(p)
		resetter.mu.Unlock()
		giveUp()
		// Another call that gives up doesn't extend the wait.
		giveUp()
		time.Sleep(maxCallWait - minStallDuration - time.Second)
		assert.True(t, isKept())
		time.Sleep(time.Second)
		assert.False(t, isKept())
	})
}

// TestMaxWriteWait checks that a write that never ends keeps the previous connection
// open only for so long.
func TestMaxWriteWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, member := net.Pipe()
		defer client.Close()
		defer member.Close()
		resetter := newConnResetter()
		resetter.mu.Lock()
		resetter.reconnect("etcd", &trackedConn{Conn: client, dialed: time.Now()}, &stall{})
		resetter.mu.Unlock()

		time.Sleep(maxWriteWait - time.Second)
		synctest.Wait()
		require.NoError(t, client.SetDeadline(time.Time{}))
		time.Sleep(time.Second)
		synctest.Wait()
		require.ErrorIs(t, client.SetDeadline(time.Time{}), io.ErrClosedPipe)
	})
}

// TestCallDuringReconnect checks that a reconnect ends a read, or a lease grant or revoke,
// even one that hasn't reached the member yet, with an error that makes the etcd client
// retry it, unless the answer has just arrived, and that it doesn't end another write. It
// also checks that only calls that start later delay the next reconnect.
func TestCallDuringReconnect(t *testing.T) {
	testcases := []struct {
		name     string
		req      any
		answered bool
		wantErr  error
	}{
		{name: "read", req: &etcdserverpb.RangeRequest{}, wantErr: errReconnect},
		{name: "answered read", req: &etcdserverpb.RangeRequest{}, answered: true},
		{name: "lease grant", req: &etcdserverpb.LeaseGrantRequest{}, wantErr: errReconnect},
		{name: "lease revoke", req: &etcdserverpb.LeaseRevokeRequest{}, wantErr: errReconnect},
		{name: "transaction", req: &etcdserverpb.TxnRequest{}},
		{name: "put", req: &etcdserverpb.PutRequest{}},
		{name: "delete", req: &etcdserverpb.DeleteRangeRequest{}},
	}
	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client, member := net.Pipe()
				defer client.Close()
				defer member.Close()
				resetter := newConnResetter()
				invoker := func(ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
					select {
					case <-time.After(time.Second):
						return nil
					case <-ctx.Done():
						if tc.answered {
							return nil
						}
						return status.FromContextError(ctx.Err()).Err()
					}
				}
				done := make(chan error, 1)
				go func() { done <- resetter.intercept(t.Context(), "method", tc.req, nil, nil, invoker) }()
				synctest.Wait()
				resetter.mu.Lock()
				require.Equal(t, 1, resetter.calls)
				resetter.reconnect("etcd", &trackedConn{Conn: client, dialed: time.Now()}, &stall{})
				require.Equal(t, 0, resetter.calls)
				resetter.mu.Unlock()
				assert.Equal(t, tc.wantErr, <-done)
				assert.Equal(t, 0, resetter.calls)
			})
		})
	}
}

// fakeStream is a stream on which the member sends nothing, but can end it with err.
type fakeStream struct {
	grpc.ClientStream
	ctx context.Context
	err error
	// contextCalls is the number of calls to Context.
	contextCalls int
}

func (fs *fakeStream) Context() context.Context {
	fs.contextCalls++
	return fs.ctx
}

// SendMsg fails like gRPC's, which leaves the reason to RecvMsg.
func (fs *fakeStream) SendMsg(any) error {
	if fs.ctx.Err() != nil {
		return io.EOF
	}
	return nil
}

func (fs *fakeStream) RecvMsg(any) error {
	if fs.err != nil {
		return fs.err
	}
	<-fs.ctx.Done()
	return status.FromContextError(fs.ctx.Err()).Err()
}

// countingContext counts the functions that wait for it to end.
type countingContext struct {
	context.Context
	done    chan struct{}
	waiting int
}

func (cc *countingContext) Done() <-chan struct{} { return cc.done }

// AfterFunc is what context.AfterFunc uses if a context has it.
func (cc *countingContext) AfterFunc(func()) func() bool {
	cc.waiting++
	return func() bool {
		cc.waiting--
		return true
	}
}

// TestStreamDuringReconnect checks that a stream fails with an error that makes the etcd
// client resume it if the client reconnects at any point, but not if it ends for another
// reason.
func TestStreamDuringReconnect(t *testing.T) {
	canceled := status.FromContextError(context.Canceled).Err()
	testcases := []struct {
		name string
		// opening and open are called while the stream opens, and once it is open.
		opening, open func(reconnect, cancel func())
		openErr       error
		memberErr     error
		wantOpen      error
		wantSend      error
		wantRecv      error
	}{{
		name:     "reconnect while opening",
		opening:  func(reconnect, cancel func()) { reconnect() },
		wantOpen: errReconnect,
	}, {
		name:     "caller cancels while opening",
		opening:  func(reconnect, cancel func()) { cancel() },
		wantOpen: canceled,
	}, {
		name:     "stream does not open",
		openErr:  rpctypes.ErrGRPCPermissionDenied,
		wantOpen: rpctypes.ErrGRPCPermissionDenied,
	}, {
		name:     "reconnect once open",
		open:     func(reconnect, cancel func()) { reconnect() },
		wantSend: errReconnect,
		wantRecv: errReconnect,
	}, {
		name:     "caller cancels once open",
		open:     func(reconnect, cancel func()) { cancel() },
		wantSend: io.EOF,
		wantRecv: canceled,
	}, {
		name:      "member ends stream",
		memberErr: rpctypes.ErrGRPCPermissionDenied,
		wantRecv:  rpctypes.ErrGRPCPermissionDenied,
	}}
	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client, member := net.Pipe()
				defer client.Close()
				defer member.Close()
				resetter := newConnResetter()
				reconnect := func() {
					resetter.mu.Lock()
					defer resetter.mu.Unlock()
					resetter.reconnect("etcd", &trackedConn{Conn: client, dialed: time.Now()}, &stall{})
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var streamCtx context.Context
				var fake *fakeStream
				streamer := func(ctx context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, _ string, _ ...grpc.CallOption) (grpc.ClientStream, error) {
					streamCtx = ctx
					if tc.opening != nil {
						tc.opening(reconnect, cancel)
						<-ctx.Done()
						return nil, status.FromContextError(ctx.Err()).Err()
					}
					if tc.openErr != nil {
						return nil, tc.openErr
					}
					fake = &fakeStream{ctx: ctx, err: tc.memberErr}
					return fake, nil
				}
				stream, err := resetter.interceptStream(ctx, nil, nil, "method", streamer)
				require.Equal(t, tc.wantOpen, err)
				if err == nil {
					require.NoError(t, stream.SendMsg(nil))
					// It would stop gRPC from retrying the stream itself.
					assert.Equal(t, 0, fake.contextCalls)
					if tc.open != nil {
						tc.open(reconnect, cancel)
						synctest.Wait()
					}
					assert.Equal(t, tc.wantSend, stream.SendMsg(nil))
					assert.Equal(t, tc.wantRecv, stream.RecvMsg(nil))
				}
				assert.Error(t, streamCtx.Err())
			})
		})
	}

	// The client may not reconnect for months.
	t.Run("ended reads and streams are forgotten", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			current := &countingContext{Context: t.Context(), done: make(chan struct{})}
			resetter := newConnResetter()
			resetter.current = current
			_, cancel := resetter.endOnReconnect(t.Context())
			assert.Equal(t, 1, current.waiting)
			cancel(nil)
			synctest.Wait()
			assert.Equal(t, 0, current.waiting)

			invoker := func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
				assert.Equal(t, 1, current.waiting)
				return nil
			}
			require.NoError(t, resetter.intercept(t.Context(), "method", &etcdserverpb.RangeRequest{}, nil, nil, invoker))
			synctest.Wait()
			assert.Equal(t, 0, current.waiting)
		})
	})
}

// TestDial checks that the client can dial the name that a reconnect gives the endpoint,
// but no other address with a scheme that the etcd client doesn't know. It must not
// connect without TLS because of a typo in "https". It also checks that a connection
// that was dialed under an earlier name doesn't replace the current one.
func TestDial(t *testing.T) {
	etcd := newFakeEtcd(t, nil)
	resetter := newConnResetter()
	require.NotEmpty(t, resetter.dialOptions([]string{etcd.addr}))
	dial := func(addr string) net.Conn {
		conn, err := resetter.dial(t.Context(), addr)
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close() })
		return conn
	}
	assert.Equal(t, dial(etcd.addr), resetter.conns[etcd.addr].Conn)
	resetter.reconnects = 2
	current := dial(reconnectEndpoint(2, etcd.addr))
	assert.Equal(t, current, resetter.conns[etcd.addr].Conn)
	dial(etcd.addr)
	dial(reconnectEndpoint(1, etcd.addr))
	assert.Equal(t, current, resetter.conns[etcd.addr].Conn)

	resetter.reconnects = 0
	_, err := resetter.dial(t.Context(), "htps://"+etcd.addr)
	require.Error(t, err)
}

// TestReconnectAfterClose checks that a call that outlives the client can't make it panic
// or hang when it ends.
func TestReconnectAfterClose(t *testing.T) {
	etcd := newFakeEtcd(t, nil)
	resetter := newConnResetter()
	resetter.minStall = 0
	endpoints := []string{etcd.addr}
	cli, err := clientv3.New(clientv3.Config{Endpoints: endpoints, DialOptions: resetter.dialOptions(endpoints)})
	require.NoError(t, err)
	resetter.setClient(cli)
	server := &Server{cli: cli}
	connect(t, server)
	resetter.mu.Lock()
	defer resetter.mu.Unlock()
	conn := resetter.conns[etcd.addr]
	require.NotNil(t, conn)
	require.NoError(t, cli.Close())
	resetter.reconnect(etcd.addr, conn, &stall{})
}

// TestReplacedConnection checks that the late result of a call or stream on a
// connection that has since been replaced leaves the new connection to the same
// endpoint alone.
func TestReplacedConnection(t *testing.T) {
	t.Run("late result", func(t *testing.T) {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		t.Cleanup(func() { listener.Close() })

		resetter := newConnResetter()
		resetter.minStall = 0
		dial := func() *peer.Peer {
			conn, err := resetter.dial(t.Context(), listener.Addr().String())
			require.NoError(t, err)
			t.Cleanup(func() { conn.Close() })
			return &peer.Peer{Addr: conn.RemoteAddr(), LocalAddr: conn.LocalAddr()}
		}
		previous := dial()
		current := dial()

		resetter.markServed(previous)
		resetter.streamStalled(previous, "method", rpctypes.ErrGRPCNoLeader)
		otherEndpoint := &peer.Peer{Addr: previous.LocalAddr, LocalAddr: current.LocalAddr}
		resetter.streamStalled(otherEndpoint, "method", rpctypes.ErrGRPCNoLeader)
		require.Equal(t, 0, resetter.reconnects)
		resetter.streamStalled(current, "method", rpctypes.ErrGRPCNoLeader)
		require.Equal(t, 1, resetter.reconnects)
	})

	t.Run("waiting for calls", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			client, member := net.Pipe()
			defer client.Close()
			defer member.Close()
			resetter := newConnResetter()
			previous := &trackedConn{Conn: client}
			resetter.conns["etcd"] = previous
			resetter.mu.Lock()
			resetter.reconnectAfterCalls("etcd", previous, &stall{})
			current := &trackedConn{}
			resetter.conns["etcd"] = current
			resetter.mu.Unlock()

			time.Sleep(maxCallWait)
			synctest.Wait()
			resetter.mu.Lock()
			defer resetter.mu.Unlock()
			// The resetter can only replace a connection that it still tracks.
			assert.Same(t, current, resetter.conns["etcd"])
		})
	})
}

// lateContext is a context that hasn't noticed yet that its deadline has passed.
type lateContext struct {
	context.Context
}

func (lateContext) Err() error { return nil }

// TestCallerGaveUp checks how the end of the caller's context is told apart from
// the member giving up.
func TestCallerGaveUp(t *testing.T) {
	assert.False(t, callerGaveUp(t.Context()))

	ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
	assert.False(t, callerGaveUp(ctx))
	cancel()
	assert.True(t, callerGaveUp(ctx))

	ctx, cancel = context.WithDeadline(t.Context(), time.Now())
	defer cancel()
	assert.True(t, callerGaveUp(lateContext{ctx}))
}

// TestCallWithoutConnection checks that a call times out, rather than panics, when
// etcd has become unreachable and the call can't get a connection.
func TestCallWithoutConnection(t *testing.T) {
	etcd := newFakeEtcd(t, func(context.Context, string) error { return nil })
	server := newResettingClient(t, etcd, time.Hour)
	// Without an earlier connection, there is nothing to compare the call with.
	connect(t, server)

	etcd.grpcServer.Stop()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	// Until the client notices, a call can still start on the old connection.
	require.True(t, server.cli.ActiveConnection().WaitForStateChange(ctx, connectivity.Ready))

	ctx, cancel = context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	_, _, err := server.Get(ctx, "key")
	require.True(t, topo.IsErrType(err, topo.Timeout), "unexpected error: %v", err)
}
