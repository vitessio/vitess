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
	"slices"
	"strconv"
	"strings"
	"sync"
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
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"vitess.io/vitess/go/vt/topo"
)

const (
	// fakeLeaseID is the lease that fakeEtcd grants.
	fakeLeaseID = 42

	// checkKey is the key that the client under test reads to check a member.
	checkKey = "/check"

	// dialDelay is how long after the start of a call that hangs the client tries a new
	// connection, and reconnectDelay is when it moves to that.
	dialDelay      = minStallDuration + headStart
	reconnectDelay = dialDelay + recoveryWait
)

// fakeEtcd stands in for a load balancer in front of an etcd cluster. The first connection
// leads to a member that can have problems, and later ones to other members. It uses no
// network, so tests can run it with a fake clock.
type fakeEtcd struct {
	etcdserverpb.UnimplementedKVServer
	etcdserverpb.UnimplementedLeaseServer

	// Each of these handles a kind of call. If nil, the call succeeds. The calls to first
	// are the linearizable reads on the first connection, and those to later the ones on
	// later connections.
	first, later func(ctx context.Context, key string) error
	// write and lease handle transactions, and lease grants and revokes, on the first
	// connection.
	write, lease func(ctx context.Context) error
	// keepAlive handles lease keepalives on the first connection.
	keepAlive func() error
	// refuse returns whether the connection with the given number can't be made. If nil,
	// they all can.
	refuse func(number int) bool

	listener *bufconn.Listener

	mu sync.Mutex
	// dialed holds when the client dialed each connection.
	dialed []time.Time
	// conns holds the members' side of each connection.
	conns []net.Conn
	// revoked holds the leases that have been revoked.
	revoked []int64
}

// newFakeClient returns a client of the fake etcd, which it starts.
func newFakeClient(t *testing.T, etcd *fakeEtcd) *Server {
	etcd.listener = bufconn.Listen(1 << 20)
	grpcServer := grpc.NewServer()
	etcdserverpb.RegisterKVServer(grpcServer, etcd)
	etcdserverpb.RegisterLeaseServer(grpcServer, etcd)
	go grpcServer.Serve(numberingListener{etcd})
	t.Cleanup(grpcServer.Stop)

	cli, resetter, err := newClient(clientv3.Config{
		Endpoints: []string{"etcd:2379"},
		// This also limits the wait for a lease's first keepalive response.
		DialTimeout: 30 * time.Second,
		DialOptions: []grpc.DialOption{grpc.WithContextDialer(etcd.dial)},
	}, checkKey)
	require.NoError(t, err)
	require.NotNil(t, resetter)
	server := &Server{cli: cli, resetter: resetter, root: "/", running: make(chan struct{})}
	t.Cleanup(func() {
		cli.Close()
		resetter.close()
	})
	return server
}

func (f *fakeEtcd) dial(ctx context.Context, _ string) (net.Conn, error) {
	f.mu.Lock()
	f.dialed = append(f.dialed, time.Now())
	number := len(f.dialed)
	f.mu.Unlock()
	if f.refuse != nil && f.refuse(number) {
		return nil, errors.New("connection refused")
	}
	return f.listener.DialContext(ctx)
}

// dials returns how often the client has dialed.
func (f *fakeEtcd) dials() int {
	return len(f.dialTimes())
}

// dialTimes returns when the client dialed each connection.
func (f *fakeEtcd) dialTimes() []time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.dialed)
}

// numberingListener makes the address of each connection its number.
type numberingListener struct {
	etcd *fakeEtcd
}

type numberedConn struct {
	net.Conn
	number numberAddr
}

type numberAddr int

func (nl numberingListener) Accept() (net.Conn, error) {
	conn, err := nl.etcd.listener.Accept()
	if err != nil {
		return nil, err
	}
	nl.etcd.mu.Lock()
	defer nl.etcd.mu.Unlock()
	nl.etcd.conns = append(nl.etcd.conns, conn)
	return numberedConn{Conn: conn, number: numberAddr(len(nl.etcd.conns))}, nil
}

func (nl numberingListener) Close() error { return nl.etcd.listener.Close() }

func (nl numberingListener) Addr() net.Addr { return nl.etcd.listener.Addr() }

func (nc numberedConn) RemoteAddr() net.Addr { return nc.number }

func (numberAddr) Network() string { return "fake" }

func (na numberAddr) String() string { return strconv.Itoa(int(na)) }

func onFirst(ctx context.Context) bool {
	p, _ := peer.FromContext(ctx)
	return p.Addr.String() == "1"
}

func (f *fakeEtcd) Range(ctx context.Context, req *etcdserverpb.RangeRequest) (*etcdserverpb.RangeResponse, error) {
	handle := f.later
	if onFirst(ctx) {
		handle = f.first
	}
	if handle != nil && !req.Serializable {
		if err := handle(ctx, string(req.Key)); err != nil {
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
	if onFirst(ctx) && f.write != nil {
		if err := f.write(ctx); err != nil {
			return nil, err
		}
	}
	return &etcdserverpb.TxnResponse{Header: &etcdserverpb.ResponseHeader{}, Succeeded: true}, nil
}

func (f *fakeEtcd) LeaseGrant(ctx context.Context, req *etcdserverpb.LeaseGrantRequest) (*etcdserverpb.LeaseGrantResponse, error) {
	if onFirst(ctx) && f.lease != nil {
		if err := f.lease(ctx); err != nil {
			return nil, err
		}
	}
	return &etcdserverpb.LeaseGrantResponse{Header: &etcdserverpb.ResponseHeader{}, ID: fakeLeaseID, TTL: req.TTL}, nil
}

func (f *fakeEtcd) LeaseRevoke(ctx context.Context, req *etcdserverpb.LeaseRevokeRequest) (*etcdserverpb.LeaseRevokeResponse, error) {
	if onFirst(ctx) && f.lease != nil {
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
	if onFirst(stream.Context()) && f.keepAlive != nil {
		if err := f.keepAlive(); err != nil {
			return err
		}
	}
	return stream.Send(&etcdserverpb.LeaseKeepAliveResponse{
		Header: &etcdserverpb.ResponseHeader{},
		ID:     req.ID,
		TTL:    30,
	})
}

// hang behaves like a member that has not yet given up on finding its leader.
func hang(ctx context.Context, _ string) error {
	<-ctx.Done()
	return ctx.Err()
}

// hangFor returns a handler that answers calls once the given time has passed.
func hangFor(d time.Duration) func(ctx context.Context, key string) error {
	recovered := time.Now().Add(d)
	return func(ctx context.Context, _ string) error {
		select {
		case <-time.After(time.Until(recovered)):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// TestReconnect checks that a call succeeds, on a new connection, when the member it first
// reaches doesn't serve requests.
func TestReconnect(t *testing.T) {
	read := func(ctx context.Context, server *Server) error {
		_, _, err := server.Get(ctx, "key")
		return err
	}
	fail := func(err error) func(context.Context, string) error {
		return func(context.Context, string) error { return err }
	}
	// refuseCheck returns a handler for a member that refuses the check with the given error.
	refuseCheck := func(err error) func(context.Context, string) error {
		return func(ctx context.Context, key string) error {
			if key == checkKey {
				return err
			}
			return hang(ctx, key)
		}
	}
	testcases := []struct {
		name string
		etcd *fakeEtcd
		call func(ctx context.Context, server *Server) error
		want time.Duration
	}{{
		name: "member hangs",
		etcd: &fakeEtcd{first: hang},
		call: read,
		want: reconnectDelay,
	}, {
		// It answers those without its leader.
		name: "member still serves serializable reads",
		etcd: &fakeEtcd{first: hang},
		call: func(ctx context.Context, server *Server) error {
			for i := range 7 {
				time.AfterFunc(time.Duration(i)*time.Second, func() {
					_, _ = server.cli.Get(ctx, "/other", clientv3.WithSerializable())
				})
			}
			return read(ctx, server)
		},
		want: reconnectDelay,
	}, {
		name: "no leader",
		etcd: &fakeEtcd{first: fail(rpctypes.ErrGRPCNoLeader)},
		call: read,
	}, {
		name: "timeout",
		etcd: &fakeEtcd{first: fail(rpctypes.ErrGRPCTimeout)},
		call: read,
	}, {
		name: "leader failed",
		etcd: &fakeEtcd{first: fail(rpctypes.ErrGRPCTimeoutDueToLeaderFail)},
		call: read,
	}, {
		name: "leader lost",
		etcd: &fakeEtcd{first: fail(rpctypes.ErrGRPCTimeoutDueToConnectionLost)},
		call: read,
	}, {
		// A member that has no leader to pass a write to reports the same error as when
		// the caller's deadline passes. The etcd client then retries the write.
		name: "member times out write",
		etcd: &fakeEtcd{first: hang, write: func(context.Context) error {
			time.Sleep(7 * time.Second)
			return context.DeadlineExceeded
		}},
		call: func(ctx context.Context, server *Server) error {
			_, err := server.Create(ctx, "new", nil)
			return err
		},
		want: 7 * time.Second,
	}, {
		name: "member refuses the check",
		etcd: &fakeEtcd{first: refuseCheck(rpctypes.ErrGRPCUnhealthy)},
		call: read,
		want: minStallDuration + recoveryWait,
	}, {
		name: "member is a learner",
		etcd: &fakeEtcd{first: refuseCheck(rpctypes.ErrGRPCNotSupportedForLearner)},
		call: read,
		want: minStallDuration + recoveryWait,
	}, {
		name: "member refuses keepalive",
		etcd: &fakeEtcd{first: hang, keepAlive: func() error { return rpctypes.ErrGRPCNoLeader }},
		call: func(ctx context.Context, server *Server) error {
			responses, err := server.cli.KeepAlive(ctx, 1)
			if err == nil && <-responses == nil {
				return errors.New("no response")
			}
			return err
		},
		want: headStart + recoveryWait,
	}}
	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				server := newFakeClient(t, tc.etcd)
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				start := time.Now()
				require.NoError(t, tc.call(ctx, server))
				// The etcd client waits up to a second before it retries.
				assert.GreaterOrEqual(t, time.Since(start), tc.want)
				assert.LessOrEqual(t, time.Since(start), tc.want+time.Second)
				assert.Equal(t, 2, tc.etcd.dials())
			})
		})
	}
}

// TestReconnectAfterCall checks that a call that the member never answers, or that it can't
// serve, makes the client reconnect even if nothing calls etcd afterwards.
func TestReconnectAfterCall(t *testing.T) {
	testcases := []struct {
		name string
		etcd *fakeEtcd
		call func(ctx context.Context, server *Server) error
		// want is the number of times that the client dials.
		want int
	}{{
		// The member passes the check while the call is in flight, but then stalls.
		name: "member stalls later",
		etcd: &fakeEtcd{first: func() func(context.Context, string) error {
			checks := 0
			return func(ctx context.Context, key string) error {
				if key == checkKey {
					if checks++; checks == 1 {
						return nil
					}
				}
				return hang(ctx, key)
			}
		}()},
		call: func(ctx context.Context, server *Server) error {
			ctx, cancel := context.WithTimeout(ctx, minStallDuration+time.Second)
			defer cancel()
			_, _, err := server.Get(ctx, "key")
			return err
		},
		want: 2,
	}, {
		name: "no leader for lock check",
		etcd: &fakeEtcd{first: hang, keepAlive: func() error { return rpctypes.ErrGRPCNoLeader }},
		call: func(ctx context.Context, server *Server) error {
			return (&etcdLockDescriptor{s: server, leaseID: fakeLeaseID}).Check(ctx)
		},
		want: 2,
	}, {
		name: "stuck leader for lock check",
		etcd: &fakeEtcd{first: hang, keepAlive: func() error {
			return status.Error(codes.Unknown, "not a primary lessor")
		}},
		call: func(ctx context.Context, server *Server) error {
			return (&etcdLockDescriptor{s: server, leaseID: fakeLeaseID}).Check(ctx)
		},
		want: 2,
	}, {
		name: "other error for lock check",
		etcd: &fakeEtcd{first: hang, keepAlive: func() error {
			return rpctypes.ErrGRPCPermissionDenied
		}},
		call: func(ctx context.Context, server *Server) error {
			return (&etcdLockDescriptor{s: server, leaseID: fakeLeaseID}).Check(ctx)
		},
		want: 1,
	}, {
		name: "other error for read",
		etcd: &fakeEtcd{first: func(ctx context.Context, key string) error {
			if key == checkKey {
				return hang(ctx, key)
			}
			return rpctypes.ErrGRPCPermissionDenied
		}},
		call: func(ctx context.Context, server *Server) error {
			_, _, err := server.Get(ctx, "key")
			return err
		},
		want: 1,
	}, {
		// Such a deadline says nothing about the member.
		name: "deadline too short",
		etcd: &fakeEtcd{first: hang},
		call: func(ctx context.Context, server *Server) error {
			ctx, cancel := context.WithTimeout(ctx, minStallDuration-time.Millisecond)
			defer cancel()
			_, _, err := server.Get(ctx, "key")
			return err
		},
		want: 1,
	}}
	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				server := newFakeClient(t, tc.etcd)
				require.Error(t, tc.call(t.Context(), server))
				require.Equal(t, 1, tc.etcd.dials())
				time.Sleep(time.Minute)
				assert.Equal(t, tc.want, tc.etcd.dials())
			})
		})
	}
}

// TestNoReconnect checks that a slow call, or a member that has no leader for a moment,
// doesn't make the client reconnect, and doesn't interrupt a longer read.
func TestNoReconnect(t *testing.T) {
	const longRead = 20 * time.Second
	// slow returns a handler for a member that needs a long time for some reads.
	slow := func(check func(ctx context.Context, key string) error) func(context.Context, string) error {
		return func(ctx context.Context, key string) error {
			switch key {
			case checkKey:
				return check(ctx, key)
			case "/long":
				return hangFor(longRead)(ctx, key)
			case "/slow":
				return hang(ctx, key)
			}
			return nil
		}
	}
	delay := func(d time.Duration) func(context.Context, string) error {
		return func(ctx context.Context, key string) error { return hangFor(d)(ctx, key) }
	}
	fail := func(err error) func(context.Context, string) error {
		return func(context.Context, string) error { return err }
	}
	testcases := []struct {
		name string
		etcd *fakeEtcd
		// other is another call that the member serves at the given time, if not nil.
		other   func(ctx context.Context, server *Server) error
		otherAt time.Duration
		// want is the number of times that the client dials.
		want int
	}{{
		name: "member passes the check",
		etcd: &fakeEtcd{first: slow(delay(0))},
		want: 1,
	}, {
		name: "member can't read the key",
		etcd: &fakeEtcd{first: slow(fail(rpctypes.ErrGRPCPermissionDenied))},
		want: 1,
	}, {
		name: "member has a new leader",
		etcd: &fakeEtcd{first: slow(fail(rpctypes.ErrGRPCLeaderChanged))},
		want: 1,
	}, {
		// A new connection would answer first.
		name: "member is slow",
		etcd: &fakeEtcd{first: slow(delay(headStart - time.Millisecond))},
		want: 1,
	}, {
		name: "etcd is very slow",
		etcd: &fakeEtcd{first: slow(delay(4 * time.Second)), later: delay(4 * time.Second)},
		want: 2,
	}, {
		name: "both answer at about the same time",
		etcd: &fakeEtcd{
			first: slow(delay(headStart + time.Second + recoveryWait/2)),
			later: delay(time.Second),
		},
		want: 2,
	}, {
		name: "member answers after a new connection is refused",
		etcd: &fakeEtcd{
			first:  slow(delay(4 * time.Second)),
			refuse: func(number int) bool { return number > 1 },
		},
		want: 2,
	}, {
		name: "member serves a later read",
		etcd: &fakeEtcd{first: slow(hang)},
		other: func(ctx context.Context, server *Server) error {
			_, _, err := server.Get(ctx, "key")
			return err
		},
		otherAt: dialDelay - time.Millisecond,
		want:    1,
	}, {
		name: "member serves a write before the new connection answers",
		etcd: &fakeEtcd{first: slow(hang), later: delay(time.Second)},
		other: func(ctx context.Context, server *Server) error {
			_, err := server.Create(ctx, "new", nil)
			return err
		},
		otherAt: dialDelay + time.Millisecond,
		want:    2,
	}}
	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				server := newFakeClient(t, tc.etcd)
				conn := server.resetter.currentConn()
				start := time.Now()
				done := make(chan error, 2)
				go func() {
					_, _, err := server.Get(t.Context(), "long")
					done <- err
				}()
				go func() {
					if tc.other == nil {
						done <- nil
						return
					}
					time.Sleep(tc.otherAt)
					done <- tc.other(t.Context(), server)
				}()
				time.Sleep(time.Second)
				slowCtx, slowCancel := context.WithTimeout(t.Context(), 4*time.Second)
				defer slowCancel()
				_, _, err := server.Get(slowCtx, "slow")
				require.True(t, topo.IsErrType(err, topo.Timeout), "unexpected error: %v", err)
				require.NoError(t, <-done)
				require.NoError(t, <-done)
				assert.Equal(t, longRead, time.Since(start))
				assert.False(t, isChecking(server.resetter))
				assert.Equal(t, tc.want, tc.etcd.dials())
				assert.Same(t, conn, server.resetter.currentConn())
			})
		})
	}

	t.Run("short election", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			recovers := hangFor(headStart - time.Millisecond)
			elected := time.Now().Add(headStart - time.Millisecond)
			etcd := &fakeEtcd{first: recovers, keepAlive: func() error {
				if time.Now().Before(elected) {
					return rpctypes.ErrGRPCNoLeader
				}
				return nil
			}}
			server := newFakeClient(t, etcd)
			responses, err := server.cli.KeepAlive(t.Context(), 1)
			require.NoError(t, err)
			require.NotNil(t, <-responses)
			time.Sleep(time.Minute)
			assert.Equal(t, 1, etcd.dials())
		})
	})
}

// TestReconnectWithCallInFlight checks what a reconnect does to a call in flight. The etcd
// client retries a read, a lease grant and an unlock, so they move to the new connection.
// Another write can still succeed on the previous one, for up to maxWriteWait.
func TestReconnectWithCallInFlight(t *testing.T) {
	write := func(ctx context.Context, server *Server) error {
		_, err := server.Create(ctx, "new", nil)
		return err
	}
	const never = 24 * time.Hour
	testcases := []struct {
		name string
		call func(ctx context.Context, server *Server) error
		// recovery is when the member answers.
		recovery time.Duration
		want     time.Duration
		wantErr  bool
		errCode  topo.ErrorCode
	}{{
		name: "read",
		call: func(ctx context.Context, server *Server) error {
			_, _, err := server.Get(ctx, "key")
			return err
		},
		recovery: never,
		want:     reconnectDelay,
	}, {
		name: "lease grant",
		call: func(ctx context.Context, server *Server) error {
			_, err := server.cli.Grant(ctx, 30)
			return err
		},
		recovery: never,
		want:     reconnectDelay,
	}, {
		name: "unlock",
		call: func(ctx context.Context, server *Server) error {
			return (&etcdLockDescriptor{s: server, leaseID: fakeLeaseID}).Unlock(ctx)
		},
		recovery: never,
		want:     reconnectDelay,
	}, {
		name:     "write",
		call:     write,
		recovery: 10 * time.Second,
		want:     10 * time.Second,
	}, {
		name:     "write that never ends",
		call:     write,
		recovery: never,
		want:     reconnectDelay + maxWriteWait,
		// The etcd client must not retry it, since etcd may have made it.
		wantErr: true,
		errCode: topo.Timeout,
	}, {
		name: "write that the caller cancels",
		call: func(ctx context.Context, server *Server) error {
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			time.AfterFunc(10*time.Second, cancel)
			return write(ctx, server)
		},
		recovery: never,
		want:     10 * time.Second,
		wantErr:  true,
		errCode:  topo.Interrupted,
	}}
	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				recovers := hangFor(tc.recovery)
				handle := func(ctx context.Context) error { return recovers(ctx, "") }
				etcd := &fakeEtcd{first: hang, write: handle, lease: handle}
				server := newFakeClient(t, etcd)
				start := time.Now()
				done := make(chan error, 1)
				go func() { done <- tc.call(t.Context(), server) }()

				time.Sleep(reconnectDelay + time.Millisecond)
				require.Equal(t, 2, etcd.dials())
				later := time.Now()
				require.NoError(t, write(t.Context(), server))
				assert.Equal(t, later, time.Now(), "a later write waited for the one in flight")

				err := <-done
				// The etcd client waits for a moment before it retries.
				assert.InDelta(t, tc.want, time.Since(start), float64(100*time.Millisecond))
				if tc.wantErr {
					require.True(t, topo.IsErrType(err, tc.errCode), "unexpected error: %v", err)
				} else {
					require.NoError(t, err)
				}
				assert.Equal(t, 2, etcd.dials())
			})
		})
	}
}

// TestCheckBackoff checks how often a client tries a new connection while no member serves
// requests, that this ends once one does, and which connection it uses then.
func TestCheckBackoff(t *testing.T) {
	const outage = 10 * time.Minute
	// run makes a read during the outage, and returns when the client dialed.
	run := func(t *testing.T, etcd *fakeEtcd, wantMoved bool) []time.Time {
		server := newFakeClient(t, etcd)
		conn := server.resetter.currentConn()
		start := time.Now()
		_, _, err := server.Get(t.Context(), "key")
		require.NoError(t, err)
		assert.GreaterOrEqual(t, time.Since(start), outage)
		time.Sleep(time.Hour)
		dialed := etcd.dialTimes()
		assert.Less(t, dialed[len(dialed)-1].Sub(start), outage+headStart+maxAnswerWait+maxRetryWait)
		assert.Equal(t, wantMoved, conn != server.resetter.currentConn())
		return dialed
	}
	testcases := []struct {
		name      string
		etcd      func() *fakeEtcd
		firstDial time.Duration
		wantMoved bool
	}{{
		name:      "current member recovers",
		etcd:      func() *fakeEtcd { return &fakeEtcd{first: hangFor(outage), later: hang} },
		firstDial: dialDelay,
	}, {
		name:      "another member recovers",
		etcd:      func() *fakeEtcd { return &fakeEtcd{first: hang, later: hangFor(outage)} },
		firstDial: dialDelay,
		wantMoved: true,
	}, {
		name: "members refuse the check",
		etcd: func() *fakeEtcd {
			start := time.Now()
			refuse := func(ctx context.Context, key string) error {
				if key == checkKey {
					return rpctypes.ErrGRPCUnhealthy
				}
				return hang(ctx, key)
			}
			return &fakeEtcd{first: refuse, later: func(ctx context.Context, key string) error {
				if time.Since(start) < outage {
					return refuse(ctx, key)
				}
				return nil
			}}
		},
		firstDial: minStallDuration,
		wantMoved: true,
	}, {
		name: "another member becomes reachable",
		etcd: func() *fakeEtcd {
			start := time.Now()
			return &fakeEtcd{first: hang, refuse: func(number int) bool {
				return number > 1 && time.Since(start) < outage
			}}
		},
		firstDial: dialDelay,
		wantMoved: true,
	}}
	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				dialed := run(t, tc.etcd(), tc.wantMoved)
				require.Greater(t, len(dialed), 10)
				assert.Equal(t, tc.firstDial, dialed[1].Sub(dialed[0]))
				for i := 2; i < len(dialed); i++ {
					wait := minRetryWait
					if i > quickDials {
						wait = maxRetryWait
					}
					gap := dialed[i].Sub(dialed[i-1])
					assert.GreaterOrEqual(t, gap, headStart+maxAnswerWait)
					assert.Less(t, gap, headStart+maxAnswerWait+wait)
				}
			})
		})
	}

	// Each read starts another check.
	t.Run("etcd is slow", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			slow := func(ctx context.Context, key string) error {
				d := headStart + time.Second
				if key != checkKey {
					d += minStallDuration
				}
				return hangFor(d)(ctx, key)
			}
			etcd := &fakeEtcd{first: slow, later: slow}
			server := newFakeClient(t, etcd)
			for start := time.Now(); time.Since(start) < outage; {
				_, _, err := server.Get(t.Context(), "key")
				require.NoError(t, err)
			}
			dialed := etcd.dialTimes()
			require.Greater(t, len(dialed), 10)
			// The average wait is about half of maxRetryWait longer than the shortest.
			average := dialed[len(dialed)-1].Sub(dialed[0]) / time.Duration(len(dialed)-1)
			assert.Greater(t, average, headStart+maxAnswerWait+maxRetryWait/4)
		})
	})

	t.Run("first new connection fails", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			resetter := newFakeClient(t, &fakeEtcd{first: hang}).resetter
			newClient := resetter.newClient
			resetter.newClient = func() (*clientv3.Client, error) {
				resetter.newClient = newClient
				return nil, assert.AnError
			}
			next := resetter.check(resetter.currentConn())
			require.NotNil(t, next)
			next.client.Close()
		})
	})

	t.Run("quick dials end", func(t *testing.T) {
		// The waits are random, so take the longest of many.
		var longest time.Duration
		for range 50 {
			resetter := newIdleResetter(t)
			for range quickDials {
				resetter.countDial()
			}
			longest = max(longest, resetter.untilNextDial())
		}
		assert.Greater(t, longest, headStart+maxAnswerWait+minRetryWait)
	})

	t.Run("backoff ends", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			resetter := newIdleResetter(t)
			for range quickDials {
				resetter.countDial()
			}
			time.Sleep(resetter.untilNextDial() + 2*maxRetryWait)
			resetter.countDial()
			assert.Equal(t, quickDials+1, resetter.dials)
			time.Sleep(resetter.untilNextDial() + 2*maxRetryWait + 1)
			resetter.countDial()
			assert.Equal(t, 1, resetter.dials)
		})
	})

	t.Run("clients spread out", func(t *testing.T) {
		seconds := make(map[time.Duration]bool)
		for range 5 {
			synctest.Test(t, func(t *testing.T) {
				dialed := run(t, &fakeEtcd{first: hangFor(outage), later: hang}, false)
				seconds[dialed[2].Sub(dialed[1])] = true
			})
		}
		assert.Greater(t, len(seconds), 1)
	})
}

// TestCheckWithoutConnection checks that the client leaves it to gRPC to reconnect when it
// loses the connection, and that a call then times out.
func TestCheckWithoutConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		etcd := &fakeEtcd{refuse: func(number int) bool { return number > 1 }}
		server := newFakeClient(t, etcd)
		conn := server.resetter.currentConn()
		_, _, err := server.Get(t.Context(), "key")
		require.NoError(t, err)

		etcd.mu.Lock()
		etcd.conns[0].Close()
		etcd.mu.Unlock()
		grpcConn := conn.client.ActiveConnection()
		require.True(t, grpcConn.WaitForStateChange(t.Context(), connectivity.Ready))
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		_, _, err = server.Get(ctx, "key")
		require.True(t, topo.IsErrType(err, topo.Timeout), "unexpected error: %v", err)
		synctest.Wait()
		next, done := server.resetter.compare(conn)
		assert.Nil(t, next)
		assert.True(t, done)
	})
}

// TestCloseDuringCheck checks that closing the client ends a check, whether it is waiting
// for an answer or for its next attempt, and closes every connection.
func TestCloseDuringCheck(t *testing.T) {
	refuse := func(ctx context.Context, key string) error {
		if key == checkKey {
			return rpctypes.ErrGRPCUnhealthy
		}
		return hang(ctx, key)
	}
	testcases := []struct {
		name       string
		member     func(ctx context.Context, key string) error
		closeAfter time.Duration
	}{
		{name: "asking the member", member: hang, closeAfter: minStallDuration + headStart/2},
		{name: "asking a new connection", member: hang, closeAfter: dialDelay + maxAnswerWait/2},
		{name: "asking the member again", member: hang, closeAfter: dialDelay + maxAnswerWait + headStart/2},
		{name: "waiting", member: hang, closeAfter: 2 * time.Minute},
		// The first new connection comes after minStallDuration.
		{name: "refused", member: refuse, closeAfter: minStallDuration + maxAnswerWait + minRetryWait + headStart/2},
	}
	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				etcd := &fakeEtcd{first: tc.member, later: tc.member}
				server := newFakeClient(t, etcd)
				go func() {
					time.Sleep(tc.closeAfter)
					server.Close()
				}()
				_, _, err := server.Get(t.Context(), "key")
				require.True(t, topo.IsErrType(err, topo.Interrupted), "unexpected error: %v", err)
				synctest.Wait()
				assert.False(t, isChecking(server.resetter))
				assertClosed(t, etcd)
				dials := etcd.dials()
				time.Sleep(time.Minute)
				assert.Equal(t, dials, etcd.dials())
			})
		})
	}
}

// TestCloseAfterReconnect checks that closing the client also closes a connection that it no
// longer uses, and that the client can't reconnect after that.
func TestCloseAfterReconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		etcd := &fakeEtcd{first: hang, write: func(ctx context.Context) error { return hang(ctx, "") }}
		server := newFakeClient(t, etcd)
		resetter := server.resetter
		go func() {
			time.Sleep(reconnectDelay + time.Second)
			assert.Equal(t, 2, etcd.dials())
			server.Close()
		}()
		_, err := server.Create(t.Context(), "new", nil)
		require.True(t, topo.IsErrType(err, topo.Interrupted), "unexpected error: %v", err)
		synctest.Wait()
		assertClosed(t, etcd)

		// A check can end, or a call can fail, while the client closes.
		conn := resetter.currentConn()
		resetter.startCheck(conn, time.Now(), "method", rpctypes.ErrGRPCNoLeader)
		assert.False(t, isChecking(resetter))
		next, err := resetter.newConn()
		require.NoError(t, err)
		resetter.mu.Lock()
		resetter.reconnect(next, "method", rpctypes.ErrGRPCNoLeader)
		resetter.mu.Unlock()
		assert.Same(t, conn, resetter.currentConn())
		assert.Equal(t, connectivity.Shutdown, next.client.ActiveConnection().GetState())
	})
}

func isChecking(resetter *connResetter) bool {
	resetter.mu.Lock()
	defer resetter.mu.Unlock()
	return resetter.checking
}

// connEnds reports when a connection to a gRPC server ends.
type connEnds chan struct{}

func (connEnds) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context { return ctx }

func (connEnds) HandleRPC(context.Context, stats.RPCStats) {}

func (connEnds) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }

func (ce connEnds) HandleConn(_ context.Context, event stats.ConnStats) {
	if _, ok := event.(*stats.ConnEnd); ok {
		close(ce)
	}
}

// TestFailedStart checks that a client that can't use etcd when it starts closes its
// connection.
func TestFailedStart(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	ends := make(connEnds)
	// It serves no reads.
	grpcServer := grpc.NewServer(grpc.StatsHandler(ends))
	go grpcServer.Serve(listener)
	t.Cleanup(grpcServer.Stop)

	_, err = NewServer(listener.Addr().String(), "/")
	require.ErrorContains(t, err, "unable to connect to etcd")
	select {
	case <-ends:
	case <-time.After(30 * time.Second):
		require.Fail(t, "the connection is still open")
	}
}

// TestStallDuringCheck checks that the client reconnects when the member stalls while a check
// that an earlier call started waits to try a new connection.
func TestStallDuringCheck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const nextDial = 20 * time.Second
		slowRead := hangFor(minStallDuration + time.Second)
		checked := make(chan time.Time, 10)
		etcd := &fakeEtcd{first: func(ctx context.Context, key string) error {
			switch key {
			case "/slow":
				return slowRead(ctx, key)
			case checkKey:
				checked <- time.Now()
			}
			return hang(ctx, key)
		}}
		server := newFakeClient(t, etcd)
		start := time.Now()
		server.resetter.mu.Lock()
		server.resetter.nextDial = start.Add(nextDial)
		server.resetter.mu.Unlock()

		// This call fails later than the next one stalls, but says nothing new.
		ctx, cancel := context.WithTimeout(t.Context(), nextDial/2)
		defer cancel()
		go server.Get(ctx, "key")
		_, _, err := server.Get(t.Context(), "slow")
		require.NoError(t, err)
		require.True(t, isChecking(server.resetter))
		_, _, err = server.Get(t.Context(), "key")
		require.NoError(t, err)
		// The etcd client waits a moment before it retries the read.
		assert.InDelta(t, nextDial+recoveryWait, time.Since(start), float64(time.Second))
		// It doesn't ask the member before the answer can matter.
		assert.Equal(t, nextDial-headStart, (<-checked).Sub(start))
	})
}

// assertClosed checks that the client has closed all its connections. It must run on a fake
// clock: a read from an open connection then takes time.
func assertClosed(t *testing.T, etcd *fakeEtcd) {
	t.Helper()
	etcd.mu.Lock()
	defer etcd.mu.Unlock()
	start := time.Now()
	for _, conn := range etcd.conns {
		_, err := conn.Read(make([]byte, 1))
		require.Error(t, err)
	}
	assert.Zero(t, time.Since(start), "a connection was still open")
}

// TestStartCheck checks that a late result on a connection that the client has replaced
// says nothing about the new one, and that only one check runs at a time.
func TestStartCheck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		etcd := &fakeEtcd{first: hang}
		server := newFakeClient(t, etcd)
		previous := server.resetter.currentConn()
		for range 2 {
			server.resetter.startCheck(previous, time.Now(), "method", rpctypes.ErrGRPCNoLeader)
		}
		time.Sleep(time.Minute)
		require.NotSame(t, previous, server.resetter.currentConn())
		require.Equal(t, 2, etcd.dials())
		server.resetter.startCheck(previous, time.Now(), "method", rpctypes.ErrGRPCNoLeader)
		assert.False(t, isChecking(server.resetter))
	})
}

// TestCanReconnect checks for which topo addresses a new connection can lead to another
// member, and that this depends on the number of different endpoints.
func TestCanReconnect(t *testing.T) {
	testcases := []struct {
		address string
		want    bool
	}{
		{address: "localhost:2379", want: true},
		{address: "http://localhost:2379", want: true},
		{address: "https://localhost:2379", want: true},
		{address: "unix-etcd:2379", want: true},
		{address: "http:2379", want: true},
		{address: "[::1]:2379", want: true},
		{address: "localhost:etcd-client", want: true},
		{address: "localhost:2379,", want: true},
		{address: ",localhost:2379", want: true},
		{address: "localhost:2379, ", want: true},
		{address: "localhost:2379,localhost:2379", want: true},
		{address: "http://localhost:2379/, localhost:2379", want: true},
		{address: "https://localhost:2379,localhost:2379", want: true},
		{address: ""},
		{address: "localhost:2379,localhost:22379"},
		{address: "http:2379,localhost:2379"},
		{address: "localhost:2379,localhost:22379,localhost:2379"},
		{address: "localhost:2379,unix:etcd.sock"},
		{address: "unix:///tmp/etcd.sock"},
		{address: "unixs:///tmp/etcd.sock"},
		{address: "unix:etcd.sock"},
		{address: "unixs:etcd.sock"},
		{address: "UNIX:/tmp/etcd.sock"},
	}
	for _, tc := range testcases {
		endpoints := strings.Split(tc.address, ",")
		assert.Equal(t, tc.want, canReconnect(endpoints), tc.address)
		cli, resetter, err := newClient(clientv3.Config{Endpoints: endpoints}, checkKey)
		require.NoError(t, err, tc.address)
		assert.Equal(t, tc.want, resetter != nil, tc.address)
		(&Server{cli: cli, resetter: resetter, running: make(chan struct{})}).Close()
	}
}

// TestReconnectMovesStreams checks with a real etcd, and with TLS, that a watch and a
// lock survive a reconnect. The etcd client and gRPC don't document what this relies
// on, so this also shows whether a new version of them still works that way.
func TestReconnectMovesStreams(t *testing.T) {
	address, certs := startEtcdWithTLS(t)
	tlsConfig, err := newTLSConfig(address, certs.ClientCert, certs.ClientKey, certs.ServerCA)
	require.NoError(t, err)
	cli, resetter, err := newClient(clientv3.Config{
		Endpoints:   []string{address},
		DialTimeout: 30 * time.Second,
		TLS:         tlsConfig,
	}, checkKey)
	require.NoError(t, err)
	server := &Server{cli: cli, resetter: resetter, root: "/", running: make(chan struct{})}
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
		next, err := resetter.newConn()
		require.NoError(t, err)
		require.Equal(t, served, resetter.ask(ctx, next))
		resetter.mu.Lock()
		resetter.reconnect(next, "method", rpctypes.ErrGRPCNoLeader)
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
	}
	require.NoError(t, lock.Unlock(ctx))
	// The etcd client's own connection has never been used.
	assert.Equal(t, connectivity.Idle, cli.ActiveConnection().GetState())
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
			synctest.Test(t, func(t *testing.T) {
				etcd := &fakeEtcd{write: func(ctx context.Context) error {
					if !tc.giveUp {
						// This is what gRPC reports for a lost connection.
						return status.Error(codes.Unavailable, "error reading from server: EOF")
					}
					<-ctx.Done()
					return nil
				}}
				server := newFakeClient(t, etcd)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if tc.giveUp {
					time.AfterFunc(time.Second, cancel)
				}
				_, err := server.LockName(ctx, "name", "contents")
				require.True(t, topo.IsErrType(err, tc.errCode), "unexpected error: %v", err)
				synctest.Wait()
				etcd.mu.Lock()
				defer etcd.mu.Unlock()
				assert.Equal(t, []int64{fakeLeaseID}, etcd.revoked)
			})
		})
	}
}

// TestCloseDuringLock checks that a lock fails, rather than panics, when the
// server is closed while etcd creates the lock's file.
func TestCloseDuringLock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := newFakeClient(t, &fakeEtcd{write: func(ctx context.Context) error {
			<-ctx.Done()
			return nil
		}})
		time.AfterFunc(time.Second, server.Close)
		_, err := server.LockName(t.Context(), "name", "contents")
		require.True(t, topo.IsErrType(err, topo.Interrupted), "unexpected error: %v", err)
	})
}

// TestCallDuringReconnect checks that a reconnect ends a read, or a lease grant or revoke,
// even one that hasn't reached the member yet, with an error that makes the etcd client
// retry it, unless the answer has just arrived, and that it doesn't end another write.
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
				resetter := newIdleResetter(t)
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
				replaceConn(t, resetter)
				assert.Equal(t, tc.wantErr, <-done)
			})
		})
	}

	t.Run("canceled without a reconnect", func(t *testing.T) {
		canceled := status.Error(codes.Canceled, "canceled")
		invoker := func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
			return canceled
		}
		resetter := newIdleResetter(t)
		err := resetter.intercept(t.Context(), "method", &etcdserverpb.TxnRequest{}, nil, nil, invoker)
		assert.Equal(t, canceled, err)
	})
}

// newIdleResetter returns a resetter whose connections are never dialed.
func newIdleResetter(t *testing.T) *connResetter {
	resetter, err := newConnResetter(clientv3.Config{Endpoints: []string{"etcd:2379"}}, checkKey)
	require.NoError(t, err)
	t.Cleanup(resetter.close)
	return resetter
}

// replaceConn makes the client reconnect.
func replaceConn(t *testing.T, resetter *connResetter) {
	next, err := resetter.newConn()
	require.NoError(t, err)
	resetter.mu.Lock()
	defer resetter.mu.Unlock()
	resetter.reconnect(next, "method", rpctypes.ErrGRPCNoLeader)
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
				resetter := newIdleResetter(t)
				reconnect := func() { replaceConn(t, resetter) }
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
			resetter := newIdleResetter(t)
			conn := resetter.currentConn()
			conn.replaced = current
			_, cancel := conn.endOnReconnect(t.Context())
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
