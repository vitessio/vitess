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
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"vitess.io/vitess/go/vt/log"
)

// minStallDuration is how long a call must have gone unanswered before its
// caller giving up on it counts as a sign of a stalled member.
const minStallDuration = 3 * time.Second

// maxCallWait is how long calls in flight can delay closing a connection. It is
// how long etcd itself works on a write, or tries to confirm a batch of reads with
// its leader, before it gives up, by default.
const maxCallWait = 7 * time.Second

// maxStreamWait is the longest that a connection must have been of no use before a
// failed stream closes it.
const maxStreamWait = 48 * time.Second

// streamWaitExpiry is how old a connection must be to end the backoff even if it
// never served a call. While a member keeps refusing the client's streams, no
// connection stays open this long. So the streams worked for a while, or the client
// had none, or it couldn't reach etcd.
const streamWaitExpiry = 2 * maxStreamWait

// connResetter closes the etcd client's connection to a member that has stopped
// serving requests, so that the client dials again.
//
// An etcd member that has lost its leader still accepts connections and answers
// gRPC keepalives, but any request that needs the leader hangs until it times
// out. The client sees a healthy connection and keeps using it, so when the
// topo address is a load balancer in front of the etcd members, the client stays
// on that member for as long as the member has no leader. A new connection gives
// the load balancer the chance to choose another member.
//
// The client doesn't check whether a new connection is any better. If no member has
// a leader, or if the address always leads to the same leaderless member, it isn't,
// and closing the connection makes writes in flight fail that could have succeeded
// once the member had a leader again. While no member has a leader, a client that
// has ever tried to take a lock also keeps reconnecting, because the etcd client
// keeps reopening its lease keepalive stream, even after the lock is released. Many
// clients can do so at once, so these reconnects back off.
//
// Only the network connection is closed, not the etcd client: the client then
// resumes its watches and lease keepalives over the new connection.
type connResetter struct {
	minStall time.Duration

	mu sync.Mutex
	// calls is the number of unary calls in flight, on any connection: the peer of
	// a call isn't known until the call ends.
	calls int
	// conns holds the latest connection to each endpoint address. There is at most
	// one, because dialOptions installs the resetter only for a single endpoint.
	conns map[string]*trackedConn
	// streamWaits holds how long the connection to an endpoint address must have
	// been of no use before a failed stream closes it, if that is longer than
	// minStall. It grows each time a connection is closed that never served a call
	// that needs the leader. It is removed when a connection does serve one, or ends
	// after streamWaitExpiry.
	streamWaits map[string]time.Duration
}

type trackedConn struct {
	net.Conn
	dialed time.Time
	// lastServed is when a call that needs the leader last succeeded.
	lastServed time.Time
	// stall is why the connection is to be closed once no calls are in flight,
	// or nil if it isn't.
	stall *stall
}

// stall describes a call or stream that failed because the member is stalled.
type stall struct {
	method string
	// elapsed is how long the call took or, for a stream, how long the connection
	// had not served a call.
	elapsed time.Duration
	err     error
}

func newConnResetter() *connResetter {
	return &connResetter{
		minStall:    minStallDuration,
		conns:       make(map[string]*trackedConn),
		streamWaits: make(map[string]time.Duration),
	}
}

// dialOptions returns the gRPC options that install the resetter in a client of
// the given endpoints. There are none if there are several endpoints: they are
// usually the members themselves, so a new connection leads to the same member, and
// the etcd client already spreads its calls over them. There are also none if the
// endpoint is a unix socket, which always leads to the same member, or is reached
// through an HTTP proxy, which gRPC only supports with its own dialer.
func (cr *connResetter) dialOptions(endpoints []string) []grpc.DialOption {
	var host string
	for _, endpoint := range endpoints {
		endpoint = strings.TrimSpace(endpoint)
		lower := strings.ToLower(endpoint)
		if strings.HasPrefix(lower, "unix:") || strings.HasPrefix(lower, "unixs:") {
			return nil
		}
		// Like the etcd client, use only the host and port of a URL.
		if strings.Contains(endpoint, "://") {
			if u, err := url.Parse(endpoint); err == nil {
				endpoint = u.Host
			}
		}
		// The topo address can have a stray comma or list an endpoint twice. The
		// etcd client still makes only one connection then.
		if endpoint == "" || endpoint == host {
			continue
		}
		if host != "" {
			return nil
		}
		host = endpoint
	}
	if host == "" {
		return nil
	}
	// This is how gRPC decides whether to use a proxy.
	req := &http.Request{URL: &url.URL{Scheme: "https", Host: host}}
	if proxy, err := http.ProxyFromEnvironment(req); proxy != nil || err != nil {
		return nil
	}
	return []grpc.DialOption{
		grpc.WithContextDialer(cr.dial),
		// The etcd client's own interceptor, which retries reads and some writes,
		// runs outside this one, so a retry can use the new connection.
		grpc.WithChainUnaryInterceptor(cr.intercept),
		grpc.WithChainStreamInterceptor(cr.interceptStream),
	}
}

// dial connects to addr and tracks the connection. It returns the connection
// unwrapped because gRPC sets TCP_USER_TIMEOUT only on a *net.TCPConn.
func (cr *connResetter) dial(ctx context.Context, addr string) (net.Conn, error) {
	// Like gRPC's own dialer, enable TCP keepalives with the OS's settings.
	dialer := net.Dialer{
		KeepAliveConfig: net.KeepAliveConfig{Enable: true, Idle: -1, Interval: -1, Count: -1},
	}
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}

	cr.mu.Lock()
	defer cr.mu.Unlock()
	// There is a previous connection only if it was lost, rather than closed here.
	if previous := cr.conns[addr]; previous != nil && time.Since(previous.dialed) > streamWaitExpiry {
		delete(cr.streamWaits, addr)
	}
	cr.conns[addr] = &trackedConn{Conn: conn, dialed: time.Now()}
	return conn, nil
}

// intercept makes a unary call, and closes the connection it used if the call
// failed because the member is stalled.
func (cr *connResetter) intercept(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	cr.mu.Lock()
	cr.calls++
	cr.mu.Unlock()

	var p peer.Peer
	start := time.Now()
	err := invoker(ctx, method, req, reply, cc, append(slices.Clip(opts), grpc.Peer(&p))...)

	cr.mu.Lock()
	defer cr.mu.Unlock()
	cr.calls--
	switch {
	case p.LocalAddr == nil:
		// The call never got a connection.
	case err == nil:
		// A member answers serializable reads without its leader.
		read, isRead := req.(*etcdserverpb.RangeRequest)
		if !isRead || !read.Serializable {
			cr.markServed(&p)
		}
	default:
		cr.resetIfStalled(&p, start, callerGaveUp(ctx), method, err)
	}
	if cr.calls == 0 {
		cr.closeStalled()
	}
	return err
}

// callerGaveUp returns whether the caller of a call that has just failed ran out
// of time or canceled it. If not, the member gave up.
func callerGaveUp(ctx context.Context) bool {
	if ctx.Err() != nil {
		return true
	}
	// The member also enforces the caller's deadline, and its answer can arrive
	// just before the context reports that the deadline has passed.
	deadline, ok := ctx.Deadline()
	return ok && !time.Now().Before(deadline)
}

// interceptStream opens a stream, and closes the connection it uses if the member
// ends the stream because it is stalled. A member ends lease keepalives, which
// keep locks alive and check them, but not the watches that Vitess opens.
func (cr *connResetter) interceptStream(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	stream, err := streamer(ctx, desc, cc, method, opts...)
	if err != nil {
		return nil, err
	}
	return &resettingStream{ClientStream: stream, resetter: cr, method: method}, nil
}

type resettingStream struct {
	grpc.ClientStream
	resetter *connResetter
	method   string
}

// RecvMsg is part of the grpc.ClientStream interface.
func (rs *resettingStream) RecvMsg(m any) error {
	err := rs.ClientStream.RecvMsg(m)
	if memberGaveUp(err) {
		if p, ok := peer.FromContext(rs.Context()); ok {
			rs.resetter.streamStalled(p, rs.method, err)
		}
	}
	return err
}

// streamStalled closes the connection that p describes after the member ended a
// stream with err because it is stalled. Calls in flight get up to maxCallWait to
// finish first: the member can take longer to give up on a write, which the etcd
// client may then retry, and a long read would have to start over. This also delays
// keeping locks alive, but by much less than the default lease.
func (cr *connResetter) streamStalled(p *peer.Peer, method string, err error) {
	cr.mu.Lock()
	defer cr.mu.Unlock()
	addr, conn := cr.find(p)
	if conn == nil {
		return
	}
	// A member refuses a new keepalive stream as soon as it has no leader, which
	// may be only for a moment, and the etcd client soon opens another. So wait
	// until the connection has been of no use for a while. This also limits how
	// often the client dials. The wait grows while reconnecting doesn't help.
	since := conn.dialed
	if conn.lastServed.After(since) {
		since = conn.lastServed
	}
	elapsed := time.Since(since)
	if elapsed < max(cr.minStall, cr.streamWaits[addr]) {
		return
	}
	reason := &stall{method: method, elapsed: elapsed, err: err}
	if cr.calls > 0 {
		cr.closeAfterCalls(addr, conn, reason)
		return
	}
	cr.close(addr, conn, reason)
}

// isStalled returns whether err, from a call that took elapsed, suggests that
// the member cannot serve requests.
func isStalled(err error, elapsed, minStall time.Duration) bool {
	switch status.Code(err) {
	case codes.DeadlineExceeded, codes.Canceled:
		// The caller gave up. It may do so for its own reasons, or after a
		// deadline too short to say anything about the member.
		//
		// A member also reports DeadlineExceeded, after more than 5s, when it has
		// no leader to pass a write to. The etcd client then retries the write if
		// the caller still has time left.
		return elapsed >= minStall
	}
	return memberGaveUp(err)
}

// notPrimaryLessor is how a member that believes it is the leader, but can't
// confirm it, ends a lease keepalive. For example, its disk may be stuck, and the
// other members may have elected a new leader. etcd sends this error with code
// Unknown, and rpctypes has no constant for it.
const notPrimaryLessor = "not a primary lessor"

// memberGaveUp returns whether err is the member's own report that it cannot
// serve a request.
func memberGaveUp(err error) bool {
	switch err := rpctypes.Error(err); {
	case errors.Is(err, rpctypes.ErrNoLeader),
		errors.Is(err, rpctypes.ErrTimeout),
		errors.Is(err, rpctypes.ErrTimeoutDueToLeaderFail),
		errors.Is(err, rpctypes.ErrTimeoutDueToConnectionLost),
		rpctypes.ErrorDesc(err) == notPrimaryLessor:
		return true
	}
	return false
}

// find returns the tracked connection that p describes, and its endpoint
// address. The caller must hold cr.mu.
func (cr *connResetter) find(p *peer.Peer) (string, *trackedConn) {
	for addr, conn := range cr.conns {
		if conn.LocalAddr().String() == p.LocalAddr.String() && conn.RemoteAddr().String() == p.Addr.String() {
			return addr, conn
		}
	}
	return "", nil
}

// markServed records that the connection that p describes has served a call that
// needs the leader, so the member is working. The caller must hold cr.mu.
func (cr *connResetter) markServed(p *peer.Peer) {
	if addr, conn := cr.find(p); conn != nil {
		conn.lastServed = time.Now()
		conn.stall = nil
		delete(cr.streamWaits, addr)
	}
}

// resetIfStalled closes the connection that p describes if err, from a call made
// at start, shows that the member is stalled. If the connection has served
// another call since then, the member is working and only the one call was slow.
//
// If the caller gave up, the member may only be slow. Closing the connection would
// then make writes in flight fail that etcd may still commit, and make the etcd
// client start longer reads over, perhaps again and again. So calls in flight get up
// to maxCallWait to finish first. If the member gave up, they could also still
// succeed, if the member recovers soon. But if it doesn't, waiting makes more calls
// hang, including retries, that might succeed on a new connection. So the connection
// is closed at once. The caller must hold cr.mu.
func (cr *connResetter) resetIfStalled(p *peer.Peer, start time.Time, gaveUp bool, method string, err error) {
	addr, conn := cr.find(p)
	if conn == nil || conn.lastServed.After(start) {
		return
	}
	// Don't blame the member for time the call spent waiting for a connection.
	if conn.dialed.After(start) {
		start = conn.dialed
	}
	elapsed := time.Since(start)
	if !isStalled(err, elapsed, cr.minStall) {
		return
	}
	reason := &stall{method: method, elapsed: elapsed, err: err}
	if gaveUp && cr.calls > 0 {
		cr.closeAfterCalls(addr, conn, reason)
		return
	}
	cr.close(addr, conn, reason)
}

// closeAfterCalls closes conn once no calls are in flight, or after maxCallWait,
// unless it serves a call before then. New calls still use conn in the meantime,
// and closing it makes writes among them fail. The caller must hold cr.mu.
func (cr *connResetter) closeAfterCalls(addr string, conn *trackedConn, reason *stall) {
	if conn.stall != nil {
		return
	}
	conn.stall = reason
	time.AfterFunc(maxCallWait, func() {
		cr.mu.Lock()
		defer cr.mu.Unlock()
		// Do nothing if the connection has served a call or been closed since.
		if cr.conns[addr] == conn && conn.stall == reason {
			cr.close(addr, conn, reason)
		}
	})
}

// closeStalled closes the connections that were waiting for calls to finish. The
// caller must hold cr.mu.
func (cr *connResetter) closeStalled() {
	for addr, conn := range cr.conns {
		if conn.stall != nil {
			cr.close(addr, conn, conn.stall)
		}
	}
}

// close closes conn, so that the etcd client dials again. The caller must hold
// cr.mu.
func (cr *connResetter) close(addr string, conn *trackedConn, reason *stall) {
	delete(cr.conns, addr)
	cr.backOff(addr, conn)
	log.Warn("Reconnecting to etcd because the current member is not serving requests",
		slog.String("endpoint", addr),
		slog.String("method", reason.method),
		slog.Duration("elapsed", reason.elapsed),
		slog.Any("error", reason.err))
	conn.Close()
}

// backOff sets how long the next connection to addr must have been of no use
// before a failed stream closes it, now that conn is being closed. The caller must
// hold cr.mu.
func (cr *connResetter) backOff(addr string, conn *trackedConn) {
	if !conn.lastServed.IsZero() || time.Since(conn.dialed) > streamWaitExpiry {
		delete(cr.streamWaits, addr)
		return
	}
	// Double the wait on average. Clients that lost their leader at the same time
	// then don't keep reconnecting at the same time.
	wait := max(cr.minStall, cr.streamWaits[addr])
	cr.streamWaits[addr] = min(wait*3/2+rand.N(wait+1), maxStreamWait)
}
