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
	"strconv"
	"strings"
	"sync"
	"time"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"vitess.io/vitess/go/vt/log"
)

// minStallDuration is how long a call must have gone unanswered before its
// caller giving up on it counts as a sign of a stalled member.
const minStallDuration = 3 * time.Second

// maxCallWait is how long calls in flight can delay a reconnect. It is
// how long etcd itself works on a write, or tries to confirm a batch of reads with
// its leader, before it gives up, by default.
const maxCallWait = 7 * time.Second

// maxWriteWait is how long the writes that don't move can go on using the previous
// connection after a reconnect. etcd itself gives up on them sooner, unless its election
// timeout is long, but if the connection is dead, the client doesn't hear about that.
const maxWriteWait = 30 * time.Second

// maxStreamWait is the longest that a connection must have been of no use before a
// failed stream makes the client reconnect.
const maxStreamWait = 48 * time.Second

// streamWaitExpiry is how old a connection must be to end the backoff even if it
// never served a call. While a member keeps refusing the client's streams, no
// connection stays open this long. So the streams worked for a while, or the client
// had none, or it couldn't reach etcd.
const streamWaitExpiry = 2 * maxStreamWait

// reconnectPrefix starts the scheme of the names that reconnectEndpoint returns.
const reconnectPrefix = "reconnect-"

// errReconnect ends the streams, and the calls that movesOnReconnect selects, in flight
// when the client reconnects. The etcd client retries those calls, and resumes streams,
// that fail with code Unavailable.
var errReconnect = status.Error(codes.Unavailable, "reconnecting to etcd")

// connResetter makes the etcd client reconnect when the member it is connected to has
// stopped serving requests.
//
// An etcd member that has lost its leader still accepts connections and answers
// gRPC keepalives, but any request that needs the leader hangs until it times
// out. The client sees a healthy connection and keeps using it, so when the
// topo address is a load balancer in front of the etcd members, the client stays
// on that member for as long as the member has no leader. A new connection gives
// the load balancer the chance to choose another member.
//
// Reads, watches and lease grants, revokes and keepalives in flight move to the new
// connection. The etcd client doesn't retry other writes that fail with code Unavailable,
// because etcd may already have made them, so they finish on the previous connection,
// which gRPC then closes.
//
// The client doesn't check whether a new connection is any better. If no member has
// a leader, or if the address always leads to the same leaderless member, it isn't.
// While no member has a leader, a client that has ever tried to take a lock also keeps
// reconnecting, because the etcd client keeps reopening its lease keepalive stream,
// even after the lock is released. Many clients can do so at once, so these reconnects
// back off.
type connResetter struct {
	minStall time.Duration

	// host is the host and port of the endpoint.
	host string

	mu sync.Mutex
	// setEndpoints replaces the etcd client's endpoints. It does nothing until there is
	// a client.
	setEndpoints func(endpoints ...string)
	// reconnects is how often the client has reconnected.
	reconnects int
	// current ends, by a call to endCurrent, when the client reconnects. It is a context
	// so that context.AfterFunc can end the calls and streams in flight that move.
	current    context.Context
	endCurrent context.CancelFunc
	// calls is the number of unary calls in flight that started since the client last
	// reconnected.
	calls int
	// conns holds the latest connection to each endpoint address. There is at most
	// one, because dialOptions installs the resetter only for a single endpoint.
	conns map[string]*trackedConn
	// streamWaits holds how long the connection to an endpoint address must have
	// been of no use before a failed stream makes the client reconnect, if that is
	// longer than minStall. It grows each time a connection is replaced that never
	// served a call that needs the leader. It is removed when a connection does serve
	// one, or ends after streamWaitExpiry.
	streamWaits map[string]time.Duration
}

type trackedConn struct {
	net.Conn
	dialed time.Time
	// lastServed is when a call that needs the leader last succeeded.
	lastServed time.Time
	// stall is why the connection is to be replaced once no calls are in flight,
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
	current, endCurrent := context.WithCancel(context.Background())
	return &connResetter{
		minStall:     minStallDuration,
		setEndpoints: func(...string) {},
		current:      current,
		endCurrent:   endCurrent,
		conns:        make(map[string]*trackedConn),
		streamWaits:  make(map[string]time.Duration),
	}
}

// setClient sets the etcd client that uses the resetter's dial options.
func (cr *connResetter) setClient(cli *clientv3.Client) {
	cr.mu.Lock()
	defer cr.mu.Unlock()
	cr.setEndpoints = cli.SetEndpoints
}

// dialOptions returns the gRPC options that install the resetter in a client of
// the given endpoints. There are none if there are several endpoints: they are
// usually the members themselves, so a new connection leads to the same member, and
// the etcd client already spreads its calls over them. There are also none if the
// endpoint is a unix socket, which always leads to the same member, or is reached
// through an HTTP proxy, which gRPC only supports with its own dialer. The same goes for
// an endpoint whose name from reconnectEndpoint isn't a valid URL, because it has an IPv6
// zone or a named port.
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
	if u, err := url.Parse(reconnectEndpoint(1, host)); err != nil || u.Host != host {
		return nil
	}
	cr.host = host
	return []grpc.DialOption{
		grpc.WithContextDialer(cr.dial),
		// The etcd client's own interceptor, which retries reads and some writes,
		// runs outside this one, so a retry can use the new connection.
		grpc.WithChainUnaryInterceptor(cr.intercept),
		grpc.WithChainStreamInterceptor(cr.interceptStream),
	}
}

// reconnectEndpoint returns another name for the endpoint at host. For a URL with a
// scheme that it doesn't know, the etcd client uses the whole URL as the address and
// its host as the server name, for TLS.
func reconnectEndpoint(reconnects int, host string) string {
	return reconnectPrefix + strconv.Itoa(reconnects) + "://" + host
}

// dial connects to addr and tracks the connection. It returns the connection
// unwrapped because gRPC sets TCP_USER_TIMEOUT only on a *net.TCPConn.
func (cr *connResetter) dial(ctx context.Context, addr string) (net.Conn, error) {
	name := addr
	if strings.HasPrefix(name, reconnectPrefix) {
		addr = cr.host
	}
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
	if cr.reconnects > 0 && name != reconnectEndpoint(cr.reconnects, cr.host) {
		// The client has reconnected in the meantime, so it won't use this connection.
		return conn, nil
	}
	// There is a previous connection only if it was lost, rather than replaced.
	if previous := cr.conns[addr]; previous != nil && time.Since(previous.dialed) > streamWaitExpiry {
		delete(cr.streamWaits, addr)
	}
	cr.conns[addr] = &trackedConn{Conn: conn, dialed: time.Now()}
	return conn, nil
}

// intercept makes a unary call, and makes the client reconnect if the call failed
// because the member is stalled.
func (cr *connResetter) intercept(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	cr.mu.Lock()
	reconnects := cr.reconnects
	cr.calls++
	cr.mu.Unlock()

	callCtx := ctx
	if movesOnReconnect(req) {
		var cancel context.CancelCauseFunc
		callCtx, cancel = cr.endOnReconnect(ctx)
		defer cancel(nil)
	}
	var p peer.Peer
	start := time.Now()
	err := invoker(callCtx, method, req, reply, cc, append(slices.Clip(opts), grpc.Peer(&p))...)
	if err != nil && context.Cause(callCtx) == errReconnect {
		return errReconnect
	}

	cr.mu.Lock()
	defer cr.mu.Unlock()
	if cr.reconnects == reconnects {
		cr.calls--
	}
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
		cr.reconnectIfStalled(&p, start, callerGaveUp(ctx), method, err)
	}
	if cr.calls == 0 {
		cr.reconnectStalled()
	}
	return err
}

// movesOnReconnect returns whether a unary call that is in flight when the client
// reconnects moves to the new connection. These are the calls that Vitess makes and that
// the etcd client retries after an error with code Unavailable. If etcd has already
// handled the first attempt, a retried grant leaves an unused lease behind until it
// expires, and a retried revoke reports that the lease doesn't exist, so an unlock returns
// an error although it released the lock. But an unlock that stayed on a dead connection
// would fail and leave the lock held until its lease expires.
func movesOnReconnect(req any) bool {
	switch req.(type) {
	case *etcdserverpb.RangeRequest,
		*etcdserverpb.LeaseGrantRequest,
		*etcdserverpb.LeaseRevokeRequest:
		return true
	}
	return false
}

// endOnReconnect returns a context for a call or stream that moves to the new connection.
// It is canceled with errReconnect as its cause when the client reconnects. This also ends
// a call that is only just starting: if it has already chosen the previous connection, gRPC
// would let it wait until that is closed. Another write can still wait like that, but no
// longer than the writes that are already in flight, and gRPC then sends it on the new
// connection. The caller must cancel the context after use.
func (cr *connResetter) endOnReconnect(ctx context.Context) (context.Context, context.CancelCauseFunc) {
	cr.mu.Lock()
	current := cr.current
	cr.mu.Unlock()

	ctx, cancel := context.WithCancelCause(ctx)
	stop := context.AfterFunc(current, func() { cancel(errReconnect) })
	context.AfterFunc(ctx, func() { stop() })
	return ctx, cancel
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

// interceptStream opens a stream, and makes the client reconnect if the member ends the
// stream because it is stalled. A member ends lease keepalives, which keep locks alive
// and check them, but not the watches that Vitess opens.
func (cr *connResetter) interceptStream(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	ctx, cancel := cr.endOnReconnect(ctx)
	stream, err := streamer(ctx, desc, cc, method, opts...)
	if err != nil {
		if context.Cause(ctx) == errReconnect {
			err = errReconnect
		}
		cancel(nil)
		return nil, err
	}
	return &resettingStream{ClientStream: stream, resetter: cr, method: method, cancel: cancel}, nil
}

type resettingStream struct {
	grpc.ClientStream
	resetter *connResetter
	method   string
	// cancel ends the stream.
	cancel context.CancelCauseFunc
}

// SendMsg is part of the grpc.ClientStream interface.
func (rs *resettingStream) SendMsg(m any) error {
	err := rs.ClientStream.SendMsg(m)
	// Calling Context before RecvMsg returns stops gRPC from retrying the stream itself.
	if err != nil && context.Cause(rs.Context()) == errReconnect {
		return errReconnect
	}
	return err
}

// RecvMsg is part of the grpc.ClientStream interface.
func (rs *resettingStream) RecvMsg(m any) error {
	err := rs.ClientStream.RecvMsg(m)
	if err == nil {
		return nil
	}
	if context.Cause(rs.Context()) == errReconnect {
		return errReconnect
	}
	if memberGaveUp(err) {
		if p, ok := peer.FromContext(rs.Context()); ok {
			rs.resetter.streamStalled(p, rs.method, err)
		}
	}
	// The stream has ended, but the caller's context may live on.
	rs.cancel(nil)
	return err
}

// streamStalled makes the client reconnect after the member ended a stream with err, on
// the connection that p describes, because it is stalled. Calls in flight get up to
// maxCallWait to finish first: if one succeeds, the member is working, and a long read
// would have to start over. This also delays keeping locks alive, but by much less than
// the default lease.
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
		cr.reconnectAfterCalls(addr, conn, reason)
		return
	}
	cr.reconnect(addr, conn, reason)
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

// reconnectIfStalled makes the client reconnect if err, from a call made at start on the
// connection that p describes, shows that the member is stalled. If the connection has
// served another call since then, the member is working and only the one call was slow.
//
// If the caller gave up, the member may only be slow. Reconnecting would then make the
// etcd client start longer reads over, perhaps again and again. So calls in flight get up
// to maxCallWait to finish first. If the member gave up, they could also still succeed,
// if the member recovers soon. But if it doesn't, waiting makes more calls hang,
// including retries, that might succeed on a new connection. So the client reconnects at
// once. The caller must hold cr.mu.
func (cr *connResetter) reconnectIfStalled(p *peer.Peer, start time.Time, gaveUp bool, method string, err error) {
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
		cr.reconnectAfterCalls(addr, conn, reason)
		return
	}
	cr.reconnect(addr, conn, reason)
}

// reconnectAfterCalls makes the client reconnect once no calls are in flight, or after
// maxCallWait, unless conn serves a call before then. New calls still use conn in the
// meantime. The caller must hold cr.mu.
func (cr *connResetter) reconnectAfterCalls(addr string, conn *trackedConn, reason *stall) {
	if conn.stall != nil {
		return
	}
	conn.stall = reason
	time.AfterFunc(maxCallWait, func() {
		cr.mu.Lock()
		defer cr.mu.Unlock()
		// Do nothing if the connection has served a call or been replaced since.
		if cr.conns[addr] == conn && conn.stall == reason {
			cr.reconnect(addr, conn, reason)
		}
	})
}

// reconnectStalled replaces the connections that were waiting for calls to finish. The
// caller must hold cr.mu.
func (cr *connResetter) reconnectStalled() {
	for addr, conn := range cr.conns {
		if conn.stall != nil {
			cr.reconnect(addr, conn, conn.stall)
		}
	}
}

// reconnect makes the etcd client use a new connection instead of conn, except for the
// calls in flight that movesOnReconnect doesn't select. The caller must hold cr.mu.
func (cr *connResetter) reconnect(addr string, conn *trackedConn, reason *stall) {
	delete(cr.conns, addr)
	cr.backOff(addr, conn)
	log.Warn("Reconnecting to etcd because the current member is not serving requests",
		slog.String("endpoint", addr),
		slog.String("method", reason.method),
		slog.Duration("elapsed", reason.elapsed),
		slog.Any("error", reason.err))

	// gRPC has no way to ask for this. But when an endpoint is gone, it lets the calls in
	// flight on that connection finish and then closes it, and it doesn't know that the
	// new endpoint is the same one.
	cr.reconnects++
	cr.calls = 0
	cr.setEndpoints(reconnectEndpoint(cr.reconnects, cr.host))
	cr.endCurrent()
	cr.current, cr.endCurrent = context.WithCancel(context.Background())
	time.AfterFunc(maxWriteWait, func() { conn.Close() })
}

// backOff sets how long the next connection to addr must have been of no use
// before a failed stream makes the client reconnect, now that conn is being replaced.
// The caller must hold cr.mu.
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
