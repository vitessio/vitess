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
	"net/url"
	"strings"
	"sync"
	"time"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"vitess.io/vitess/go/vt/log"
)

const (
	// minStallDuration is how long a call must go unanswered before the client checks the
	// member.
	minStallDuration = 3 * time.Second

	// headStart is how long the member has to answer the check before the client tries a new
	// connection. A member that works can need that long if it is slow, or if the answer has
	// to wait for a large one on a slow connection. It may also have no leader for only a
	// moment.
	headStart = 3 * time.Second

	// maxAnswerWait is how long a new connection has to answer.
	maxAnswerWait = 4 * time.Second

	// recoveryWait is how long the member still has to answer once a new connection has done
	// so. When a cluster elects a leader, both answer at about the same time.
	recoveryWait = 250 * time.Millisecond

	// The client can try quickDials new connections in a row about as fast as they can fail
	// to answer, because a load balancer can choose the same member again. If none of those
	// helps, another one may not either, so it then waits longer. It adds a random wait each
	// time, up to minRetryWait or maxRetryWait, so that clients spread out.
	quickDials   = 4
	minRetryWait = time.Second
	maxRetryWait = 15 * time.Second

	// maxWriteWait is how long writes in flight can go on using the previous connection
	// after a reconnect. etcd itself gives up on them sooner, unless its election timeout
	// is long, but if the connection is dead, the client doesn't hear about that.
	maxWriteWait = 30 * time.Second
)

// errReconnect ends the streams, and the calls that movesOnReconnect selects, in flight
// when the client reconnects. The etcd client retries those calls, and resumes streams,
// that fail with code Unavailable. It doesn't retry other writes that do.
var errReconnect = status.Error(codes.Unavailable, "reconnecting to etcd")

// errUnanswered is the reason for a check while the call is still in flight.
var errUnanswered = errors.New("no answer yet")

// connResetter makes the etcd client reconnect when the member it is connected to has
// stopped serving requests, but a new connection leads to one that serves them.
//
// An etcd member that has lost its leader still accepts connections and answers
// gRPC keepalives, but any request that needs the leader hangs until it times
// out. The client sees a healthy connection and keeps using it, so when the
// topo address is a load balancer in front of the etcd members, the client stays
// on that member for as long as the member has no leader. A new connection gives
// the load balancer the chance to choose another member.
//
// A call that hangs or fails doesn't show whether a new connection would help: the member
// may only be slow, or no member may have a leader. So the resetter then sends a small read
// that needs the leader to the member and, if it doesn't answer in time, on a new connection
// too. It only moves to that if it answers first, and the current connection hasn't served
// any other call in the meantime: an overloaded etcd can take a different time for each read.
//
// The etcd client has no way to replace its connection. So the resetter makes the
// connections, and its interceptors send each call on the current one instead of the etcd
// client's own, which is never used and so never dialed.
//
// Reads, watches and lease grants, revokes and keepalives in flight move to the new
// connection. The etcd client doesn't retry other writes that fail with code Unavailable,
// because etcd may already have made them, so they finish on the previous connection.
type connResetter struct {
	// newClient returns a client for a new connection. The resetter only uses its gRPC
	// connection, which then has the same settings as the etcd client's own.
	newClient func() (*clientv3.Client, error)
	// checkKey is the key that checks read. It needn't exist.
	checkKey string

	// closed ends, by a call to cancel, when the etcd client closes. It is a context so
	// that it can end the checks.
	closed context.Context
	cancel context.CancelFunc

	mu      sync.Mutex
	current *etcdConn
	// checking is whether a check of the current connection is running.
	checking bool
	// dials is how many new connections the resetter has tried without a long pause, and
	// nextDial is when it can try another. They outlive a check, because the next call can
	// soon start another.
	dials    int
	nextDial time.Time
}

// etcdConn is a connection to an etcd member.
type etcdConn struct {
	client *clientv3.Client
	// replaced ends, by a call to replace, when the client reconnects. It is a context so
	// that context.AfterFunc can end the calls and streams in flight that move.
	replaced context.Context
	replace  context.CancelFunc
	// connResetter.mu protects the fields below.

	// lastServed is when a call that needs the leader last succeeded.
	lastServed time.Time
	// suspectSince is when the latest call started that gave a reason for a check.
	suspectSince time.Time
}

// newConnResetter returns a resetter for clients with the given config, which must have a
// single endpoint. It doesn't connect yet.
func newConnResetter(config clientv3.Config, checkKey string) (*connResetter, error) {
	closed, cancel := context.WithCancel(context.Background())
	cr := &connResetter{
		newClient: func() (*clientv3.Client, error) { return clientv3.New(config) },
		checkKey:  checkKey,
		closed:    closed,
		cancel:    cancel,
	}
	var err error
	cr.current, err = cr.newConn()
	if err != nil {
		cancel()
		return nil, err
	}
	return cr, nil
}

// canReconnect returns whether a new connection to the endpoints can lead to another
// member. It can't if there are several endpoints: they are usually the members themselves,
// and the etcd client already spreads its calls over them. Nor can it if the endpoint is a
// unix socket.
func canReconnect(endpoints []string) bool {
	var host string
	for _, endpoint := range endpoints {
		endpoint = strings.TrimSpace(endpoint)
		lower := strings.ToLower(endpoint)
		if strings.HasPrefix(lower, "unix:") || strings.HasPrefix(lower, "unixs:") {
			return false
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
			return false
		}
		host = endpoint
	}
	return host != ""
}

// dialOptions returns the gRPC options that install the resetter in an etcd client.
func (cr *connResetter) dialOptions() []grpc.DialOption {
	return []grpc.DialOption{
		// The etcd client's own interceptor, which retries reads and some writes,
		// runs outside this one, so a retry can use the new connection.
		grpc.WithChainUnaryInterceptor(cr.intercept),
		grpc.WithChainStreamInterceptor(cr.interceptStream),
	}
}

// close closes the connections.
func (cr *connResetter) close() {
	cr.mu.Lock()
	defer cr.mu.Unlock()
	cr.cancel()
	cr.current.client.Close()
}

func (cr *connResetter) newConn() (*etcdConn, error) {
	client, err := cr.newClient()
	if err != nil {
		return nil, err
	}
	replaced, replace := context.WithCancel(context.Background())
	return &etcdConn{client: client, replaced: replaced, replace: replace}, nil
}

func (cr *connResetter) currentConn() *etcdConn {
	cr.mu.Lock()
	defer cr.mu.Unlock()
	return cr.current
}

// intercept makes a unary call on the current connection, and checks the member if the call
// goes unanswered for minStallDuration or the member reports that it can't serve it.
func (cr *connResetter) intercept(ctx context.Context, method string, req, reply any, _ *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	conn := cr.currentConn()
	callCtx := ctx
	if movesOnReconnect(req) {
		var cancel context.CancelCauseFunc
		callCtx, cancel = conn.endOnReconnect(ctx)
		defer cancel(nil)
	}
	start := time.Now()
	stalled := time.AfterFunc(minStallDuration, func() {
		cr.startCheck(conn, start, method, errUnanswered)
	})
	err := invoker(callCtx, method, req, reply, conn.client.ActiveConnection(), opts...)
	stalled.Stop()
	switch {
	case err == nil:
		// A member answers serializable reads without its leader.
		if read, ok := req.(*etcdserverpb.RangeRequest); !ok || !read.Serializable {
			cr.markServed(conn)
		}
	case conn.ended(err) && ctx.Err() == nil && cr.closed.Err() == nil:
		// The etcd client would retry any call after this error, but etcd may already
		// have made a write.
		return errReconnect
	case memberGaveUp(err), time.Since(start) >= minStallDuration:
		// If the call took that long, it has already given a reason for a check, but the
		// member may have stalled since it passed that.
		cr.startCheck(conn, start, method, err)
	}
	return err
}

// ended returns whether err can be the result of a reconnect: it ended the call at once, or
// closed the connection after maxWriteWait. gRPC reports both with code Canceled.
func (ec *etcdConn) ended(err error) bool {
	return ec.replaced.Err() != nil && status.Code(err) == codes.Canceled
}

// markServed records that conn has served a call that needs the leader.
func (cr *connResetter) markServed(conn *etcdConn) {
	cr.mu.Lock()
	defer cr.mu.Unlock()
	conn.lastServed = time.Now()
}

// stillServes returns whether conn has served a call that needs the leader since the latest
// call started that gave a reason for a check.
func (cr *connResetter) stillServes(conn *etcdConn) bool {
	cr.mu.Lock()
	defer cr.mu.Unlock()
	return conn.lastServed.After(conn.suspectSince)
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

// endOnReconnect returns a context for a call or stream on the connection that moves when
// the client reconnects. It is then canceled with errReconnect as its cause. The caller
// must cancel the context after use.
func (ec *etcdConn) endOnReconnect(ctx context.Context) (context.Context, context.CancelCauseFunc) {
	ctx, cancel := context.WithCancelCause(ctx)
	stop := context.AfterFunc(ec.replaced, func() { cancel(errReconnect) })
	context.AfterFunc(ctx, func() { stop() })
	return ctx, cancel
}

// interceptStream opens a stream on the current connection, and checks the member if it
// ends the stream because it can't serve it. A member ends lease keepalives, which keep
// locks alive and check them, but not the watches that Vitess opens.
func (cr *connResetter) interceptStream(ctx context.Context, desc *grpc.StreamDesc, _ *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	conn := cr.currentConn()
	ctx, cancel := conn.endOnReconnect(ctx)
	stream, err := streamer(ctx, desc, conn.client.ActiveConnection(), method, opts...)
	if err != nil {
		if context.Cause(ctx) == errReconnect {
			err = errReconnect
		}
		cancel(nil)
		return nil, err
	}
	return &resettingStream{ClientStream: stream, resetter: cr, conn: conn, method: method, cancel: cancel}, nil
}

type resettingStream struct {
	grpc.ClientStream
	resetter *connResetter
	conn     *etcdConn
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
		rs.resetter.startCheck(rs.conn, time.Now(), rs.method, err)
	}
	// The stream has ended, but the caller's context may live on.
	rs.cancel(nil)
	return err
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

// startCheck starts to check whether conn still leads to a member that serves requests,
// unless the client no longer uses conn. The reason for the check is that a call or stream
// of the given method has had err as its result, or no answer, since start. If a check is
// already running, that takes the new reason into account.
func (cr *connResetter) startCheck(conn *etcdConn, start time.Time, method string, err error) {
	cr.mu.Lock()
	defer cr.mu.Unlock()
	if cr.current != conn || cr.closed.Err() != nil {
		return
	}
	if start.After(conn.suspectSince) {
		conn.suspectSince = start
	}
	if cr.checking {
		return
	}
	cr.checking = true
	go func() {
		next := cr.check(conn)
		cr.mu.Lock()
		defer cr.mu.Unlock()
		cr.checking = false
		if next != nil {
			cr.reconnect(next, method, err)
		}
	}()
}

// check returns a new connection that leads to a member that serves requests, or nil if
// conn still leads to one or the client closes. While neither connection serves any, it
// keeps trying other new ones.
func (cr *connResetter) check(conn *etcdConn) *etcdConn {
	for {
		select {
		case <-time.After(cr.untilNextDial() - headStart):
		case <-cr.closed.Done():
			return nil
		}
		next, done := cr.compare(conn)
		if done {
			return next
		}
	}
}

// untilNextDial returns how long the resetter has to wait before it can try another new
// connection.
func (cr *connResetter) untilNextDial() time.Duration {
	cr.mu.Lock()
	defer cr.mu.Unlock()
	return max(time.Until(cr.nextDial), 0)
}

// countDial records that the resetter tries a new connection now, and sets when it can try
// another.
func (cr *connResetter) countDial() {
	cr.mu.Lock()
	defer cr.mu.Unlock()
	if time.Since(cr.nextDial) > 2*maxRetryWait {
		cr.dials = 0
	}
	cr.dials++
	wait := minRetryWait
	if cr.dials >= quickDials {
		wait = maxRetryWait
	}
	cr.nextDial = time.Now().Add(headStart + maxAnswerWait + rand.N(wait))
}

// compare asks the member that conn leads to and, if it doesn't answer within headStart, one
// that a new connection leads to. It returns the new connection if only that one answers,
// and conn hasn't served another call in the meantime. done is false if neither of them is of
// use.
func (cr *connResetter) compare(conn *etcdConn) (next *etcdConn, done bool) {
	ctx, cancel := context.WithTimeout(cr.closed, headStart+maxAnswerWait)
	defer cancel()

	currentAnswer := make(chan answer, 1)
	go func() { currentAnswer <- cr.ask(ctx, conn) }()
	select {
	case a := <-currentAnswer:
		if a != noAnswer {
			return nil, true
		}
		currentAnswer = nil
	case <-time.After(headStart):
	}
	if cr.stillServes(conn) {
		return nil, true
	}

	// A member that refuses the read does so before its headStart is over.
	select {
	case <-time.After(cr.untilNextDial()):
	case <-ctx.Done():
		return nil, false
	}
	cr.countDial()
	next, err := cr.newConn()
	if err != nil {
		log.Warn("Failed to create another etcd connection", slog.Any("error", err))
		return nil, false
	}
	nextAnswer := make(chan answer, 1)
	go func() { nextAnswer <- cr.ask(ctx, next) }()
	var recovery <-chan time.Time
	for currentAnswer != nil || nextAnswer != nil || recovery != nil {
		select {
		case a := <-currentAnswer:
			if a != noAnswer {
				next.client.Close()
				return nil, true
			}
			currentAnswer = nil
		case a := <-nextAnswer:
			nextAnswer = nil
			if a == served {
				recovery = time.After(recoveryWait)
			} else {
				next.client.Close()
			}
		case <-recovery:
			if cr.stillServes(conn) {
				next.client.Close()
				return nil, true
			}
			return next, true
		}
	}
	return nil, false
}

// answer is the result of asking a member whether it serves requests.
type answer int

const (
	// noAnswer means that the member doesn't serve requests, or not in time.
	noAnswer answer = iota
	// served means that the member serves requests.
	served
	// disconnected means that the connection to the member was lost. gRPC then makes a new
	// one by itself.
	disconnected
)

// ask sends a read that needs the leader to the member that conn leads to. It doesn't use
// the etcd client's own methods, because they hide a lost connection by retrying.
func (cr *connResetter) ask(ctx context.Context, conn *etcdConn) answer {
	kv := etcdserverpb.NewKVClient(conn.client.ActiveConnection())
	_, err := kv.Range(ctx, &etcdserverpb.RangeRequest{Key: []byte(cr.checkKey)})
	err = rpctypes.Error(err)
	switch etcdErr, fromMember := errors.AsType[rpctypes.EtcdError](err); {
	case errors.Is(err, rpctypes.ErrLeaderChanged):
		// The member has a new leader.
		return served
	case rpctypes.ErrorDesc(err) == rpctypes.ErrorDesc(rpctypes.ErrGRPCNotSupportedForLearner):
		// A learner never serves such reads.
		return noAnswer
	case fromMember && etcdErr.Code() == codes.Unavailable:
		return noAnswer
	case status.Code(err) == codes.Unavailable:
		return disconnected
	case status.Code(err) == codes.DeadlineExceeded, status.Code(err) == codes.Canceled:
		return noAnswer
	}
	// With any other error, such as for a lack of permission, the member still works. It
	// confirms the read with its leader first.
	return served
}

// reconnect makes the client use next instead of the current connection, except for the
// calls in flight that movesOnReconnect doesn't select. The caller must hold cr.mu.
func (cr *connResetter) reconnect(next *etcdConn, method string, err error) {
	if cr.closed.Err() != nil {
		next.client.Close()
		return
	}
	log.Warn("Reconnected to etcd because the previous member was not serving requests",
		slog.Any("endpoints", next.client.Endpoints()),
		slog.String("method", method),
		slog.Any("error", err))

	previous := cr.current
	cr.current = next
	previous.replace()
	ctx, cancel := context.WithTimeout(cr.closed, maxWriteWait)
	context.AfterFunc(ctx, func() {
		cancel()
		previous.client.Close()
	})
}
