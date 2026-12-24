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

package zk2topo

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/spf13/pflag"
	"github.com/z-division/go-zookeeper/zk"
	"golang.org/x/sync/semaphore"

	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/utils"
	"vitess.io/vitess/go/vt/vterrors"

	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

const (
	// maxAttempts is how many times we retry queries.  At 2 for
	// now, so if a query fails because the session expired, we
	// just try to reconnect once and go on.
	maxAttempts = 2

	// PermDirectory are default permissions for a node.
	PermDirectory = zk.PermAdmin | zk.PermCreate | zk.PermDelete | zk.PermRead | zk.PermWrite

	// PermFile allows a zk node to emulate file behavior by
	// disallowing child nodes.
	PermFile = zk.PermAdmin | zk.PermRead | zk.PermWrite
)

var (
	maxConcurrency = 64
	baseTimeout    = 30 * time.Second

	certPath, keyPath, caPath, authFile string

	zkLockAcquisition = stats.NewGaugeDuration(
		"ZkLockAcquisition",
		"Time to acquire a zookeeper lock")
	zkConnAcquisitionRetry = stats.NewCounter(
		"ZkConnAcquisitionRetry",
		"Number of retries to acquire a zookeeper connection")
	zkConnState = stats.NewCountersWithSingleLabel(
		"ZkConnState",
		"Number of times the zookeeper connection has entered each state", "state")
)

func init() {
	servenv.RegisterFlagsForTopoBinaries(RegisterFlags)
}

// RegisterFlags registers the --topo-zk-* flags on fs. The binaries listed in
// servenv.RegisterFlagsForTopoBinaries get them from init when they parse
// their flags with servenv; any other binary that can open a zk2 topo
// in-process, such as vtctldclient with --server internal, must call it so
// that it can authenticate and create restricted znodes.
func RegisterFlags(fs *pflag.FlagSet) {
	utils.SetFlagIntVar(fs, &maxConcurrency, "topo-zk-max-concurrency", maxConcurrency, "maximum number of pending requests to send to a Zookeeper server.")
	utils.SetFlagDurationVar(fs, &baseTimeout, "topo-zk-base-timeout", baseTimeout, "zk base timeout (see zk.Connect)")
	utils.SetFlagStringVar(fs, &certPath, "topo-zk-tls-cert", certPath, "the cert to use to connect to the zk topo server, requires topo-zk-tls-key, enables TLS")
	utils.SetFlagStringVar(fs, &keyPath, "topo-zk-tls-key", keyPath, "the key to use to connect to the zk topo server, enables TLS")
	utils.SetFlagStringVar(fs, &caPath, "topo-zk-tls-ca", caPath, "the server ca to use to validate servers when connecting to the zk topo server")
	utils.SetFlagStringVar(fs, &authFile, "topo-zk-auth-file", authFile, "auth to use when connecting to the zk topo server, file contents should be <scheme>:<auth>, e.g., digest:user:pass. When set, znodes created by Vitess are accessible only to the authenticated identity; when unset, they are created with a world:anyone ACL")
}

// ACL returns the ACL list to use for znodes that Vitess creates with the
// given permissions.
//
// When --topo-zk-auth-file is set, the ACL uses the ZooKeeper "auth" scheme,
// which the server expands to the identities the session authenticated with,
// so only those identities can access the znode. Without an auth file, the
// znode is open to every client (world:anyone), as it always has been.
func ACL(perms int32) []zk.ACL {
	if authFile != "" {
		return zk.AuthACL(perms)
	}
	return zk.WorldACL(perms)
}

// AuthFile returns the value of --topo-zk-auth-file, or "" if it is not set.
// A process that starts another one on the same topology, such as vttestserver
// starting vtcombo, passes it on, so that both authenticate as the same
// identity and can use the znodes that the other creates.
func AuthFile() string {
	return authFile
}

// TLSCert returns the value of --topo-zk-tls-cert, or "" if it is not set.
// A process that starts another one on the same topology passes the TLS flags
// on too, so that the other dials ZooKeeper the same way, and never sends a
// credential over a connection that the first would have encrypted.
func TLSCert() string {
	return certPath
}

// TLSKey returns the value of --topo-zk-tls-key, or "" if it is not set. See
// TLSCert.
func TLSKey() string {
	return keyPath
}

// TLSCA returns the value of --topo-zk-tls-ca, or "" if it is not set. See
// TLSCert.
func TLSCA() string {
	return caPath
}

// Time returns a time.Time from a ZK int64 milliseconds since Epoch time.
func Time(i int64) time.Time {
	return time.Unix(i/1000, i%1000*1000000)
}

// ZkConn is a wrapper class on top of a zk.Conn.
// It will do a few things for us:
//   - add the context parameter. However, we do not enforce its deadlines
//     necessarily.
//   - enforce a max concurrency of access to Zookeeper. We just don't
//     want to make too many calls concurrently, to not take too many resources.
//   - retry some calls to Zookeeper. If we were disconnected from the
//     server, we want to try connecting again before failing.
type ZkConn struct {
	// addr is set at construction time, and immutable.
	addr string

	// sem protects concurrent calls to Zookeeper.
	sem *semaphore.Weighted

	// mu protects the following fields.
	mu   sync.Mutex
	conn *zk.Conn
}

// Connect to the Zookeeper servers specified in addr
// addr can be a comma separated list of servers and each server can be a DNS entry with multiple values.
// Connects to the endpoints in a randomized order to avoid hot spots.
func Connect(addr string) *ZkConn {
	return &ZkConn{
		addr: addr,
		sem:  semaphore.NewWeighted(int64(maxConcurrency)),
	}
}

// Get is part of the Conn interface.
func (c *ZkConn) Get(ctx context.Context, path string) (data []byte, stat *zk.Stat, err error) {
	err = c.withRetry(ctx, func(conn *zk.Conn) error {
		data, stat, err = conn.Get(path)
		return err
	})
	return
}

// GetW is part of the Conn interface.
func (c *ZkConn) GetW(ctx context.Context, path string) (data []byte, stat *zk.Stat, watch <-chan zk.Event, err error) {
	err = c.withRetry(ctx, func(conn *zk.Conn) error {
		data, stat, watch, err = conn.GetW(path)
		return err
	})
	return
}

// Children is part of the Conn interface.
func (c *ZkConn) Children(ctx context.Context, path string) (children []string, stat *zk.Stat, err error) {
	err = c.withRetry(ctx, func(conn *zk.Conn) error {
		children, stat, err = conn.Children(path)
		return err
	})
	return
}

// ChildrenW is part of the Conn interface.
func (c *ZkConn) ChildrenW(ctx context.Context, path string) (children []string, stat *zk.Stat, watch <-chan zk.Event, err error) {
	err = c.withRetry(ctx, func(conn *zk.Conn) error {
		children, stat, watch, err = conn.ChildrenW(path)
		return err
	})
	return
}

// Exists is part of the Conn interface.
func (c *ZkConn) Exists(ctx context.Context, path string) (exists bool, stat *zk.Stat, err error) {
	err = c.withRetry(ctx, func(conn *zk.Conn) error {
		exists, stat, err = conn.Exists(path)
		return err
	})
	return
}

// ExistsW is part of the Conn interface.
func (c *ZkConn) ExistsW(ctx context.Context, path string) (exists bool, stat *zk.Stat, watch <-chan zk.Event, err error) {
	err = c.withRetry(ctx, func(conn *zk.Conn) error {
		exists, stat, watch, err = conn.ExistsW(path)
		return err
	})
	return
}

// Create is part of the Conn interface.
func (c *ZkConn) Create(ctx context.Context, path string, value []byte, flags int32, aclv []zk.ACL) (pathCreated string, err error) {
	err = c.withRetry(ctx, func(conn *zk.Conn) error {
		pathCreated, err = conn.Create(path, value, flags, aclv)
		return err
	})
	return
}

// Set is part of the Conn interface.
func (c *ZkConn) Set(ctx context.Context, path string, value []byte, version int32) (stat *zk.Stat, err error) {
	err = c.withRetry(ctx, func(conn *zk.Conn) error {
		stat, err = conn.Set(path, value, version)
		return err
	})
	return
}

// Delete is part of the Conn interface.
func (c *ZkConn) Delete(ctx context.Context, path string, version int32) error {
	return c.withRetry(ctx, func(conn *zk.Conn) error {
		return conn.Delete(path, version)
	})
}

// GetACL is part of the Conn interface.
func (c *ZkConn) GetACL(ctx context.Context, path string) (aclv []zk.ACL, stat *zk.Stat, err error) {
	err = c.withRetry(ctx, func(conn *zk.Conn) error {
		aclv, stat, err = conn.GetACL(path)
		return err
	})
	return
}

// SetACL is part of the Conn interface.
func (c *ZkConn) SetACL(ctx context.Context, path string, aclv []zk.ACL, version int32) error {
	return c.withRetry(ctx, func(conn *zk.Conn) error {
		_, err := conn.SetACL(path, aclv, version)
		return err
	})
}

// AddAuth is part of the Conn interface.
func (c *ZkConn) AddAuth(ctx context.Context, scheme string, auth []byte) error {
	return c.withRetry(ctx, func(conn *zk.Conn) error {
		err := conn.AddAuth(scheme, auth)
		return err
	})
}

// Close is part of the Conn interface.
func (c *ZkConn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn != nil {
		c.conn.Close()
	}
	return nil
}

// withRetry encapsulates the retry logic and concurrent access to
// Zookeeper.
//
// Some errors are not handled gracefully by the Zookeeper client. This is
// sort of odd, but in general it doesn't affect the kind of code you
// need to have a truly reliable client.
//
// However, it can manifest itself as an annoying transient error that
// is likely avoidable when trying simple operations like Get.
// To that end, we retry when possible to minimize annoyance at
// higher levels.
//
// https://issues.apache.org/jira/browse/ZOOKEEPER-22
func (c *ZkConn) withRetry(ctx context.Context, action func(conn *zk.Conn) error) (err error) {
	// Handle concurrent access to a Zookeeper server here.
	start := time.Now()
	err = c.sem.Acquire(ctx, 1)
	if err != nil {
		return err
	}
	duration := time.Since(start)
	zkLockAcquisition.Set(duration)
	defer c.sem.Release(1)

	for i := range maxAttempts {
		if i > 0 {
			zkConnAcquisitionRetry.Add(1)
			// Add a bit of backoff time before retrying:
			// 1 second base + up to 5 seconds.
			time.Sleep(1*time.Second + time.Duration(rand.Int64N(5e9)))
		}

		// Get the current connection, or connect.
		var conn *zk.Conn
		conn, err = c.getConn(ctx)
		if err != nil {
			// An unusable auth file fails every attempt until the host
			// fixes it, so return its error without waiting to retry.
			if vterrors.Code(err) == vtrpcpb.Code_FAILED_PRECONDITION {
				return
			}
			// We can't connect, try again.
			continue
		}

		// Execute the action.
		err = action(conn)
		if err != zk.ErrConnectionClosed {
			// It worked, or it failed for another reason
			// than connection related.
			return
		}

		// We got an error, because the connection was closed.
		// Let's clear up our errored connection and try again.
		c.mu.Lock()
		if c.conn == conn {
			c.conn = nil
		}
		c.mu.Unlock()
		log.Info("zk conn: got ErrConnectionClosed: closing", slog.String("zk_address", c.addr))
		conn.Close()
	}
	return
}

// getConn returns the connection in a thread safe way. It will try to connect
// if not connected yet.
func (c *ZkConn) getConn(ctx context.Context) (*zk.Conn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.conn == nil {
		// Read the auth file before dialing, so that a missing or
		// malformed file fails without opening a session.
		scheme, auth, err := readAuthFile()
		if err != nil {
			return nil, err
		}
		conn, events, err := dialZk(ctx, c.addr)
		if err != nil {
			return nil, err
		}
		go c.handleSessionEvents(conn, events)
		// If an auth file is configured, never use a session that
		// could not authenticate.
		if err := maybeAddAuth(conn, scheme, auth); err != nil {
			conn.Close()
			return nil, err
		}
		c.conn = conn
	}
	return c.conn, nil
}

// readAuthFile reads and parses the `--topo-zk-auth-file` flag contents. It
// returns an empty scheme and auth if the flag was not specified.
//
// Trailing CR and LF characters are not part of the credential, so a file
// saved with CRLF line endings gives the same identity as
// `addauth <scheme> <auth>` in zkCli.sh. A digest credential must be
// <user>:<password> with both parts set. Its identity is the user and a hash
// of the whole credential, so without a password, anyone who knows the user
// could authenticate as that identity; an empty user is malformed too.
//
// Its errors are FAILED_PRECONDITION: the file belongs to the host, not to
// any request, and it must be fixed before a retry can succeed, so withRetry
// returns them without retrying.
func readAuthFile() (scheme string, auth []byte, err error) {
	if authFile == "" {
		return "", nil, nil
	}
	authInfoBytes, err := os.ReadFile(authFile)
	if err != nil {
		log.Error("failed to read topo-zk-auth-file", slog.Any("error", err))
		return "", nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"failed to read topo-zk-auth-file: %v", err)
	}
	authInfo := strings.TrimRight(string(authInfoBytes), "\r\n")
	authInfoParts := strings.SplitN(authInfo, ":", 2)
	if len(authInfoParts) != 2 {
		log.Error("failed to parse topo-zk-auth-file contents, expected format <scheme>:<auth>", slog.String("path", authFile))
		return "", nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"failed to parse topo-zk-auth-file %s contents, expected format <scheme>:<auth>",
			authFile)
	}
	if authInfoParts[0] == "digest" {
		// Without a colon, Cut returns the whole credential as the user and
		// an empty password.
		user, password, _ := strings.Cut(authInfoParts[1], ":")
		if user == "" || password == "" {
			log.Error("failed to parse topo-zk-auth-file contents, expected format digest:<user>:<password> with a non-empty user and password",
				slog.String("path", authFile))
			return "", nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
				"failed to parse topo-zk-auth-file %s contents, expected format digest:<user>:<password> with a non-empty user and password",
				authFile)
		}
	}
	return authInfoParts[0], []byte(authInfoParts[1]), nil
}

// maybeAddAuth calls AddAuth on conn with the credential that readAuthFile
// returned, if the `--topo-zk-auth-file` flag was specified. It returns an
// error if AddAuth fails, so that the caller does not continue with an
// unauthenticated session.
func maybeAddAuth(conn *zk.Conn, scheme string, auth []byte) error {
	if authFile == "" {
		return nil
	}
	if err := conn.AddAuth(scheme, auth); err != nil {
		log.Error("failed to add auth from topo-zk-auth-file", slog.Any("error", err))
		return vterrors.Wrapf(err, "failed to add auth from topo-zk-auth-file")
	}
	return nil
}

// handleSessionEvents is processing events from the session channel.
// When it detects that the connection is not working any more, it
// clears out the connection record.
func (c *ZkConn) handleSessionEvents(conn *zk.Conn, session <-chan zk.Event) {
	for event := range session {
		zkConnState.Add(event.State.String(), 1)
		switch event.State {
		case zk.StateDisconnected, zk.StateExpired, zk.StateConnecting:
			c.mu.Lock()
			if c.conn == conn {
				// The ZkConn still references this
				// connection, let's nil it.
				c.conn = nil
			}
			c.mu.Unlock()
			conn.Close()
			log.Info("zk conn: session ended", slog.String("zk_address", c.addr), slog.String("zk_event", fmt.Sprint(event)))
			return
		}
		log.Info("zk conn: session event", slog.String("zk_address", c.addr), slog.String("zk_event", fmt.Sprint(event)))
	}
}

// dialZk dials the server, and waits until connection.
func dialZk(ctx context.Context, addr string) (*zk.Conn, <-chan zk.Event, error) {
	servers := strings.Split(addr, ",")
	dialer := zk.WithDialer(net.DialTimeout)
	ctx, cancel := context.WithTimeout(ctx, baseTimeout)
	defer cancel()
	// If TLS is enabled use a TLS enabled dialer option
	if certPath != "" && keyPath != "" {
		if strings.Contains(addr, ",") {
			log.Error("This TLS zk code requires that the all the zk servers validate to a single server name.")
			os.Exit(1)
		}

		serverName, _, _ := strings.Cut(addr, ":")

		log.Info("Using TLS ZK, connecting", slog.String("zk_address", addr), slog.String("server_name", serverName))
		cert, err := tls.LoadX509KeyPair(certPath, keyPath)
		if err != nil {
			log.Error("Unable to load cert and key", slog.String("cert_path", certPath), slog.String("key_path", keyPath), slog.Any("error", err))
			os.Exit(1)
		}

		clientCACert, err := os.ReadFile(caPath)
		if err != nil {
			log.Error("Unable to open ca cert", slog.String("ca_path", caPath), slog.Any("error", err))
			os.Exit(1)
		}

		clientCertPool := x509.NewCertPool()
		clientCertPool.AppendCertsFromPEM(clientCACert)

		tlsConfig := &tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{cert},
			RootCAs:      clientCertPool,
			ServerName:   serverName,
		}

		dialer = zk.WithDialer(func(network, address string, timeout time.Duration) (net.Conn, error) {
			d := net.Dialer{Timeout: timeout}

			return tls.DialWithDialer(&d, network, address, tlsConfig)
		})
	}
	// Make sure we re-resolve the DNS name every time we reconnect to a server
	// In environments where DNS changes such as Kubernetes we can't cache the IP address
	hostProvider := zk.WithHostProvider(&zk.SimpleDNSHostProvider{})

	// zk.Connect automatically shuffles the servers
	zconn, session, err := zk.Connect(servers, baseTimeout, dialer, hostProvider)
	if err != nil {
		return nil, nil, err
	}

	// Wait for connection, skipping transition states.
	for {
		select {
		case <-ctx.Done():
			zconn.Close()
			return nil, nil, ctx.Err()
		case event := <-session:
			switch event.State {
			case zk.StateConnected:
				// success
				return zconn, session, nil

			case zk.StateAuthFailed:
				// fast fail this one
				zconn.Close()
				return nil, nil, errors.New("zk connect failed: StateAuthFailed")
			}
		}
	}
}
