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

/*
Package etcd2topo implements topo.Server with etcd as the backend.

We expect the following behavior from the etcd client library:

  - Get and Delete return ErrorCodeKeyNotFound if the node doesn't exist.
  - Create returns ErrorCodeNodeExist if the node already exists.
  - Intermediate directories are always created automatically if necessary.
  - Set returns ErrorCodeKeyNotFound if the node doesn't exist already.
  - It returns ErrorCodeTestFailed if the provided version index doesn't match.

We follow these conventions within this package:

  - Call convertError(err) on any errors returned from the etcd client library.
    Functions defined in this package can be assumed to have already converted
    errors as necessary.
*/
package etcd2topo

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/spf13/pflag"
	"go.etcd.io/etcd/client/pkg/v3/tlsutil"

	clientv3 "go.etcd.io/etcd/client/v3"

	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/utils"
	"vitess.io/vitess/go/vt/vterrors"
)

var (
	clientCertPath string
	clientKeyPath  string
	serverCaPath   string
)

// Factory is the etcd2 topo.Factory implementation.
type Factory struct {
	// customProfile indicates this factory was built from an explicit peer
	// credential profile and must not fall back to process-wide local TLS flags.
	customProfile bool

	// username overrides etcd basic auth username when non-empty.
	username string

	// password overrides etcd basic auth password when non-empty.
	password string

	// certPath overrides the process-wide client TLS cert path when non-empty.
	certPath string

	// keyPath overrides the process-wide client TLS key path when non-empty.
	keyPath string

	// caPath overrides the process-wide server CA cert path when non-empty.
	caPath string
}

// WithCredentialProfile returns a Factory configured with process-local auth
// credentials and optional mTLS paths for an external etcd cluster.
func (f Factory) WithCredentialProfile(profile topo.TopoCredentialProfile) topo.Factory {
	return Factory{
		customProfile: true,
		username:      profile.Username,
		password:      profile.Password,
		certPath:      profile.CertPath,
		keyPath:       profile.KeyPath,
		caPath:        profile.CaPath,
	}
}

// HasGlobalReadOnlyCell is part of the topo.Factory interface.
func (f Factory) HasGlobalReadOnlyCell(serverAddr, root string) bool {
	return false
}

// Create is part of the topo.Factory interface.
func (f Factory) Create(cell, serverAddr, root string) (topo.Conn, error) {
	if f.customProfile {
		return newServerWithAuthOpts(serverAddr, root, f.certPath, f.keyPath, f.caPath, f.username, f.password)
	}
	if f.username == "" && f.password == "" && f.certPath == "" && f.keyPath == "" && f.caPath == "" {
		return NewServer(serverAddr, root)
	}
	cert := clientCertPath
	if f.certPath != "" {
		cert = f.certPath
	}
	key := clientKeyPath
	if f.keyPath != "" {
		key = f.keyPath
	}
	ca := serverCaPath
	if f.caPath != "" {
		ca = f.caPath
	}
	return newServerWithAuthOpts(serverAddr, root, cert, key, ca, f.username, f.password)
}

// Server is the implementation of topo.Server for etcd.
type Server struct {
	// cli is the v3 client.
	cli *clientv3.Client

	// root is the root path for this client.
	root string

	running chan struct{}

	// closeOnce ensures Close is idempotent and goroutine-safe.
	closeOnce sync.Once

	// closed marks the server closed without nilling cli under concurrent RPCs.
	closed atomic.Bool
}

func init() {
	for _, cmd := range topo.FlagBinaries {
		servenv.OnParseFor(cmd, registerEtcd2TopoFlags)
	}
	topo.RegisterFactory("etcd2", Factory{})
}

func registerEtcd2TopoFlags(fs *pflag.FlagSet) {
	utils.SetFlagStringVar(fs, &clientCertPath, "topo-etcd-tls-cert", clientCertPath, "path to the client cert to use to connect to the etcd topo server, requires topo-etcd-tls-key, enables TLS")
	utils.SetFlagStringVar(fs, &clientKeyPath, "topo-etcd-tls-key", clientKeyPath, "path to the client key to use to connect to the etcd topo server, enables TLS")
	utils.SetFlagStringVar(fs, &serverCaPath, "topo-etcd-tls-ca", serverCaPath, "path to the ca to use to validate the server cert when connecting to the etcd topo server")
}

// checkClosed returns context.Canceled if the server has been closed.
// This mimics the pattern used for context cancellation which gets converted
// to topo.Interrupted by convertError().
func (s *Server) checkClosed() error {
	if s.closed.Load() || s.cli == nil {
		return context.Canceled
	}
	return nil
}

// Close implements topo.Server.Close.
// It marks the server closed and closes the etcd client without nilling s.cli
// so concurrent in-flight RPCs fail cleanly instead of racing on a nil pointer.
func (s *Server) Close() {
	s.closeOnce.Do(func() {
		s.closed.Store(true)
		close(s.running)
		if s.cli != nil {
			s.cli.Close()
		}
	})
}

func newTLSConfig(certPath, keyPath, caPath string) (*tls.Config, error) {
	if (certPath != "") != (keyPath != "") {
		return nil, errors.New("both client TLS cert and key paths must be set together")
	}
	if certPath == "" && keyPath == "" && caPath == "" {
		return nil, nil
	}

	var (
		cert *tls.Certificate
		cp   *x509.CertPool
		err  error
	)
	if certPath != "" && keyPath != "" {
		cert, err = tlsutil.NewCert(certPath, keyPath, nil)
		if err != nil {
			return nil, err
		}
	}
	if caPath != "" {
		cp, err = tlsutil.NewCertPool([]string{caPath})
		if err != nil {
			return nil, err
		}
	}

	tlscfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		RootCAs:            cp,
		InsecureSkipVerify: false,
	}
	if cert != nil {
		tlscfg.Certificates = []tls.Certificate{*cert}
	}
	return tlscfg, nil
}

// NewServerWithOpts creates a new server with the provided TLS options
func NewServerWithOpts(serverAddr, root, certPath, keyPath, caPath string) (*Server, error) {
	return newServerWithAuthOpts(serverAddr, root, certPath, keyPath, caPath, "", "")
}

func newServerWithAuthOpts(serverAddr, root, certPath, keyPath, caPath, username, password string) (*Server, error) {
	// TODO: Rename this to NewServer and change NewServer to a name that signifies it uses the process-wide TLS settings.
	config := clientv3.Config{
		Endpoints:   strings.Split(serverAddr, ","),
		DialTimeout: 5 * time.Second,
		Username:    username,
		Password:    password,
	}

	tlscfg, err := newTLSConfig(certPath, keyPath, caPath)
	if err != nil {
		return nil, err
	}

	config.TLS = tlscfg

	cli, err := clientv3.New(config)
	if err != nil {
		return nil, err
	}

	// The client connects lazily, so verify with a bounded RPC that an etcd
	// endpoint is actually reachable. This way a misconfigured or unreachable
	// server address fails topo.OpenServer at startup, rather than surfacing
	// as timeouts on later topo operations. The probe reads a key under the
	// topo root, an operation permitted even when etcd authentication scopes
	// the identity to just that prefix, and is serializable so any reachable
	// member can answer it without a quorum.
	ctx, cancel := context.WithTimeout(context.Background(), config.DialTimeout)
	defer cancel()
	if _, err := cli.Get(ctx, root+"/", clientv3.WithSerializable()); err != nil {
		cli.Close()
		return nil, vterrors.Wrapf(err, "unable to connect to etcd at %v", serverAddr)
	}

	return &Server{
		cli:     cli,
		root:    root,
		running: make(chan struct{}),
	}, nil
}

// NewServer returns a new etcdtopo.Server.
func NewServer(serverAddr, root string) (*Server, error) {
	// TODO: Rename this to a name to signifies this function uses the process-wide TLS settings.

	return NewServerWithOpts(serverAddr, root, clientCertPath, clientKeyPath, serverCaPath)
}
