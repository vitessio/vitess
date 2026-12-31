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
	"strings"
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

// Factory is the consul topo.Factory implementation.
type Factory struct{}

// HasGlobalReadOnlyCell is part of the topo.Factory interface.
func (f Factory) HasGlobalReadOnlyCell(serverAddr, root string) bool {
	return false
}

// Create is part of the topo.Factory interface.
func (f Factory) Create(cell, serverAddr, root string) (topo.Conn, error) {
	return NewServer(serverAddr, root)
}

// Server is the implementation of topo.Server for etcd.
type Server struct {
	// cli is the v3 client.
	cli *clientv3.Client

	// root is the root path for this client.
	root string

	running chan struct{}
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

// checkClosed returns topo.ConnectionClosed if the server has been closed.
// Watches that were running when Close ran end with the same error. It is
// deliberately not topo.Interrupted: srvtopo reads Interrupted as the
// caller's own cancellation and stops watching, whereas a watch that lost
// its connection should be started again on the connection that replaces
// it, which is what srvtopo does for any other error.
func (s *Server) checkClosed(nodePath string) error {
	if s.cli == nil {
		return topo.NewError(topo.ConnectionClosed, nodePath)
	}
	return nil
}

// Close implements topo.Server.Close.
// It will nil out the global and cells fields, so any attempt to
// re-use this server will panic.
func (s *Server) Close() {
	close(s.running)
	s.cli.Close()
	s.cli = nil
}

// newTLSConfig returns the etcd client's TLS config, or nil for none. endpoint
// is the client's first endpoint, whose scheme decides whether it uses TLS.
func newTLSConfig(endpoint, certPath, keyPath, caPath string) (*tls.Config, error) {
	var tlscfg *tls.Config
	// If TLS is enabled, attach TLS config info.
	if certPath != "" && keyPath != "" {
		var (
			cert *tls.Certificate
			cp   *x509.CertPool
			err  error
		)

		cert, err = tlsutil.NewCert(certPath, keyPath, nil)
		if err != nil {
			return nil, err
		}

		if caPath != "" {
			cp, err = tlsutil.NewCertPool([]string{caPath})
			if err != nil {
				return nil, err
			}
		}

		tlscfg = &tls.Config{
			MinVersion:         tls.VersionTLS13,
			RootCAs:            cp,
			InsecureSkipVerify: false,
		}
		if cert != nil {
			tlscfg.Certificates = []tls.Certificate{*cert}
		}
	}
	// Without a config, the etcd client still uses TLS for an https:// or
	// unixs:// first endpoint, at gRPC's TLS 1.2 minimum. A config makes it use
	// TLS for a bare host:port endpoint too, so give one only to those schemes.
	if tlscfg == nil && requiresTLS(endpoint) {
		tlscfg = &tls.Config{MinVersion: tls.VersionTLS13}
	}
	return tlscfg, nil
}

// requiresTLS reports whether the etcd client uses TLS for endpoint even
// without a TLS config.
func requiresTLS(endpoint string) bool {
	endpoint = strings.ToLower(endpoint)
	return strings.HasPrefix(endpoint, "https://") || strings.HasPrefix(endpoint, "unixs:")
}

// NewServerWithOpts creates a new server with the provided TLS options
func NewServerWithOpts(serverAddr, root, certPath, keyPath, caPath string) (*Server, error) {
	// TODO: Rename this to NewServer and change NewServer to a name that signifies it uses the process-wide TLS settings.
	config := clientv3.Config{
		Endpoints:   strings.Split(serverAddr, ","),
		DialTimeout: 5 * time.Second,
	}

	tlscfg, err := newTLSConfig(config.Endpoints[0], certPath, keyPath, caPath)
	if err != nil {
		return nil, err
	}

	config.TLS = tlscfg
	config.DialOptions = newConnResetter().dialOptions(config.Endpoints)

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
