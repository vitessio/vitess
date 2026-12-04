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
Package consultopo implements topo.Server with consul as the backend.
*/
package consultopo

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/consul/api/v2"
	"github.com/spf13/pflag"

	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/utils"
	"vitess.io/vitess/go/vt/vterrors"
)

var (
	consulAuthClientStaticFile string
	// serfHealth is the default check from consul
	consulLockSessionChecks = "serfHealth"
	consulLockSessionTTL    string
	consulLockDelay         = 15 * time.Second
)

func init() {
	servenv.RegisterFlagsForTopoBinaries(registerServerFlags)
}

func registerServerFlags(fs *pflag.FlagSet) {
	utils.SetFlagStringVar(fs, &consulAuthClientStaticFile, "consul-auth-static-file", consulAuthClientStaticFile, "JSON File to read the topos/tokens from.")
	utils.SetFlagStringVar(fs, &consulLockSessionChecks, "topo-consul-lock-session-checks", consulLockSessionChecks, "List of checks for consul session.")
	utils.SetFlagStringVar(fs, &consulLockSessionTTL, "topo-consul-lock-session-ttl", consulLockSessionTTL, "TTL for consul session.")
	utils.SetFlagDurationVar(fs, &consulLockDelay, "topo-consul-lock-delay", consulLockDelay, "LockDelay for consul session.")
}

// ClientAuthCred credential to use for consul clusters
type ClientAuthCred struct {
	// ACLToken when provided, the client will use this token when making requests to the Consul server.
	ACLToken string `json:"acl_token,omitempty"`
}

// Factory is the consul topo.Factory implementation.
type Factory struct{}

// HasGlobalReadOnlyCell is part of the topo.Factory interface.
func (f Factory) HasGlobalReadOnlyCell(serverAddr, root string) bool {
	return false
}

// Create is part of the topo.Factory interface.
func (f Factory) Create(cell, serverAddr, root string) (topo.Conn, error) {
	return NewServer(cell, serverAddr, root)
}

func getClientCreds() (creds map[string]*ClientAuthCred, err error) {
	creds = make(map[string]*ClientAuthCred)

	if consulAuthClientStaticFile == "" {
		// Not configured, nothing to do.
		log.Info("Consul client auth is not set up. consul-auth-static-file was not provided")
		return nil, nil
	}

	data, err := os.ReadFile(consulAuthClientStaticFile)
	if err != nil {
		err = vterrors.Wrapf(err, "Failed to read consul-auth-static-file file")
		return creds, err
	}

	if err := json.Unmarshal(data, &creds); err != nil {
		err = vterrors.Wrapf(err, "Error parsing consul-auth-static-file")
		return creds, err
	}
	if len(creds) == 0 {
		err = vterrors.New(vtrpc.Code_FAILED_PRECONDITION, "Found no credentials in consul_auth_static_file")
		return creds, err
	}
	return creds, nil
}

// Server is the implementation of topo.Server for consul.
type Server struct {
	// client is the consul api client.
	client *api.Client
	kv     *api.KV

	// root is the root path for this client.
	root string

	// mu protects the following fields.
	mu sync.Mutex
	// locks is a map of *lockInstance structures.
	// The key is the filepath of the Lock file.
	locks map[string]*lockInstance

	lockChecks []string
	lockTTL    string // This is the default used for all non-named locks
	lockDelay  time.Duration

	// closed is closed by Close. Watches end on it, and the KV methods
	// refuse new work once it is closed.
	closed    chan struct{}
	closeOnce sync.Once
}

// lockInstance keeps track of one lock held by this client.
type lockInstance struct {
	// lock has the api.Lock structure.
	lock *api.Lock

	// done is closed when the lock is release by this process.
	done chan struct{}
}

// NewServer returns a new consultopo.Server.
func NewServer(cell, serverAddr, root string) (*Server, error) {
	creds, err := getClientCreds()
	if err != nil {
		return nil, err
	}
	cfg := api.DefaultConfig()
	cfg.Address = serverAddr
	if creds != nil {
		if creds[cell] != nil {
			cfg.Token = creds[cell].ACLToken
		} else {
			log.Warn("Client auth not configured for cell", slog.String("cell", cell))
		}
	}

	client, err := api.NewClient(cfg)
	if err != nil {
		return nil, err
	}

	return &Server{
		client:     client,
		kv:         client.KV(),
		root:       root,
		locks:      make(map[string]*lockInstance),
		lockChecks: parseConsulLockSessionChecks(consulLockSessionChecks),
		lockTTL:    consulLockSessionTTL,
		lockDelay:  consulLockDelay,
		closed:     make(chan struct{}),
	}, nil
}

func parseConsulLockSessionChecks(s string) []string {
	var res []string
	if len(s) == 0 {
		return res
	}
	return strings.Split(consulLockSessionChecks, ",")
}

// Close implements topo.Server.Close.
//
// It ends the watches started on this server: their long polls are
// cancelled and each one sends topo.ConnectionClosed before closing its
// channel. Calls made after Close return topo.ConnectionClosed. The consul
// client itself stays in place, so a watch that is between two polls when
// Close runs does not dereference a nil client.
func (s *Server) Close() {
	if s.closed != nil {
		s.closeOnce.Do(func() { close(s.closed) })
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.locks = nil
}

// checkClosed returns topo.ConnectionClosed once Close has been called.
// Watches that were running when Close ran end with the same error. It is
// deliberately not topo.Interrupted: srvtopo reads Interrupted as the
// caller's own cancellation and stops watching, whereas a watch that lost
// its connection should be started again on the connection that replaces
// it, which is what srvtopo does for any other error.
func (s *Server) checkClosed(nodePath string) error {
	select {
	case <-s.closed:
		return topo.NewError(topo.ConnectionClosed, nodePath)
	default:
		return nil
	}
}

// watchEndError picks the error a watch ends with when a poll under pollCtx
// failed with err: the caller's own cancellation or timeout if there was
// one, topo.ConnectionClosed if the server was closed under the poll, and
// the converted poll error otherwise.
func (s *Server) watchEndError(ctx, pollCtx context.Context, err error, nodePath string) error {
	if ctx.Err() == nil {
		if closeErr := s.checkClosed(nodePath); closeErr != nil {
			return closeErr
		}
	}
	return convertError(pollCtx, err, nodePath)
}

func init() {
	topo.RegisterFactory("consul", Factory{})
}
