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

package grpcclient

import (
	"context"
	"crypto/tls"
	"log/slog"
	"net"
	"sync"

	"google.golang.org/grpc/credentials"

	"vitess.io/vitess/go/vt/log"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttls"
)

// reloadingCreds are TLS transport credentials that build their config
// again once vttls reloaded the files it was built from (see
// vttls.ReloadCachedFiles). A gRPC connection keeps its credentials
// for its lifetime and reconnects with them, so it would otherwise
// present, and verify against, the files it was dialed with forever.
type reloadingCreds struct {
	// rebuild builds the config again after a reload, from what the files
	// hold then. Unlike the build the credentials were made with, it does not
	// wait on a CRL file that is not a regular file, such as a named pipe: it
	// runs on a handshake, holding mu, which no context can interrupt, and
	// would block every handshake, Info and Clone of the credentials while it
	// waits. It fails on such a file, and on a CRL file cut off mid-write,
	// see vttls.ReloadedClientConfig.
	rebuild func() (*tls.Config, error)
	// fallback builds the config from what the last reload loaded, without
	// reading the files, for when rebuild fails, and fails unless that was
	// loaded after the vttls.ClientCRLLoads it is given; see current.
	fallback func(after uint64) (*tls.Config, error)

	mu sync.Mutex
	// generation is the vttls.CachedFilesGeneration creds was built
	// at, and failedGeneration the last one creds failed to be built
	// again at, which was logged.
	generation, failedGeneration uint64
	// loaded is the vttls.ClientCRLLoads read before creds was built.
	loaded uint64
	creds  credentials.TransportCredentials
}

// newReloadingCreds returns the credentials of the config that build builds,
// which may wait on a CRL file that is a named pipe, as the credentials of a
// connection dialed before reloads did. A first build that fails fails them,
// as new connections fail while the files cannot be used. rebuild builds them
// again after a reload, and fallback when rebuild fails.
func newReloadingCreds(build, rebuild func() (*tls.Config, error), fallback func(after uint64) (*tls.Config, error)) (*reloadingCreds, error) {
	generation := vttls.CachedFilesGeneration()
	loaded := vttls.ClientCRLLoads()
	config, err := build()
	if err != nil {
		return nil, err
	}
	return &reloadingCreds{rebuild: rebuild, fallback: fallback, generation: generation, loaded: loaded, creds: credentials.NewTLS(config)}, nil
}

// current returns the credentials built from what the files hold now.
// When they cannot be built, for instance while the CRL file is being
// replaced, they are built from what the last reload loaded, with
// fallback, and building them from the files is tried again on the next
// handshake: nothing may reload the files again once the file is back as
// it was. The credentials built before are not kept instead: for a
// connection that stays healthy, they can be the ones it was dialed with,
// and miss every reload since, such as one that read a CRL revoking the
// server, or removed the server's CA. They stay in use only when fallback
// fails too, as it does when nothing was loaded after they were built: they
// are then no older than what was loaded last, and newer when they were built
// from a CRL file that is a named pipe, which the first build reads as it is,
// and whose CRLs no load stores.
func (c *reloadingCreds) current() credentials.TransportCredentials {
	generation := vttls.CachedFilesGeneration()
	c.mu.Lock()
	defer c.mu.Unlock()
	if generation != c.generation {
		loaded := vttls.ClientCRLLoads()
		config, err := c.rebuild()
		if err != nil {
			fallback, fallbackErr := c.fallback(c.loaded)
			if fallbackErr == nil {
				c.creds = credentials.NewTLS(fallback)
				c.loaded = loaded
			}
			if c.failedGeneration != generation {
				c.failedGeneration = generation
				if fallbackErr == nil {
					log.Error("Cannot build the gRPC client's TLS config from the reloaded files; its connections use the files and CRLs that the last reload loaded together, and building it is tried again on their next handshake", slog.Any("error", err))
				} else {
					log.Error("Cannot build the gRPC client's TLS config from the reloaded files; its connections keep using the previous one, and building it is tried again on their next handshake", slog.Any("error", err), slog.Any("fallback_error", fallbackErr))
				}
			}
		} else {
			c.creds = credentials.NewTLS(config)
			c.generation = generation
			c.loaded = loaded
		}
	}
	return c.creds
}

func (c *reloadingCreds) ClientHandshake(ctx context.Context, authority string, rawConn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	return c.current().ClientHandshake(ctx, authority, rawConn)
}

func (c *reloadingCreds) ServerHandshake(rawConn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	return c.current().ServerHandshake(rawConn)
}

// Info returns the protocol info of the credentials in use. It does
// not rebuild them: the server name and security level it reports are
// fixed by the paths and mode the credentials were built with, which
// no reload changes, and a metadata call must not cost the disk reads
// and signature checks that a rebuild does.
func (c *reloadingCreds) Info() credentials.ProtocolInfo {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.creds.Info()
}

func (c *reloadingCreds) Clone() credentials.TransportCredentials {
	c.mu.Lock()
	defer c.mu.Unlock()
	return &reloadingCreds{rebuild: c.rebuild, fallback: c.fallback, generation: c.generation, loaded: c.loaded, creds: c.creds.Clone()}
}

// OverrideServerName is deprecated in gRPC, and not supported: the
// server name is set with the name the credentials are built with.
func (c *reloadingCreds) OverrideServerName(string) error {
	return vterrors.New(vtrpcpb.Code_UNIMPLEMENTED, "OverrideServerName is not supported")
}
