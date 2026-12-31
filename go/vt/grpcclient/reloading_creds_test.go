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
	"errors"
	"net"
	"os"
	"path"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	"vitess.io/vitess/go/vt/tlstest"
	"vitess.io/vitess/go/vt/vttls"
)

// TestSecureCredentialsReload checks that a gRPC connection that
// reconnects after the client's TLS files were reloaded presents, and
// verifies the server against, what the files hold then, rather than
// what they held when it was dialed.
func TestSecureCredentialsReload(t *testing.T) {
	t.Cleanup(vttls.ResetCachedFilesForTest)
	// Two unrelated CAs, each with a server and a client certificate,
	// under the same names, as a CA rotation issues them.
	oldRoot, newRoot, live := t.TempDir(), t.TempDir(), t.TempDir()
	for _, root := range []string{oldRoot, newRoot} {
		tlstest.CreateCA(root)
		tlstest.CreateSignedCert(root, tlstest.CA, "01", "server", "server.example.com")
		tlstest.CreateSignedCert(root, tlstest.CA, "02", "client", "client.example.com")
		tlstest.CreateCRL(root, tlstest.CA)
	}
	crl := path.Join(live, "ca-crl.pem")
	install := func(root string) {
		for _, name := range []string{"client-cert.pem", "client-key.pem", "ca-cert.pem", "ca-crl.pem"} {
			b, err := os.ReadFile(path.Join(root, name))
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(path.Join(live, name), b, 0o600))
		}
	}
	// serve serves gRPC health checks on addr with the server
	// certificate of root, to clients with a certificate root issued.
	serve := func(root, addr string) *grpc.Server {
		config, err := vttls.ServerConfig(path.Join(root, "server-cert.pem"), path.Join(root, "server-key.pem"), path.Join(root, "ca-cert.pem"), "", "")
		require.NoError(t, err)
		server := grpc.NewServer(grpc.Creds(credentials.NewTLS(config)))
		healthpb.RegisterHealthServer(server, health.NewServer())
		ln, err := net.Listen("tcp", addr)
		require.NoError(t, err)
		go server.Serve(ln)
		t.Cleanup(server.Stop)
		return server
	}

	install(oldRoot)
	creds, err := secureCredentials(path.Join(live, "client-cert.pem"), path.Join(live, "client-key.pem"), path.Join(live, "ca-cert.pem"), crl, "server.example.com")
	require.NoError(t, err)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close())
	oldServer := serve(oldRoot, addr)

	dial := func() *grpc.ClientConn {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(creds))
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close() })
		return conn
	}
	check := func(conn *grpc.ClientConn) error {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
		return err
	}
	reload := func() {
		_, err := vttls.ReloadCachedFiles()
		if err != nil {
			require.NotContains(t, err.Error(), live)
		}
	}
	conn := dial()
	var checkErr error
	assert.Eventually(t, func() bool {
		checkErr = check(conn)
		return checkErr == nil
	}, 30*time.Second, 50*time.Millisecond, "the connection must reach the server")
	require.NoError(t, checkErr)

	// The rotation replaces the client's files, which are reloaded,
	// and the server, which drops the connection.
	install(newRoot)
	reload()
	oldServer.Stop()
	newServer := serve(newRoot, addr)

	assert.Eventually(t, func() bool {
		checkErr = check(conn)
		return checkErr == nil
	}, 30*time.Second, 50*time.Millisecond, "the connection must reconnect with the reloaded files")
	require.NoError(t, checkErr)

	// The CRL is then replaced by one that revokes the server, and
	// reloaded, and the connection reconnects.
	tlstest.RevokeCertAndRegenerateCRL(newRoot, tlstest.CA, "server")
	install(newRoot)
	reload()
	newServer.Stop()
	newServer = serve(newRoot, addr)
	requireRevoked := func(conn *grpc.ClientConn, msg string) {
		t.Helper()
		var checkErr error
		assert.Eventually(t, func() bool {
			checkErr = check(conn)
			return checkErr != nil && strings.Contains(checkErr.Error(), "Certificate revoked: CommonName=server.example.com")
		}, 30*time.Second, 50*time.Millisecond, msg)
		require.ErrorContains(t, checkErr, "Certificate revoked: CommonName=server.example.com")
	}
	requireRevoked(conn, "the reconnect must hold the reloaded CRL against the server, not the one loaded before it")

	// A CRL file that then breaks, as one truncated by the run that
	// writes it, fails the reload, and the credentials keep the CRL
	// they were built with, while a new client config fails.
	require.NoError(t, os.WriteFile(crl, nil, 0o600))
	_, err = vttls.ReloadCachedFiles()
	require.ErrorContains(t, err, crl)
	_, err = vttls.ClientConfig(vttls.VerifyIdentity, path.Join(live, "client-cert.pem"), path.Join(live, "client-key.pem"), path.Join(live, "ca-cert.pem"), crl, "server.example.com")
	require.Error(t, err, "a client must not be built from a CRL file that cannot be used")
	newServer.Stop()
	serve(newRoot, addr)
	requireRevoked(conn, "the credentials must keep holding the CRL they were built with against the server")
}

// TestSecureCredentialsKeepTheLastCRLOfATrustedCA checks that credentials
// whose CRL file is replaced by another CA's, halfway through a rotation to
// that CA that has not replaced the key yet, keep holding the CRL of the CA
// they still trust against the server. The reload makes no client files out
// of the certificate that is not the key's own, so the credentials keep the
// old CA, and the new CA's CRL says nothing about it: without the old CA's
// last CRL, a connection that reconnects in the middle of the rotation would
// accept a server that the CRL in force revokes.
func TestSecureCredentialsKeepTheLastCRLOfATrustedCA(t *testing.T) {
	// Only a process that reloads its TLS files keeps the last CRL of an issuer.
	vttls.SetFilesReloadedForTest(t, true)
	t.Cleanup(vttls.ResetCachedFilesForTest)
	// Two unrelated CAs, each with a server and a client certificate,
	// under the same names, as a CA rotation issues them. The old CA's CRL
	// revokes the server.
	oldRoot, newRoot, live := t.TempDir(), t.TempDir(), t.TempDir()
	for _, root := range []string{oldRoot, newRoot} {
		tlstest.CreateCA(root)
		tlstest.CreateSignedCert(root, tlstest.CA, "01", "server", "server.example.com")
		tlstest.CreateSignedCert(root, tlstest.CA, "02", "client", "client.example.com")
		tlstest.CreateCRL(root, tlstest.CA)
	}
	tlstest.RevokeCertAndRegenerateCRL(oldRoot, tlstest.CA, "server")
	crl := path.Join(live, "ca-crl.pem")
	install := func(root string, names ...string) {
		for _, name := range names {
			b, err := os.ReadFile(path.Join(root, name))
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(path.Join(live, name), b, 0o600))
		}
	}
	install(oldRoot, "client-cert.pem", "client-key.pem", "ca-cert.pem", "ca-crl.pem")

	config, err := vttls.ServerConfig(path.Join(oldRoot, "server-cert.pem"), path.Join(oldRoot, "server-key.pem"), path.Join(oldRoot, "ca-cert.pem"), "", "")
	require.NoError(t, err)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(config)))
	healthpb.RegisterHealthServer(server, health.NewServer())
	go server.Serve(ln)
	t.Cleanup(server.Stop)

	newCreds := func() credentials.TransportCredentials {
		creds, err := secureCredentials(path.Join(live, "client-cert.pem"), path.Join(live, "client-key.pem"), path.Join(live, "ca-cert.pem"), crl, "server.example.com")
		require.NoError(t, err)
		return creds
	}
	requireRevoked := func(creds credentials.TransportCredentials, msg string) {
		t.Helper()
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(creds))
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close() })
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		_, err = healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{}, grpc.WaitForReady(false))
		require.ErrorContains(t, err, "Certificate revoked: CommonName=server.example.com", msg)
	}
	creds := newCreds()
	requireRevoked(creds, "the CRL in force must revoke the server for this test to be meaningful")

	// The rotation copies the new CA's certificate, CA and CRL, but not the
	// key yet: the reload keeps the old client files, and reports the CRL
	// file, which holds no CRL of the CA still trusted.
	install(newRoot, "client-cert.pem", "ca-cert.pem", "ca-crl.pem")
	_, err = vttls.ReloadCachedFiles()
	require.ErrorContains(t, err, crl, "a CRL file that holds no CRL of a CA still trusted must be reported")

	requireRevoked(creds, "credentials rebuilt halfway through a rotation must keep the last CRL of the CA they still trust")
	requireRevoked(newCreds(), "a new client must keep the last CRL of the CA it still trusts too")
}

// TestSecureCredentialsKeepTheLastCRLThatOnlyAReloadRead checks that the last
// CRL of a CA still trusted is the last one that a reload read, not only the
// last one that a config was built from. A gRPC connection builds its config
// on its next handshake, which can come long after the reloads: credentials
// that a reload gave a newer CRL of their CA, and that then reconnect halfway
// through a rotation to another CA, must keep holding that newer CRL against
// the server, not the one they were dialed with.
func TestSecureCredentialsKeepTheLastCRLThatOnlyAReloadRead(t *testing.T) {
	// Only a process that reloads its TLS files keeps the last CRL of an issuer.
	vttls.SetFilesReloadedForTest(t, true)
	t.Cleanup(vttls.ResetCachedFilesForTest)
	// Two unrelated CAs, each with a server and a client certificate,
	// under the same names, as a CA rotation issues them. Neither CRL
	// revokes anything yet.
	oldRoot, newRoot, live := t.TempDir(), t.TempDir(), t.TempDir()
	for _, root := range []string{oldRoot, newRoot} {
		tlstest.CreateCA(root)
		tlstest.CreateSignedCert(root, tlstest.CA, "01", "server", "server.example.com")
		tlstest.CreateSignedCert(root, tlstest.CA, "02", "client", "client.example.com")
		tlstest.CreateCRL(root, tlstest.CA)
	}
	crl := path.Join(live, "ca-crl.pem")
	install := func(root string, names ...string) {
		for _, name := range names {
			b, err := os.ReadFile(path.Join(root, name))
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(path.Join(live, name), b, 0o600))
		}
	}
	install(oldRoot, "client-cert.pem", "client-key.pem", "ca-cert.pem", "ca-crl.pem")

	config, err := vttls.ServerConfig(path.Join(oldRoot, "server-cert.pem"), path.Join(oldRoot, "server-key.pem"), path.Join(oldRoot, "ca-cert.pem"), "", "")
	require.NoError(t, err)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(config)))
	healthpb.RegisterHealthServer(server, health.NewServer())
	go server.Serve(ln)
	t.Cleanup(server.Stop)

	check := func(creds credentials.TransportCredentials) error {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(creds))
		require.NoError(t, err)
		defer conn.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		_, err = healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{}, grpc.WaitForReady(false))
		return err
	}
	creds, err := secureCredentials(path.Join(live, "client-cert.pem"), path.Join(live, "client-key.pem"), path.Join(live, "ca-cert.pem"), crl, "server.example.com")
	require.NoError(t, err)
	require.NoError(t, check(creds), "the server must be accepted before a CRL revokes it for this test to be meaningful")

	// A newer CRL of the CA revokes the server, and a reload reads it. No
	// connection is made after it, so no config is built from it.
	tlstest.RevokeCertAndRegenerateCRL(oldRoot, tlstest.CA, "server")
	install(oldRoot, "ca-crl.pem")
	_, err = vttls.ReloadCachedFiles()
	require.NoError(t, err)

	// The rotation copies the new CA's certificate, CA and CRL, but not the
	// key yet: the next reload keeps the old client files, and the CRL file
	// holds no CRL of the CA still trusted.
	install(newRoot, "client-cert.pem", "ca-cert.pem", "ca-crl.pem")
	_, err = vttls.ReloadCachedFiles()
	require.ErrorContains(t, err, crl, "a CRL file that holds no CRL of a CA still trusted must be reported")

	require.ErrorContains(t, check(creds), "Certificate revoked: CommonName=server.example.com",
		"credentials rebuilt after two reloads must keep the CRL the first reload read, not the one they were built with")
}

// TestSecureCredentialsUseWhatTheLastReloadLoadedWhileTheyCannotBeBuilt checks
// that credentials that cannot be built again after a reload, because the CRL
// file cannot be used by then, as when a failed download empties it, use the
// files and CRLs that the last reload loaded together, not the config they
// last built, which for a connection that stays healthy is the one it was
// dialed with. New credentials fail meanwhile, as they should.
func TestSecureCredentialsUseWhatTheLastReloadLoadedWhileTheyCannotBeBuilt(t *testing.T) {
	// Only a process that reloads its TLS files has reloads to fall back to.
	vttls.SetFilesReloadedForTest(t, true)
	// Two unrelated CAs, each with a server and a client certificate, under
	// the same names, as a CA rotation issues them, and a server of each.
	roots := func(t *testing.T) (oldRoot, newRoot string) {
		oldRoot, newRoot = t.TempDir(), t.TempDir()
		for _, root := range []string{oldRoot, newRoot} {
			tlstest.CreateCA(root)
			tlstest.CreateSignedCert(root, tlstest.CA, "01", "server", "server.example.com")
			tlstest.CreateSignedCert(root, tlstest.CA, "02", "client", "client.example.com")
			tlstest.CreateCRL(root, tlstest.CA)
		}
		return oldRoot, newRoot
	}
	serve := func(t *testing.T, root string) string {
		config, err := vttls.ServerConfig(path.Join(root, "server-cert.pem"), path.Join(root, "server-key.pem"), "", "", "")
		require.NoError(t, err)
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		server := grpc.NewServer(grpc.Creds(credentials.NewTLS(config)))
		healthpb.RegisterHealthServer(server, health.NewServer())
		go server.Serve(ln)
		t.Cleanup(server.Stop)
		return ln.Addr().String()
	}
	check := func(addr string, creds credentials.TransportCredentials) error {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(creds))
		require.NoError(t, err)
		defer conn.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		_, err = healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{}, grpc.WaitForReady(false))
		return err
	}
	// install copies the named files of root to live, or empties the CRL file
	// when root is empty.
	install := func(t *testing.T, live, root string, names ...string) {
		for _, name := range names {
			var b []byte
			if root != "" {
				var err error
				b, err = os.ReadFile(path.Join(root, name))
				require.NoError(t, err)
			}
			require.NoError(t, os.WriteFile(path.Join(live, name), b, 0o600))
		}
	}
	newCreds := func(live string) (credentials.TransportCredentials, error) {
		return secureCredentials(path.Join(live, "client-cert.pem"), path.Join(live, "client-key.pem"), path.Join(live, "ca-cert.pem"), path.Join(live, "ca-crl.pem"), "server.example.com")
	}

	t.Run("a reload that read a CRL revoking the server", func(t *testing.T) {
		t.Cleanup(vttls.ResetCachedFilesForTest)
		oldRoot, _ := roots(t)
		live := t.TempDir()
		install(t, live, oldRoot, "client-cert.pem", "client-key.pem", "ca-cert.pem", "ca-crl.pem")
		addr := serve(t, oldRoot)
		creds, err := newCreds(live)
		require.NoError(t, err)
		require.NoError(t, check(addr, creds), "the server must be accepted before the CRL revokes it for this test to be meaningful")

		tlstest.RevokeCertAndRegenerateCRL(oldRoot, tlstest.CA, "server")
		install(t, live, oldRoot, "ca-crl.pem")
		_, err = vttls.ReloadCachedFiles()
		require.NoError(t, err)
		install(t, live, "", "ca-crl.pem")

		require.ErrorContains(t, check(addr, creds), "Certificate revoked: CommonName=server.example.com",
			"credentials that cannot be built after the reload must hold the CRL that the reload read, not the one they were dialed with")
		_, err = newCreds(live)
		require.Error(t, err, "new credentials must fail while the CRL file cannot be used")
	})

	t.Run("a reload that removed the server's CA", func(t *testing.T) {
		t.Cleanup(vttls.ResetCachedFilesForTest)
		oldRoot, newRoot := roots(t)
		live := t.TempDir()
		install(t, live, oldRoot, "client-cert.pem", "client-key.pem", "ca-cert.pem", "ca-crl.pem")
		addr := serve(t, oldRoot)
		creds, err := newCreds(live)
		require.NoError(t, err)
		require.NoError(t, check(addr, creds), "the server must be accepted before its CA is removed for this test to be meaningful")

		install(t, live, newRoot, "ca-cert.pem", "ca-crl.pem")
		_, err = vttls.ReloadCachedFiles()
		require.NoError(t, err)
		install(t, live, "", "ca-crl.pem")

		require.ErrorContains(t, check(addr, creds), "certificate signed by unknown authority",
			"credentials that cannot be built after the reload must trust the CA file that the reload read, not the one they were dialed with")
	})

	t.Run("a reload that added a CA whose CRL it could not read", func(t *testing.T) {
		t.Cleanup(vttls.ResetCachedFilesForTest)
		oldRoot, newRoot := roots(t)
		live := t.TempDir()
		install(t, live, oldRoot, "client-cert.pem", "client-key.pem", "ca-cert.pem", "ca-crl.pem")
		addr := serve(t, newRoot)
		creds, err := newCreds(live)
		require.NoError(t, err)

		// The CA file gains the new CA, and the CRL file is empty: the reload
		// caches the new CA file, but loads no CRL with it.
		oldCA, err := os.ReadFile(path.Join(oldRoot, "ca-cert.pem"))
		require.NoError(t, err)
		newCA, err := os.ReadFile(path.Join(newRoot, "ca-cert.pem"))
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(path.Join(live, "ca-cert.pem"), append(oldCA, newCA...), 0o600))
		install(t, live, "", "ca-crl.pem")
		_, err = vttls.ReloadCachedFiles()
		require.ErrorContains(t, err, path.Join(live, "ca-crl.pem"))

		require.ErrorContains(t, check(addr, creds), "certificate signed by unknown authority",
			"credentials that cannot be built must not trust a CA that no CRL was loaded with")
	})
}

// TestSecureCredentialsRebuildOnceACutOffCRLFileIsPutBack checks that
// credentials built again after a reload that took a new key pair but refused
// the CRL file, cut off mid-write, try again on their next handshake, rather
// than count the reload as done with the old key pair and the CRLs it was
// loaded with: the CRL file may be put back as it was, which no reload counts
// as a change, and they would present the old certificate until the files
// change again.
func TestSecureCredentialsRebuildOnceACutOffCRLFileIsPutBack(t *testing.T) {
	vttls.SetFilesReloadedForTest(t, true)
	vttls.ResetCachedFilesForTest()
	t.Cleanup(vttls.ResetCachedFilesForTest)
	// The server requires a client certificate of certs' client CA, which the
	// client presents only once it reloads its key pair.
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	other := tlstest.CreateClientServerCertPairs(t.TempDir())
	config, err := vttls.ServerConfig(certs.ServerCert, certs.ServerKey, certs.ClientCA, "", "")
	require.NoError(t, err)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(config)))
	healthpb.RegisterHealthServer(server, health.NewServer())
	go server.Serve(ln)
	t.Cleanup(server.Stop)
	check := func(creds credentials.TransportCredentials) error {
		conn, err := grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(creds))
		require.NoError(t, err)
		defer conn.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		_, err = healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{}, grpc.WaitForReady(false))
		return err
	}
	live := t.TempDir()
	cert, key, ca, crl := path.Join(live, "cert.pem"), path.Join(live, "key.pem"), path.Join(live, "ca.pem"), path.Join(live, "crl.pem")
	install := func(dst, src string) {
		b, err := os.ReadFile(src)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(dst, b, 0o600))
	}
	install(cert, other.ClientCert)
	install(key, other.ClientKey)
	install(ca, certs.ServerCA)
	install(crl, certs.ServerCRL)
	creds, err := secureCredentials(cert, key, ca, crl, certs.ServerName)
	require.NoError(t, err)
	require.Error(t, check(creds), "the server must refuse the old certificate for this test to be meaningful")

	// The key pair is replaced, and the reload finds the CRL file cut off.
	install(cert, certs.ClientCert)
	install(key, certs.ClientKey)
	whole, err := os.ReadFile(certs.ServerCRL)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(crl, whole[:len(whole)/2], 0o600))
	_, err = vttls.ReloadCachedFiles()
	require.ErrorContains(t, err, crl)
	require.Error(t, check(creds), "while the CRL file is cut off, the credentials keep the key pair its CRLs were loaded with")

	// The CRL file is put back as it was: no reload counts a change.
	require.NoError(t, os.WriteFile(crl, whole, 0o600))
	generation := vttls.CachedFilesGeneration()
	_, err = vttls.ReloadCachedFiles()
	if err != nil {
		require.NotContains(t, err.Error(), live)
	}
	require.Equal(t, generation, vttls.CachedFilesGeneration(), "a CRL file put back as it was must not count as a change for this test to be meaningful")
	require.NoError(t, check(creds), "credentials must present the new certificate once the CRL file is whole again")
}

// noFallback is the fallback of credentials for which no reload loaded
// anything to fall back to.
func noFallback(uint64) (*tls.Config, error) {
	return nil, errors.New("nothing was loaded to fall back to")
}

// TestReloadingCredsRetriesFailedBuild checks that credentials that
// fail to be built again after a reload, for instance while a file is
// being replaced, are built again on a later handshake once they can
// be, without another reload.
func TestReloadingCredsRetriesFailedBuild(t *testing.T) {
	t.Cleanup(vttls.ResetCachedFilesForTest)
	var fail atomic.Bool
	build := func() (*tls.Config, error) {
		if fail.Load() {
			return nil, errors.New("the files are being replaced")
		}
		return &tls.Config{}, nil
	}
	creds, err := newReloadingCreds(build, build, noFallback)
	require.NoError(t, err)
	initial := creds.current()

	// Reloading a changed file moves the generation on.
	oldCerts := tlstest.CreateClientServerCertPairs(t.TempDir())
	newCerts := tlstest.CreateClientServerCertPairs(t.TempDir())
	ca := path.Join(t.TempDir(), "ca.pem")
	for _, certs := range []tlstest.ClientServerKeyPairs{oldCerts, newCerts} {
		b, err := os.ReadFile(certs.ServerCA)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(ca, b, 0o600))
		if certs == oldCerts {
			_, err = vttls.ClientConfig(vttls.VerifyIdentity, "", "", ca, "", "")
			require.NoError(t, err)
		}
	}
	generation := vttls.CachedFilesGeneration()
	_, err = vttls.ReloadCachedFiles()
	if err != nil {
		require.NotContains(t, err.Error(), ca)
	}
	require.NotEqual(t, generation, vttls.CachedFilesGeneration())

	fail.Store(true)
	require.Same(t, initial, creds.current(), "credentials that cannot be built must keep the previous ones")
	fail.Store(false)
	require.NotSame(t, initial, creds.current(), "credentials that failed to be built must be built again once they can")
}

// TestReloadingCredsBuildsAgainAfterAReloadDuringABuild checks that
// credentials built while a reload of the files went by, which may hold
// what the files held before it, are built again on the next handshake:
// they are held to the generation read before the build, not after it.
func TestReloadingCredsBuildsAgainAfterAReloadDuringABuild(t *testing.T) {
	t.Cleanup(vttls.ResetCachedFilesForTest)
	// A CA file that a client config loaded, and that changes before
	// every reload, so that each reload moves the generation on.
	cas := []string{
		tlstest.CreateClientServerCertPairs(t.TempDir()).ServerCA,
		tlstest.CreateClientServerCertPairs(t.TempDir()).ServerCA,
	}
	ca := path.Join(t.TempDir(), "ca.pem")
	var rotations int
	rotate := func() {
		b, err := os.ReadFile(cas[rotations%len(cas)])
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(ca, b, 0o600))
		rotations++
	}
	rotate()
	_, err := vttls.ClientConfig(vttls.VerifyIdentity, "", "", ca, "", "")
	require.NoError(t, err)
	reload := func() {
		rotate()
		generation := vttls.CachedFilesGeneration()
		if _, err := vttls.ReloadCachedFiles(); err != nil {
			require.NotContains(t, err.Error(), ca)
		}
		require.NotEqual(t, generation, vttls.CachedFilesGeneration(), "the reload must move the generation on for this test to be meaningful")
	}

	var (
		builds            int
		reloadDuringBuild bool
	)
	build := func() (*tls.Config, error) {
		builds++
		if reloadDuringBuild {
			reloadDuringBuild = false
			reload()
		}
		return &tls.Config{}, nil
	}

	// A reload goes by while the credentials are first built.
	reloadDuringBuild = true
	creds, err := newReloadingCreds(build, build, noFallback)
	require.NoError(t, err)
	require.Equal(t, 1, builds)
	creds.current()
	require.Equal(t, 2, builds, "credentials first built during a reload must be built again")
	creds.current()
	require.Equal(t, 2, builds, "credentials built since the last reload must be kept")

	// A second reload goes by while they are built again after a first.
	reload()
	reloadDuringBuild = true
	creds.current()
	require.Equal(t, 3, builds)
	creds.current()
	require.Equal(t, 4, builds, "credentials built again during a reload must be built once more")
	creds.current()
	require.Equal(t, 4, builds, "credentials built since the last reload must be kept")
}
