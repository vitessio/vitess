//go:build !windows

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
	"net"
	"os"
	"path"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	"vitess.io/vitess/go/vt/tlstest"
	"vitess.io/vitess/go/vt/vttls"
)

// TestSecureCredentialsDoNotWaitOnANamedPipeCRLWhenRebuilt checks that
// credentials built from a CRL file that is a named pipe, which their first
// build reads as Vitess did before reloads, do not wait on the pipe when a
// reload, even of another client's files, has them built again on a
// handshake: they keep the config they have, since a named pipe cannot be
// reloaded, rather than hold every handshake, Info and Clone of theirs until
// another writer comes.
func TestSecureCredentialsDoNotWaitOnANamedPipeCRLWhenRebuilt(t *testing.T) {
	vttls.SetFilesReloadedForTest(t, true)
	vttls.ResetCachedFilesForTest()
	t.Cleanup(vttls.ResetCachedFilesForTest)
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	other := tlstest.CreateClientServerCertPairs(t.TempDir())
	live := t.TempDir()
	ca, crl := path.Join(live, "ca.pem"), path.Join(live, "crl.pem")
	copyTestFile(t, ca, certs.ServerCA)
	contents, err := os.ReadFile(certs.ServerCRL)
	require.NoError(t, err)
	written := servePipeOnce(t, crl, contents)
	creds, err := secureCredentials("", "", ca, crl, certs.ServerName)
	require.NoError(t, err, "the first build must take what the named pipe gives")
	require.NoError(t, <-written)
	reloading := creds.(*reloadingCreds)
	initial := reloading.current()

	// Another client's CA file changes, and a reload counts it.
	otherCA := path.Join(live, "other-ca.pem")
	copyTestFile(t, otherCA, other.ServerCA)
	_, err = vttls.ClientConfig(vttls.VerifyIdentity, "", "", otherCA, "", "")
	require.NoError(t, err)
	copyTestFile(t, otherCA, certs.ServerCA)
	generation := vttls.CachedFilesGeneration()
	_, err = vttls.ReloadCachedFiles()
	require.ErrorContains(t, err, crl, "a reload must report the CRL file that it cannot reload")
	require.NotEqual(t, generation, vttls.CachedFilesGeneration())

	rebuilt := make(chan credentials.TransportCredentials, 1)
	go func() { rebuilt <- reloading.current() }()
	select {
	case got := <-rebuilt:
		require.Same(t, initial, got, "credentials built from a CRL file that cannot be reloaded must keep the config they have")
	case <-time.After(30 * time.Second):
		t.Error("credentials built again after a reload must not wait on a CRL file that is a named pipe")
		for {
			// Opening the pipe to write without waiting succeeds once a reader
			// waits on it, and closing it ends that reader's read.
			if w, err := os.OpenFile(crl, os.O_WRONLY|syscall.O_NONBLOCK, 0); err == nil {
				w.Close()
			}
			select {
			case <-rebuilt:
				return
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
}

// TestSecureCredentialsKeepTheCRLsANamedPipeGaveOverOlderOnes checks that
// credentials whose first build read a CRL file that has become a named pipe
// since a load stored its CRLs, while it was a regular file, keep the CRLs
// the pipe gave when a reload of another client's files has them built
// again, which fails on the pipe, rather than fall back to the older CRLs,
// and accept a server that only the pipe's CRL revokes.
func TestSecureCredentialsKeepTheCRLsANamedPipeGaveOverOlderOnes(t *testing.T) {
	vttls.SetFilesReloadedForTest(t, true)
	vttls.ResetCachedFilesForTest()
	t.Cleanup(vttls.ResetCachedFilesForTest)
	root := t.TempDir()
	tlstest.CreateCA(root)
	tlstest.CreateSignedCert(root, tlstest.CA, "01", "server", "server.example.com")
	tlstest.CreateCRL(root, tlstest.CA)
	older, err := os.ReadFile(path.Join(root, "ca-crl.pem"))
	require.NoError(t, err)
	tlstest.RevokeCertAndRegenerateCRL(root, tlstest.CA, "server")
	newer, err := os.ReadFile(path.Join(root, "ca-crl.pem"))
	require.NoError(t, err)

	config, err := vttls.ServerConfig(path.Join(root, "server-cert.pem"), path.Join(root, "server-key.pem"), "", "", "")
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

	// A config is built while the CRL file is a regular file that revokes
	// nothing, which stores its CRLs.
	live := t.TempDir()
	ca, crl := path.Join(live, "ca.pem"), path.Join(live, "crl.pem")
	copyTestFile(t, ca, path.Join(root, "ca-cert.pem"))
	require.NoError(t, os.WriteFile(crl, older, 0o600))
	_, err = vttls.ClientConfig(vttls.VerifyIdentity, "", "", ca, crl, "server.example.com")
	require.NoError(t, err)

	// The CRL file becomes a named pipe that gives a CRL revoking the server.
	require.NoError(t, os.Remove(crl))
	written := servePipeOnce(t, crl, newer)
	creds, err := secureCredentials("", "", ca, crl, "server.example.com")
	require.NoError(t, err)
	require.NoError(t, <-written)
	require.ErrorContains(t, check(creds), "Certificate revoked: CommonName=server.example.com",
		"credentials built from the named pipe must check the CRL it gave for this test to be meaningful")

	// Another client's CA file changes, and a reload counts it.
	other := tlstest.CreateClientServerCertPairs(t.TempDir())
	otherCA := path.Join(live, "other-ca.pem")
	copyTestFile(t, otherCA, other.ServerCA)
	_, err = vttls.ClientConfig(vttls.VerifyIdentity, "", "", otherCA, "", "")
	require.NoError(t, err)
	copyTestFile(t, otherCA, path.Join(root, "ca-cert.pem"))
	generation := vttls.CachedFilesGeneration()
	_, err = vttls.ReloadCachedFiles()
	require.ErrorContains(t, err, crl, "a reload must report the CRL file that it cannot reload")
	require.NotEqual(t, generation, vttls.CachedFilesGeneration())

	require.ErrorContains(t, check(creds), "Certificate revoked: CommonName=server.example.com",
		"credentials built again after a reload must keep the CRL that the named pipe gave, not fall back to the older one stored before")
}

// servePipeOnce makes a named pipe at name, and writes contents to the first
// reader of it; the error of the write is sent on the channel returned.
func servePipeOnce(t *testing.T, name string, contents []byte) <-chan error {
	t.Helper()
	require.NoError(t, syscall.Mkfifo(name, 0o600))
	written := make(chan error, 1)
	go func() {
		w, err := os.OpenFile(name, os.O_WRONLY, 0)
		if err != nil {
			written <- err
			return
		}
		_, err = w.Write(contents)
		if closeErr := w.Close(); err == nil {
			err = closeErr
		}
		written <- err
	}()
	return written
}

func copyTestFile(t *testing.T, dst, src string) {
	t.Helper()
	b, err := os.ReadFile(src)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(dst, b, 0o600))
}
