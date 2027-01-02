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

// Package reload checks that a running vtgate process reloads the TLS
// files of its gRPC and MySQL servers from disk, on SIGHUP with
// --tls-reload-on-sighup and with --tls-reload-interval alone, without
// dropping established connections, and that without either flag a
// SIGHUP leaves them as they were loaded, but for the MySQL server's
// CRL.
package reload

import (
	"bytes"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/peer"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/test/endtoend/cluster"
	"vitess.io/vitess/go/vt/tlstest"
	"vitess.io/vitess/go/vt/vttls"
)

const (
	keyspaceName = "ks"
	cell         = "zone1"
	// reloadTimeout bounds how long a reload may take to show.
	reloadTimeout = 30 * time.Second
	// vtgateAddress is the address that vtgate listens on. The test
	// dials it rather than localhost, which may resolve to [::1] as
	// well: a gRPC client that fails on both reports the refused [::1]
	// connection rather than the TLS alert that vtgate sent.
	vtgateAddress = "127.0.0.1"
)

var (
	clusterInstance *cluster.LocalProcessCluster
	// oldCerts and newCerts are unrelated sets of certificates, which
	// the test installs in turn at the paths of liveFiles.
	oldCerts, newCerts tlstest.ClientServerKeyPairs
	liveFiles          struct{ cert, key, ca, crl string }
)

func TestMain(m *testing.M) {
	flag.Parse()

	exitCode := func() int {
		clusterInstance = cluster.NewCluster(cell, "localhost")
		defer clusterInstance.Teardown()

		if err := clusterInstance.StartTopo(); err != nil {
			fmt.Fprintf(os.Stderr, "cannot start topo: %v\n", err)
			return 1
		}
		if err := clusterInstance.StartUnshardedKeyspace(cluster.Keyspace{Name: keyspaceName}, 0, false, clusterInstance.Cell); err != nil {
			fmt.Fprintf(os.Stderr, "cannot start keyspace: %v\n", err)
			return 1
		}

		certs := path.Join(clusterInstance.TmpDirectory, "certs")
		for _, dir := range []string{"old", "new", "live"} {
			if err := os.MkdirAll(path.Join(certs, dir), 0o700); err != nil {
				fmt.Fprintf(os.Stderr, "cannot create cert directory: %v\n", err)
				return 1
			}
		}
		oldCerts = tlstest.CreateClientServerCertPairs(path.Join(certs, "old"))
		newCerts = tlstest.CreateClientServerCertPairs(path.Join(certs, "new"))
		live := path.Join(certs, "live")
		liveFiles.cert, liveFiles.key, liveFiles.ca, liveFiles.crl = path.Join(live, "cert.pem"), path.Join(live, "key.pem"), path.Join(live, "ca.pem"), path.Join(live, "crl.pem")
		if err := installCerts(oldCerts); err != nil {
			fmt.Fprintf(os.Stderr, "cannot install certs: %v\n", err)
			return 1
		}

		clusterInstance.VtGateExtraArgs = append(clusterInstance.VtGateExtraArgs,
			"--grpc-cert", liveFiles.cert,
			"--grpc-key", liveFiles.key,
			"--grpc-ca", liveFiles.ca,
			"--grpc-crl", liveFiles.crl,
			"--mysql-server-ssl-cert", liveFiles.cert,
			"--mysql-server-ssl-key", liveFiles.key,
			"--mysql-server-ssl-ca", liveFiles.ca,
			"--mysql-server-ssl-crl", liveFiles.crl,
		)
		if err := clusterInstance.StartVtgate(); err != nil {
			fmt.Fprintf(os.Stderr, "cannot start vtgate: %v\n", err)
			return 1
		}
		return m.Run()
	}()
	os.Exit(exitCode)
}

// installCerts copies the server side of certs to liveFiles, replacing
// each file by an atomic rename, so that a reload racing the rotation
// reads a file that a rotation wrote, never one it is writing.
func installCerts(certs tlstest.ClientServerKeyPairs) error {
	live := path.Dir(liveFiles.cert)
	stage := path.Join(live, "staging")
	if err := os.MkdirAll(stage, 0o700); err != nil {
		return err
	}
	for dst, src := range map[string]string{liveFiles.cert: certs.ServerCert, liveFiles.key: certs.ServerKey, liveFiles.ca: certs.ClientCA, liveFiles.crl: certs.ClientCRL} {
		b, err := os.ReadFile(src)
		if err != nil {
			return err
		}
		staged := path.Join(stage, path.Base(dst))
		if err := os.WriteFile(staged, b, 0o600); err != nil {
			return err
		}
		if err := os.Rename(staged, dst); err != nil {
			return err
		}
	}
	return nil
}

// certificateOf returns the DER encoding of the certificate in file.
func certificateOf(t *testing.T, file string) []byte {
	t.Helper()
	b, err := os.ReadFile(file)
	require.NoError(t, err)
	block, _ := pem.Decode(b)
	require.NotNil(t, block)
	return block.Bytes
}

// grpcServedCert makes a gRPC call to vtgate as a client of certs and
// returns the certificate vtgate presented. It does not fail t, so
// that it can run in assert.Eventually.
func grpcServedCert(t *testing.T, certs tlstest.ClientServerKeyPairs) ([]byte, error) {
	config, err := vttls.ClientConfig(vttls.VerifyIdentity, certs.ClientCert, certs.ClientKey, certs.ServerCA, "", certs.ServerName)
	if err != nil {
		return nil, err
	}
	conn, err := grpc.NewClient(net.JoinHostPort(vtgateAddress, strconv.Itoa(clusterInstance.VtgateGrpcPort)), grpc.WithTransportCredentials(credentials.NewTLS(config)))
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	var p peer.Peer
	if _, err := healthpb.NewHealthClient(conn).Check(t.Context(), &healthpb.HealthCheckRequest{}, grpc.Peer(&p)); err != nil {
		return nil, err
	}
	info, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok {
		return nil, fmt.Errorf("not a TLS connection: %T", p.AuthInfo)
	}
	return info.State.PeerCertificates[0].Raw, nil
}

// connectMySQL connects to vtgate's MySQL server as a client of certs,
// verifying vtgate's certificate against the server CA of certs. It
// does not fail t, so that it can run in assert.Eventually.
func connectMySQL(t *testing.T, certs tlstest.ClientServerKeyPairs) (*mysql.Conn, error) {
	params := clusterInstance.GetVTParams(keyspaceName)
	params.Host = vtgateAddress
	params.SslMode = vttls.VerifyIdentity
	params.SslCa = certs.ServerCA
	params.SslCert = certs.ClientCert
	params.SslKey = certs.ClientKey
	params.ServerName = certs.ServerName
	return mysql.Connect(t.Context(), &params)
}

// requireMySQLRefused fails t unless err shows that vtgate's MySQL
// server refused the client's certificate. mysql.ConnParams cannot cap
// the TLS version, so over TLS 1.3 the client can finish its handshake
// before vtgate checks its certificate. Then the refusal surfaces when
// the client next writes to or reads from the connection that vtgate
// closed, as a closed connection rather than the TLS alert. A vtgate
// that cannot be reached fails it, with "connection refused".
func requireMySQLRefused(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err)
	for _, refusal := range []string{"remote error: tls:", "broken pipe", "connection reset by peer", "EOF"} {
		if strings.Contains(err.Error(), refusal) {
			return
		}
	}
	require.Failf(t, "vtgate's MySQL server must refuse the client's certificate", "the connection failed otherwise: %v", err)
}

// requireGRPCRefused fails t unless err shows that vtgate's gRPC server
// refused the client's certificate. Over TLS 1.3 the client finishes its
// handshake before vtgate checks the certificate it presents, so the
// refusal reaches the client either as the TLS alert, or, once gRPC has
// written the request and read the answer, as the connection that vtgate
// closed. A vtgate that cannot be reached fails it, with "connection
// refused".
//
// What gRPC wraps a failed handshake of its own client in, "authentication
// handshake failed", is not among these: this suite's clients speak TLS 1.3
// and are trusted by the CA vtgate loaded, so it is vtgate that refuses
// them, and the alert or the closed connection is what they read. Were a
// refusal ever to arrive as that wrapper, the text of the alert it carries
// is what to match, not the wrapper.
func requireGRPCRefused(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err)
	for _, refusal := range []string{
		"remote error: tls:",
		"error reading server preface", "error reading from server",
		"broken pipe", "connection reset by peer", "EOF",
	} {
		if strings.Contains(err.Error(), refusal) {
			return
		}
	}
	require.Failf(t, "vtgate's gRPC server must refuse the client's certificate", "the connection failed otherwise: %v", err)
}

// servesCerts returns whether vtgate serves the certificate of certs
// on both its gRPC and MySQL servers to a new connection, or an error
// naming the server that does not. It does not fail t, so that it can
// run in assert.Eventually.
func servesCerts(t *testing.T, certs tlstest.ClientServerKeyPairs, cert []byte) error {
	t.Helper()
	served, err := grpcServedCert(t, certs)
	if err != nil {
		return fmt.Errorf("the gRPC server: %v", err)
	}
	if !bytes.Equal(served, cert) {
		return errors.New("the gRPC server presents a different certificate")
	}
	conn, err := connectMySQL(t, certs)
	if err != nil {
		return fmt.Errorf("the MySQL server: %v", err)
	}
	conn.Close()
	return nil
}

// restartVtgate restarts vtgate with the reload flags reloadFlags in
// place of the ones it had.
func restartVtgate(t *testing.T, reloadFlags ...string) {
	t.Helper()
	var args []string
	for i := 0; i < len(clusterInstance.VtGateExtraArgs); i++ {
		switch arg := clusterInstance.VtGateExtraArgs[i]; arg {
		case "--tls-reload-on-sighup":
		case "--tls-reload-interval":
			i++
		default:
			args = append(args, arg)
		}
	}
	clusterInstance.VtGateExtraArgs = append(args, reloadFlags...)
	require.NoError(t, clusterInstance.RestartVtgate())
}

// mysqlReloadTimestamp returns the Unix time at which vtgate's MySQL
// server last loaded its TLS files, or its CRL alone.
func mysqlReloadTimestamp() float64 {
	timestamps, _ := clusterInstance.VtgateProcess.GetVars()["TLSReloadSuccessTimestamp"].(map[string]any)
	timestamp, _ := timestamps["mysql"].(float64)
	return timestamp
}

// TestTLSReload runs in order: each step starts from the files the
// previous one installed.
func TestTLSReload(t *testing.T) {
	oldCert, newCert := certificateOf(t, oldCerts.ServerCert), certificateOf(t, newCerts.ServerCert)

	t.Run("SIGHUP leaves the files alone without --tls-reload-on-sighup", func(t *testing.T) {
		require.NoError(t, servesCerts(t, oldCerts, oldCert), "vtgate must serve the certificates it started with")

		// The certificate, key and CA rotate, but not the CRL, which
		// the MySQL server reloads on SIGHUP regardless.
		require.NoError(t, copyFile(liveFiles.cert, newCerts.ServerCert))
		require.NoError(t, copyFile(liveFiles.key, newCerts.ServerKey))
		require.NoError(t, copyFile(liveFiles.ca, newCerts.ClientCA))
		t.Cleanup(func() { require.NoError(t, installCerts(oldCerts)) })

		// The MySQL server's CRL reload shows that vtgate handled the
		// SIGHUP. Its timestamp has a resolution of a second, so the
		// SIGHUP is sent again until the timestamp moves.
		before := mysqlReloadTimestamp()
		assert.Eventually(t, func() bool {
			if err := clusterInstance.VtgateProcess.SendSIGHUP(); err != nil {
				return false
			}
			return mysqlReloadTimestamp() > before
		}, reloadTimeout, 200*time.Millisecond, "vtgate's MySQL server must reload its CRL on SIGHUP")
		assert.Never(t, func() bool {
			return servesCerts(t, oldCerts, oldCert) != nil
		}, 5*time.Second, 500*time.Millisecond, "a SIGHUP must leave the certificate, key and CA as they were loaded without --tls-reload-on-sighup")
	})

	t.Run("SIGHUP", func(t *testing.T) {
		restartVtgate(t, "--tls-reload-on-sighup")
		require.NotContains(t, clusterInstance.VtGateExtraArgs, "--tls-reload-interval",
			"this step must run with the interval reload disabled, or vtgate could pick up the new files before the SIGHUP it checks for")
		require.NoError(t, servesCerts(t, oldCerts, oldCert), "vtgate must serve the certificates it started with")

		// A MySQL connection established before the reload.
		established, err := connectMySQL(t, oldCerts)
		require.NoError(t, err)
		t.Cleanup(established.Close)

		require.NoError(t, installCerts(newCerts))
		// Without a reload, vtgate keeps serving what it loaded.
		_, err = grpcServedCert(t, newCerts)
		require.Error(t, err, "vtgate must not pick up the new files before it is told to")

		require.NoError(t, clusterInstance.VtgateProcess.SendSIGHUP())
		var reloadErr error
		assert.Eventually(t, func() bool {
			reloadErr = servesCerts(t, newCerts, newCert)
			return reloadErr == nil
		}, reloadTimeout, 100*time.Millisecond, "vtgate must serve the new certificates after SIGHUP")
		require.NoError(t, reloadErr)

		// Clients of the old CA are no longer accepted on new
		// connections. The client trusts the new server CA, so that it
		// is vtgate that rejects the handshake, for the old client
		// certificate: a vtgate still trusting the old client CA would
		// accept it. The TLS alert, or for MySQL a connection that vtgate
		// closed, shows that vtgate rejected it, rather than that it
		// could not be reached.
		staleClient := newCerts
		staleClient.ClientCert, staleClient.ClientKey = oldCerts.ClientCert, oldCerts.ClientKey
		_, err = grpcServedCert(t, staleClient)
		requireGRPCRefused(t, err)
		staleConn, err := connectMySQL(t, staleClient)
		if err == nil {
			staleConn.Close()
		}
		requireMySQLRefused(t, err)

		// The connection established before the reload keeps working.
		_, err = established.ExecuteFetch("select 1", 1, false)
		require.NoError(t, err)
	})

	t.Run("--tls-reload-interval", func(t *testing.T) {
		// The interval alone, as for a Kubernetes secret.
		restartVtgate(t, "--tls-reload-interval", "1s")
		require.NoError(t, servesCerts(t, newCerts, newCert), "vtgate must serve the certificates it restarted with")

		require.NoError(t, installCerts(oldCerts))
		var reloadErr error
		assert.Eventually(t, func() bool {
			reloadErr = servesCerts(t, oldCerts, oldCert)
			return reloadErr == nil
		}, reloadTimeout, 100*time.Millisecond, "vtgate must serve the new certificates without a SIGHUP")
		require.NoError(t, reloadErr)
	})

	t.Run("keeps serving through a failed reload", func(t *testing.T) {
		errorsBefore := grpcReloadErrors()
		// The certificate is replaced before its key.
		require.NoError(t, copyFile(liveFiles.cert, newCerts.ServerCert))
		t.Cleanup(func() { require.NoError(t, installCerts(oldCerts)) })
		assert.Eventually(t, func() bool {
			return grpcReloadErrors() > errorsBefore
		}, reloadTimeout, 100*time.Millisecond, "the failed reload must be counted")
		require.NoError(t, servesCerts(t, oldCerts, oldCert), "vtgate must keep serving the files it loaded before")
	})

	t.Run("refuses a client that a reloaded CRL revokes", func(t *testing.T) {
		require.NoError(t, servesCerts(t, oldCerts, oldCert))
		name := func(file string) string { return strings.TrimSuffix(filepath.Base(file), "-cert.pem") }
		tlstest.RevokeCertAndRegenerateCRL(path.Dir(oldCerts.ClientCA), name(oldCerts.ClientCA), name(oldCerts.ClientCert))
		require.NoError(t, copyFile(liveFiles.crl, oldCerts.ClientCRL))
		var grpcErr, mysqlErr error
		assert.Eventually(t, func() bool {
			_, grpcErr = grpcServedCert(t, oldCerts)
			var conn *mysql.Conn
			if conn, mysqlErr = connectMySQL(t, oldCerts); mysqlErr == nil {
				conn.Close()
			}
			return grpcErr != nil && mysqlErr != nil
		}, reloadTimeout, 100*time.Millisecond, "vtgate must refuse a client that the reloaded CRL revokes")
		requireGRPCRefused(t, grpcErr)
		requireMySQLRefused(t, mysqlErr)
	})
}

// copyFile replaces dst by an atomic rename with a copy of src.
func copyFile(dst, src string) error {
	b, err := os.ReadFile(src)
	if err != nil {
		return err
	}
	staged := dst + ".staged"
	if err := os.WriteFile(staged, b, 0o600); err != nil {
		return err
	}
	return os.Rename(staged, dst)
}

// grpcReloadErrors returns vtgate's count of failed reloads of its gRPC
// server's TLS files.
func grpcReloadErrors() float64 {
	counts, _ := clusterInstance.VtgateProcess.GetVars()["TLSReloadErrors"].(map[string]any)
	count, _ := counts["grpc"].(float64)
	return count
}
