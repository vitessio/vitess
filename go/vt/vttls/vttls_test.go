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

package vttls

import (
	"bytes"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/tlstest"
	"vitess.io/vitess/go/vt/vterrors"
)

type (
	// handshakeResult is what each side of a test handshake saw.
	handshakeResult struct {
		clientErr   error
		serverErr   error
		clientState tls.ConnectionState
	}
)

// handshake completes one TLS connection between a server using
// serverConfig and a client using clientConfig over a loopback
// listener and reports what each side saw.
func handshake(t *testing.T, serverConfig, clientConfig *tls.Config) handshakeResult {
	t.Helper()
	// Generous, so that a stalled side fails the test rather than
	// hanging the package until the go test timeout.
	const timeout = 30 * time.Second

	ln, err := tls.Listen("tcp", "127.0.0.1:0", serverConfig)
	require.NoError(t, err)
	t.Cleanup(func() { ln.Close() })

	serverErr := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			serverErr <- err
			return
		}
		defer conn.Close()
		if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
			serverErr <- err
			return
		}
		if err := conn.(*tls.Conn).Handshake(); err != nil {
			serverErr <- err
			return
		}
		// A TLS 1.3 server hands out the session ticket after the
		// handshake, and the client only processes it while reading.
		_, err = conn.Write([]byte("ok"))
		serverErr <- err
	}()

	var res handshakeResult
	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: timeout}, "tcp", ln.Addr().String(), clientConfig)
	if err == nil {
		if err = conn.SetDeadline(time.Now().Add(timeout)); err == nil {
			_, err = io.ReadAll(conn)
		}
		res.clientState = conn.ConnectionState()
		conn.Close()
	}
	res.clientErr = err
	require.Eventually(t, func() bool {
		select {
		case res.serverErr = <-serverErr:
			return true
		default:
			return false
		}
	}, timeout, 10*time.Millisecond, "the server side did not finish the handshake in time")
	return res
}

// tlsVersions are the protocol versions the handshakes that depend on
// the version's mechanics, such as session resumption, are run with:
// TLS 1.3, the floor that ClientConfig and ServerConfig return, and
// TLS 1.2, which a test reaches by lowering MinVersion itself, as the
// deprecated TLSv1.2 settings do.
var tlsVersions = []uint16{tls.VersionTLS12, tls.VersionTLS13}

// recordResumption wraps config's VerifyConnection so that the test
// can tell whether the handshake that the callback rejected was a
// resumed one, which the connection state of a failed handshake does
// not reveal.
func recordResumption(config *tls.Config) *bool {
	var resumed bool
	verify := config.VerifyConnection
	config.VerifyConnection = func(cs tls.ConnectionState) error {
		resumed = cs.DidResume
		return verify(cs)
	}
	return &resumed
}

// TestServerTLSFilesReadNamesTheCause checks that a file which cannot be read
// is named with the reason it cannot be, and not by its path alone: an operator
// told that the CRL file at some path could not be read has to hear that the
// path is a directory, or that the file is there and may not be read.
func TestServerTLSFilesReadNamesTheCause(t *testing.T) {
	root := t.TempDir()
	tlstest.CreateCA(root)
	tlstest.CreateSignedCert(root, tlstest.CA, "01", "server", "server.example.com")

	// A directory where the CRL file is expected: it is there, and reading it
	// fails for a reason of its own. A file with no read permission would say
	// nothing to the root user these tests may run as.
	crl := filepath.Join(root, "ca-crl-dir")
	require.NoError(t, os.Mkdir(crl, 0o755))

	_, err := ServerTLSFiles{
		Cert: filepath.Join(root, "server-cert.pem"),
		Key:  filepath.Join(root, "server-key.pem"),
		CA:   filepath.Join(root, "ca-cert.pem"),
		CRL:  crl,
	}.Read()
	require.ErrorContains(t, err, "failed to read crl file")
	require.ErrorContains(t, err, crl)
	require.ErrorContains(t, err, "is a directory")
}

// TestServerConfigNamesTheCauseOfAMismatchedPair checks that a server
// certificate presented with the chain of --grpc-server-ca, or of its MySQL
// equivalent, next to a key that is not its own says what is wrong with that
// pair. Merging the two files is the one branch of a server's config that
// discards the reason crypto/tls gave for the pair it could not make, and an
// operator told only which three files were read has to work out that the
// certificate and the key are what do not match.
func TestServerConfigNamesTheCauseOfAMismatchedPair(t *testing.T) {
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	other := tlstest.CreateClientServerCertPairs(t.TempDir())

	cert, err := os.ReadFile(certs.ServerCert)
	require.NoError(t, err)
	key, err := os.ReadFile(other.ServerKey)
	require.NoError(t, err)
	serverCA, err := os.ReadFile(certs.ServerCA)
	require.NoError(t, err)

	// The cause belongs to crypto/tls, so take it from the call that meets it
	// rather than from a wording this test would then depend on.
	_, cause := tls.X509KeyPair(append(append([]byte{}, cert...), serverCA...), key)
	require.Error(t, cause, "a certificate of one pair and the key of another must make no key pair for this test to be meaningful")

	_, err = ServerConfig(certs.ServerCert, other.ServerKey, "", "", certs.ServerCA)
	require.ErrorContains(t, err, "failed to load and merge tls certificate with CA")
	require.ErrorContains(t, err, certs.ServerCert)
	require.ErrorContains(t, err, other.ServerKey)
	require.ErrorContains(t, err, certs.ServerCA)
	require.ErrorContains(t, err, cause.Error(), "the error must say what is wrong with the certificate and the key")
}

// TestServerConfigRereadsFiles checks that ServerConfig picks
// up a server certificate, key, client CA and CRL that were replaced
// on disk, under the same paths, by ones from an unrelated CA.
func TestServerConfigRereadsFiles(t *testing.T) {
	oldCerts := tlstest.CreateClientServerCertPairs(t.TempDir())
	newCerts := tlstest.CreateClientServerCertPairs(t.TempDir())

	live := t.TempDir()
	cert, key, ca, crl, serverCA := path.Join(live, "cert.pem"), path.Join(live, "key.pem"), path.Join(live, "ca.pem"), path.Join(live, "crl.pem"), path.Join(live, "server-ca.pem")
	install := func(certs tlstest.ClientServerKeyPairs) {
		for dst, src := range map[string]string{cert: certs.ServerCert, key: certs.ServerKey, ca: certs.ClientCA, crl: certs.ClientCRL, serverCA: certs.ServerCA} {
			b, err := os.ReadFile(src)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(dst, b, 0o600))
		}
	}
	clientConfig := func(certs tlstest.ClientServerKeyPairs, cert, key string) *tls.Config {
		config, err := ClientConfig(VerifyIdentity, cert, key, certs.ServerCA, "", certs.ServerName)
		require.NoError(t, err)
		return config
	}

	install(oldCerts)
	before, err := ServerConfig(cert, key, ca, crl, serverCA)
	require.NoError(t, err)

	install(newCerts)
	after, err := ServerConfig(cert, key, ca, crl, serverCA)
	require.NoError(t, err)

	require.Equal(t, loadOneCert(t, newCerts.ServerCert).Raw, after.Certificates[0].Certificate[0])

	res := handshake(t, after, clientConfig(newCerts, newCerts.ClientCert, newCerts.ClientKey))
	require.NoError(t, res.clientErr)
	require.NoError(t, res.serverErr)

	res = handshake(t, before, clientConfig(newCerts, newCerts.ClientCert, newCerts.ClientKey))
	require.Error(t, res.clientErr, "the config loaded before the files changed must still serve the old certificate")

	// The client trusts the new server CA, so that it is the server
	// that rejects the handshake, and presents its certificate even
	// though the server asks for one from another CA, so that it is
	// the server's CA that rejects it.
	stale := clientConfig(newCerts, oldCerts.ClientCert, oldCerts.ClientKey)
	staleCertificate := stale.Certificates[0]
	stale.Certificates = nil
	stale.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &staleCertificate, nil }
	res = handshake(t, after, stale)
	require.ErrorContains(t, res.serverErr, "certificate signed by unknown authority", "a client of the old CA must not be accepted once the CA file changed")

	res = handshake(t, after, clientConfig(newCerts, newCerts.RevokedClientCert, newCerts.RevokedClientKey))
	require.ErrorContains(t, res.serverErr, "Certificate revoked: CommonName="+newCerts.RevokedClientName)
}

// TestServerConfigRereadsCAForCRLs checks that ServerConfig
// holds the CRL against the CA certificates now on disk: once the CA
// file grows to trust an intermediate that the configured CRL
// revokes, no client chain may end at that intermediate.
func TestServerConfigRereadsCAForCRLs(t *testing.T) {
	root := t.TempDir()
	certs := tlstest.CreateClientServerCertPairs(root)
	clientCA := loadOneCert(t, certs.ClientCA)
	tlstest.RevokeCertAndRegenerateCRL(root, tlstest.CA, strings.TrimSuffix(filepath.Base(certs.ClientCA), "-cert.pem"))
	rootPEM, err := os.ReadFile(path.Join(root, "ca-cert.pem"))
	require.NoError(t, err)
	clientCAPEM, err := os.ReadFile(certs.ClientCA)
	require.NoError(t, err)
	rootCRL := path.Join(root, "ca-crl.pem")

	ca := path.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(ca, rootPEM, 0o600))
	_, err = ServerConfig(certs.ServerCert, certs.ServerKey, ca, rootCRL, certs.ServerCA)
	require.NoError(t, err)

	require.NoError(t, os.WriteFile(ca, append(clientCAPEM, rootPEM...), 0o600))
	serverConfig, err := ServerConfig(certs.ServerCert, certs.ServerKey, ca, rootCRL, certs.ServerCA)
	require.NoError(t, err)

	clientConfig, err := ClientConfig(VerifyIdentity, certs.ClientCert, certs.ClientKey, certs.ServerCA, "", certs.ServerName)
	require.NoError(t, err)
	res := handshake(t, serverConfig, clientConfig)
	require.ErrorContains(t, res.serverErr, "Certificate revoked: CommonName="+clientCA.Subject.CommonName)
}

// fileContents reads file as what a TLS file holds, as a caller that read
// the files itself hands them to the functions that build a config from
// contents.
func fileContents(t *testing.T, file string) TLSFileContents {
	t.Helper()
	b, err := os.ReadFile(file)
	require.NoError(t, err)
	return TLSFileContents{Path: file, Contents: b}
}

// TestServerConfigWithCRLKeepsTheConfig checks that ServerConfigWithCRL,
// with which a server reloads its CRL alone, hands back the config it was
// given with nothing but its CRLs added: a config that lowered the TLS 1.3
// requirement because its setting asks for the deprecated TLSv1.2 must keep
// that floor, and its certificate, CA and client-authentication mode must
// stay as they were, or the first SIGHUP of a server with a CRL file would
// rebuild them. The config it was given stays as it was, too.
func TestServerConfigWithCRLKeepsTheConfig(t *testing.T) {
	root := t.TempDir()
	certs := tlstest.CreateClientServerCertPairs(root)

	// Without a CRL, so that the revoked client below is accepted by the
	// config ServerConfigWithCRL started from and refused by the one it
	// returns.
	config, err := ServerConfig(certs.ServerCert, certs.ServerKey, certs.ClientCA, "", certs.ServerCA)
	require.NoError(t, err)
	// What a caller whose setting asks for the deprecated TLSv1.2 gives.
	config.MinVersion = tls.VersionTLS12

	crls, err := ParseCRLs(fileContents(t, certs.ClientCRL))
	require.NoError(t, err)
	withCRL, err := ServerConfigWithCRL(config, fileContents(t, certs.ClientCA), crls, crls)
	require.NoError(t, err)

	require.Equal(t, uint16(tls.VersionTLS12), withCRL.MinVersion, "a CRL-only reload must keep the floor of the config it reloaded")
	require.Equal(t, config.Certificates, withCRL.Certificates, "a CRL-only reload must keep the certificate")
	require.Equal(t, config.ClientAuth, withCRL.ClientAuth, "a CRL-only reload must keep how clients are authenticated")
	require.Equal(t, config.ClientCAs, withCRL.ClientCAs, "a CRL-only reload must keep the CAs of the clients it trusts")

	// The floor of the returned config is really TLS 1.2, and its CRLs
	// really apply, both through handshakes.
	clientOf := func(cert, key string, maxVersion uint16) *tls.Config {
		clientConfig, err := ClientConfig(VerifyIdentity, cert, key, certs.ServerCA, "", certs.ServerName)
		require.NoError(t, err)
		clientConfig.MinVersion, clientConfig.MaxVersion = tls.VersionTLS12, maxVersion
		return clientConfig
	}
	res := handshake(t, withCRL, clientOf(certs.ClientCert, certs.ClientKey, tls.VersionTLS12))
	require.NoError(t, res.clientErr)
	require.NoError(t, res.serverErr, "a TLS 1.2 client must still be served by the reloaded config")

	res = handshake(t, withCRL, clientOf(certs.RevokedClientCert, certs.RevokedClientKey, tls.VersionTLS13))
	require.ErrorContains(t, res.serverErr, "Certificate revoked: CommonName="+certs.RevokedClientName)

	// And the config that was handed in is unchanged: no CRL, TLS 1.2.
	res = handshake(t, config, clientOf(certs.RevokedClientCert, certs.RevokedClientKey, tls.VersionTLS13))
	require.NoError(t, res.clientErr)
	require.NoError(t, res.serverErr, "the config handed to ServerConfigWithCRL must stay as it was")
}

// TestKeepLastCRLsOfTheCAFile checks that, while a CA certificate stays trusted,
// its last CRL stays in force when the CRL file holds none of it, and only then.
// Mid-rotation the CRL file can hold another CA's CRL alone, which says nothing
// about the CA still trusted, and a client that CA's CRL refuses has to stay
// refused. A CRL file that does hold a CRL of the CA is taken as it is, so a
// certificate taken off hold comes back, and nothing is kept for a CA that is no
// longer trusted, nor more than the newest CRL of a CA however many it was given.
func TestKeepLastCRLsOfTheCAFile(t *testing.T) {
	// Only a process that reloads its TLS files keeps the last CRL of an issuer.
	SetFilesReloadedForTest(t, true)
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	other := tlstest.CreateClientServerCertPairs(t.TempDir())

	// The config in force, whose CRL revokes one of its clients.
	config, err := ServerConfig(certs.ServerCert, certs.ServerKey, certs.ClientCA, certs.ClientCRL, certs.ServerCA)
	require.NoError(t, err)
	inForce, err := ParseCRLs(fileContents(t, certs.ClientCRL))
	require.NoError(t, err)

	clientOf := func(cert, key string) *tls.Config {
		clientConfig, err := ClientConfig(VerifyIdentity, cert, key, certs.ServerCA, "", certs.ServerName)
		require.NoError(t, err)
		return clientConfig
	}
	requireRefused := func(config *tls.Config, cert, key, why string) {
		t.Helper()
		res := handshake(t, config, clientOf(cert, key))
		require.ErrorContains(t, res.serverErr, "Certificate revoked: CommonName=", why)
	}
	accepted := func(config *tls.Config, cert, key, why string) {
		t.Helper()
		res := handshake(t, config, clientOf(cert, key))
		require.NoError(t, res.clientErr)
		require.NoError(t, res.serverErr, why)
	}
	requireRefused(config, certs.RevokedClientCert, certs.RevokedClientKey, "the CRL of the config in force must revoke this client for this test to be meaningful")

	t.Run("another CA's CRL keeps the last CRL of the CA still trusted", func(t *testing.T) {
		fresh, err := ParseCRLs(fileContents(t, other.ClientCRL))
		require.NoError(t, err)
		kept, err := KeepLastCRLs(inForce, fresh, fileContents(t, certs.ClientCA), fileContents(t, certs.ClientCA))
		require.ErrorContains(t, err, "Clients", "a CRL file that holds no CRL of a CA still trusted must be reported, naming the CA")
		require.Len(t, kept, 2, "the CRL file's CRL and the last CRL of the CA still trusted")
		withCRL, err := ServerConfigWithCRL(config, fileContents(t, certs.ClientCA), kept, fresh)
		require.NoError(t, err)
		requireRefused(withCRL, certs.RevokedClientCert, certs.RevokedClientKey, "the CRL of a CA that is not in use yet must not drop the revocations already in force")
		accepted(withCRL, certs.ClientCert, certs.ClientKey, "a client of the CA in force that no CRL revokes must still be accepted")
	})

	t.Run("a CRL file that holds a CRL of the CA is taken as it is", func(t *testing.T) {
		fresh := crlsThatRevokeNothing(t, certs.ClientCA, 3)
		kept, err := KeepLastCRLs(inForce, fresh, fileContents(t, certs.ClientCA), fileContents(t, certs.ClientCA))
		require.NoError(t, err)
		require.Equal(t, fresh, kept, "the CRL file's CRL of the CA replaces the one in force")
		withCRL, err := ServerConfigWithCRL(config, fileContents(t, certs.ClientCA), kept, fresh)
		require.NoError(t, err)
		accepted(withCRL, certs.RevokedClientCert, certs.RevokedClientKey, "a certificate taken off hold must be accepted again")

		// An earlier CRL of the CA, as an operator who put the earlier CRL file
		// back gives it, is taken as it is too.
		earlier := crlsThatRevokeNothing(t, certs.ClientCA, 1)
		kept, err = KeepLastCRLs(inForce, earlier, fileContents(t, certs.ClientCA), fileContents(t, certs.ClientCA))
		require.NoError(t, err)
		require.Equal(t, earlier, kept, "a CRL file put back to an earlier CRL of the CA must take effect")
	})

	t.Run("nothing is kept for a CA no longer trusted", func(t *testing.T) {
		fresh, err := ParseCRLs(fileContents(t, other.ClientCRL))
		require.NoError(t, err)
		kept, err := KeepLastCRLs(inForce, fresh, fileContents(t, certs.ClientCA), fileContents(t, other.ClientCA))
		require.NoError(t, err)
		require.Equal(t, fresh, kept, "the CRL of a CA the CA file no longer holds must be dropped")
	})

	t.Run("only the newest CRL of a CA is kept", func(t *testing.T) {
		// With a key that cannot be read again, no reload of every file
		// succeeds, and the CRL file of another CA keeps the last CRL of this
		// one: however many CRLs of this CA were in force, one is kept.
		fresh, err := ParseCRLs(fileContents(t, other.ClientCRL))
		require.NoError(t, err)
		crls := inForce
		for number := int64(3); number < 23; number++ {
			crls = append(crls, crlsThatRevokeNothing(t, certs.ClientCA, number)...)
			crls, err = KeepLastCRLs(crls, fresh, fileContents(t, certs.ClientCA), fileContents(t, certs.ClientCA))
			require.Error(t, err)
		}
		require.Len(t, crls, 2, "the CRL file's CRL and the newest CRL of the CA still trusted, not every CRL of it")
	})

	t.Run("a CRL read again unchanged is kept once", func(t *testing.T) {
		fresh, err := ParseCRLs(fileContents(t, certs.ClientCRL))
		require.NoError(t, err)
		kept, err := KeepLastCRLs(inForce, fresh, fileContents(t, certs.ClientCA), fileContents(t, certs.ClientCA))
		require.NoError(t, err)
		require.Len(t, kept, len(inForce))
	})
}

// TestKeepLastCRLsOfACACertificateRenewedUnderTheSameKey checks that a CA file
// that holds a CA certificate twice, renewed under the same subject and key as
// overlapping renewals and cross-signed certificates are, keeps the last CRL of
// that CA once. Both certificates validate it, and carrying it for each would
// double what is kept on every reload.
func TestKeepLastCRLsOfACACertificateRenewedUnderTheSameKey(t *testing.T) {
	SetFilesReloadedForTest(t, true)
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	other := tlstest.CreateClientServerCertPairs(t.TempDir())

	// The client CA, issued again by the root under the same subject and key.
	intermediate := loadOneCert(t, certs.ClientCA)
	rootCert := path.Join(path.Dir(certs.ClientCA), "ca-cert.pem")
	root, err := tls.LoadX509KeyPair(rootCert, path.Join(path.Dir(certs.ClientCA), "ca-key.pem"))
	require.NoError(t, err)
	renewal := *intermediate
	renewal.SerialNumber = big.NewInt(1000)
	renewal.NotBefore = intermediate.NotBefore.Add(-time.Minute)
	der, err := x509.CreateCertificate(rand.Reader, &renewal, loadOneCert(t, rootCert), intermediate.PublicKey, root.PrivateKey)
	require.NoError(t, err)
	clientCA := fileContents(t, certs.ClientCA)
	ca := TLSFileContents{Path: clientCA.Path, Contents: append(append([]byte(nil), clientCA.Contents...), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})...)}
	require.Len(t, parseX509Certificates(ca.Contents), 2)

	crls, err := ParseCRLs(fileContents(t, certs.ClientCRL))
	require.NoError(t, err)
	fresh, err := ParseCRLs(fileContents(t, other.ClientCRL))
	require.NoError(t, err)
	for range 5 {
		crls, err = KeepLastCRLs(crls, fresh, ca, ca)
		require.ErrorContains(t, err, "whose last CRL therefore stays in force")
	}
	require.Len(t, crls, 2, "the CRL file's CRL and one copy of the last CRL of the CA, however many reloads keep it")
}

// TestKeepLastCRLsOfAnIntermediate checks that the last CRL of an intermediate
// CA that the CA file does not hold, whose certificate only the peers' chains
// hold, stays in force while the CA file keeps every certificate it held, and
// only then. With only the root in the CA file, a CRL file that holds another
// CA's CRL alone says nothing about the intermediate below that root, and
// neither does a CA file that gains the other CA's root next to it, as one
// does at the start of a rotation. An intermediate is told by its name and the
// key its CRLs name as their authority.
func TestKeepLastCRLsOfAnIntermediate(t *testing.T) {
	SetFilesReloadedForTest(t, true)
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	other := tlstest.CreateClientServerCertPairs(t.TempDir())
	root := fileContents(t, path.Join(path.Dir(certs.ClientCA), "ca-cert.pem"))
	otherRoot := fileContents(t, path.Join(path.Dir(other.ClientCA), "ca-cert.pem"))
	inForce, err := ParseCRLs(fileContents(t, certs.ClientCRL))
	require.NoError(t, err)
	fresh, err := ParseCRLs(fileContents(t, other.ClientCRL))
	require.NoError(t, err)
	intermediate := loadOneCert(t, certs.ClientCA).Subject.String()

	t.Run("kept while the CA file stays the same", func(t *testing.T) {
		kept, err := KeepLastCRLs(inForce, fresh, root, root)
		require.ErrorContains(t, err, intermediate, "a CRL file that holds no CRL of an intermediate still trusted must be reported, naming it")
		require.Len(t, kept, 2, "the CRL file's CRL and the last CRL of the intermediate")
	})

	t.Run("kept while the CA file only gains certificates", func(t *testing.T) {
		gained := TLSFileContents{Path: root.Path, Contents: append(append([]byte(nil), root.Contents...), otherRoot.Contents...)}
		kept, err := KeepLastCRLs(inForce, fresh, root, gained)
		require.ErrorContains(t, err, intermediate, "a CA file that gains a root still trusts every chain it trusted, so the intermediate's CRL must stay")
		require.Len(t, kept, 2, "the CRL file's CRL and the last CRL of the intermediate")
	})

	t.Run("dropped once the CA file loses a certificate", func(t *testing.T) {
		kept, err := KeepLastCRLs(inForce, fresh, root, otherRoot)
		require.NoError(t, err)
		require.Equal(t, fresh, kept, "once the CA file loses a certificate, only a handshake shows whether the intermediate is still trusted")
	})

	t.Run("an intermediate is told by its name and key", func(t *testing.T) {
		// Two intermediates under one name with keys of their own, as a
		// re-keyed intermediate and its predecessor are, whose CRLs name their
		// key as their authority, or name none.
		first, firstKey := selfSignedCA(t, 1, "intermediate", nil)
		second, secondKey := selfSignedCA(t, 2, "", first.RawSubject)
		withKey := func(ca *x509.Certificate, key *ecdsa.PrivateKey, number int64) *x509.RevocationList {
			der, err := x509.CreateRevocationList(rand.Reader, &x509.RevocationList{
				Number:     big.NewInt(number),
				ThisUpdate: time.Now().Add(-time.Hour),
				NextUpdate: time.Now().Add(time.Hour),
			}, ca, key)
			require.NoError(t, err)
			crl, err := x509.ParseRevocationList(der)
			require.NoError(t, err)
			require.Equal(t, ca.SubjectKeyId, crl.AuthorityKeyId)
			return crl
		}
		withoutKey := func(ca *x509.Certificate, key *ecdsa.PrivateKey) *x509.RevocationList {
			crl, err := x509.ParseRevocationList(crlWithoutExtensions(t, ca, key))
			require.NoError(t, err)
			require.Empty(t, crl.AuthorityKeyId)
			return crl
		}
		for _, tc := range []struct {
			name      string
			inForce   *x509.RevocationList
			fresh     *x509.RevocationList
			keepsBoth bool
		}{
			{name: "a newer CRL of the same key replaces the last", inForce: withKey(first, firstKey, 1), fresh: withKey(first, firstKey, 2)},
			{name: "a CRL that names a key replaces one that names none", inForce: withoutKey(first, firstKey), fresh: withKey(second, secondKey, 1)},
			{name: "a CRL that names no key replaces one that names a key", inForce: withKey(first, firstKey, 1), fresh: withoutKey(second, secondKey)},
			{name: "a CRL of another key keeps the last", inForce: withKey(first, firstKey, 1), fresh: withKey(second, secondKey, 1), keepsBoth: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				fresh := []*x509.RevocationList{tc.fresh}
				kept, err := KeepLastCRLs([]*x509.RevocationList{tc.inForce}, fresh, root, root)
				if !tc.keepsBoth {
					require.NoError(t, err)
					require.Equal(t, fresh, kept)
					return
				}
				require.ErrorContains(t, err, "CN=intermediate", "a CRL of another key of the name says nothing about the key the last CRL named")
				require.Equal(t, []*x509.RevocationList{tc.fresh, tc.inForce}, kept)
			})
		}
	})

	t.Run("a CRL of the intermediate in the CRL file is taken as it is", func(t *testing.T) {
		earlier := crlsThatRevokeNothing(t, certs.ClientCA, 1)
		kept, err := KeepLastCRLs(inForce, earlier, root, root)
		require.NoError(t, err)
		require.Equal(t, earlier, kept, "a CRL file put back to an earlier CRL of the intermediate must take effect")
	})

	t.Run("only the newest CRL of an intermediate is kept", func(t *testing.T) {
		crls := inForce
		for number := int64(3); number < 23; number++ {
			crls = append(crls, crlsThatRevokeNothing(t, certs.ClientCA, number)...)
			crls, err = KeepLastCRLs(crls, fresh, root, root)
			require.Error(t, err)
		}
		require.Len(t, crls, 2, "the CRL file's CRL and the newest CRL of the intermediate, not every CRL of it")
	})

	t.Run("nothing is kept by a process that does not reload its files", func(t *testing.T) {
		SetFilesReloadedForTest(t, false)
		kept, err := KeepLastCRLs(inForce, fresh, root, root)
		require.NoError(t, err)
		require.Equal(t, fresh, kept, "a process that does not reload its files must take the CRL file as it is")
	})
}

// TestServerConfigWithCRLSaysWhenAKeptCRLIsRefused checks that when the CA
// file refuses a CRL that KeepLastCRLs kept, the error says that it was kept,
// names it, and says what clears it: the CRL file no longer holds it, and the
// same files load after a restart. A CRL that names no key, kept for an issuer
// that the CA file then gains a re-keyed certificate of, does not verify
// against the new key, whether the issuer is an intermediate that only the
// peers' chains hold or a CA certificate of the CA file. A CRL of the issuer
// that names its key, put in the CRL file, clears it. A CRL that the CRL file
// itself holds and that the CA file refuses is reported as before.
func TestServerConfigWithCRLSaysWhenAKeptCRLIsRefused(t *testing.T) {
	SetFilesReloadedForTest(t, true)
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	other := tlstest.CreateClientServerCertPairs(t.TempDir())
	config, err := ServerConfig(certs.ServerCert, certs.ServerKey, certs.ClientCA, "", certs.ServerCA)
	require.NoError(t, err)
	intermediate := loadOneCert(t, certs.ClientCA)
	keyPair, err := tls.LoadX509KeyPair(certs.ClientCA, strings.TrimSuffix(certs.ClientCA, "-cert.pem")+"-key.pem")
	require.NoError(t, err)
	namesNoKey, err := x509.ParseRevocationList(crlWithoutExtensions(t, intermediate, keyPair.PrivateKey.(*ecdsa.PrivateKey)))
	require.NoError(t, err)
	reKeyed, _ := selfSignedCA(t, 2, "", intermediate.RawSubject)
	root := fileContents(t, path.Join(path.Dir(certs.ClientCA), "ca-cert.pem"))
	gaining := func(ca TLSFileContents) TLSFileContents {
		return TLSFileContents{Path: ca.Path, Contents: append(append([]byte(nil), ca.Contents...), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: reKeyed.Raw})...)}
	}
	anotherCAs, err := ParseCRLs(fileContents(t, other.ClientCRL))
	require.NoError(t, err)
	namesItsKey, err := ParseCRLs(fileContents(t, certs.ClientCRL))
	require.NoError(t, err)
	const kept = "the CA file refuses a CRL kept in force from an earlier CRL file"

	for _, tc := range []struct {
		name string
		ca   TLSFileContents
	}{
		{name: "an intermediate", ca: root},
		{name: "a CA certificate of the CA file", ca: fileContents(t, certs.ClientCA)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			crls, missing := KeepLastCRLs([]*x509.RevocationList{namesNoKey}, anotherCAs, tc.ca, gaining(tc.ca))
			require.ErrorContains(t, missing, intermediate.Subject.String(), "a CRL file that holds no CRL of the issuer must keep its last CRL for this test to be meaningful")
			_, err := ServerConfigWithCRL(config, gaining(tc.ca), crls, anotherCAs)
			require.ErrorContains(t, err, "cannot be applied under the configured CA certificate", "the CA file must refuse the CRL kept")
			require.ErrorContains(t, err, kept, "the error must say that the CRL refused is one that was kept")
			require.ErrorContains(t, err, intermediate.Subject.String()+" (complete)", "the error must name the CRL kept")
			require.ErrorContains(t, err, "or a restart, clears it", "the error must say what clears the CRL kept")

			fresh := append(append([]*x509.RevocationList(nil), anotherCAs...), namesItsKey...)
			crls, missing = KeepLastCRLs([]*x509.RevocationList{namesNoKey}, fresh, tc.ca, gaining(tc.ca))
			require.NoError(t, missing)
			_, err = ServerConfigWithCRL(config, gaining(tc.ca), crls, fresh)
			require.NoError(t, err, "a CRL of the issuer that names its key, put in the CRL file, must clear the CRL kept")
		})
	}

	t.Run("a CRL that the CRL file holds is reported as before", func(t *testing.T) {
		otherIntermediate, err := ParseCRLs(fileContents(t, certs.ServerCRL))
		require.NoError(t, err)
		fresh := []*x509.RevocationList{namesNoKey}
		crls, missing := KeepLastCRLs(otherIntermediate, fresh, root, gaining(root))
		require.Error(t, missing, "the last CRL of the other intermediate must be kept for this test to be meaningful")
		_, err = ServerConfigWithCRL(config, gaining(root), crls, fresh)
		require.ErrorContains(t, err, "cannot be applied under the configured CA certificate")
		require.NotContains(t, err.Error(), kept, "a CRL that the CRL file holds is not one that was kept")
	})
}

// TestKeepLastCRLsAcrossPartitions checks how the last CRL of a CA is kept when
// the CA partitions its CRLs by distribution point. A complete CRL covers every
// certificate of the CA, so it replaces every partition that was kept, and a
// CA that stops partitioning its CRLs stops having one kept. A CRL file that
// holds another partition of the CA alone keeps the partition it lost, and the
// error names that partition.
func TestKeepLastCRLsAcrossPartitions(t *testing.T) {
	SetFilesReloadedForTest(t, true)
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	ca := fileContents(t, certs.ClientCA)
	// The URIs that partitionCRL gives the distribution points 0 and 1.
	const first, second = "http://crl.example.com/0", "http://crl.example.com/1"

	t.Run("a complete CRL replaces the partitions kept", func(t *testing.T) {
		inForce := []*x509.RevocationList{partitionOf(t, certs.ClientCA, 3, 0), partitionOf(t, certs.ClientCA, 3, 1)}
		fresh := crlsThatRevokeNothing(t, certs.ClientCA, 4)
		kept, err := KeepLastCRLs(inForce, fresh, ca, ca)
		require.NoError(t, err, "a complete CRL of the CA leaves nothing of it missing")
		require.Equal(t, fresh, kept, "a complete CRL of the CA must replace every partition kept")
	})

	t.Run("a partition keeps the complete CRL it does not cover", func(t *testing.T) {
		inForce := crlsThatRevokeNothing(t, certs.ClientCA, 3)
		fresh := []*x509.RevocationList{partitionOf(t, certs.ClientCA, 4, 0)}
		kept, err := KeepLastCRLs(inForce, fresh, ca, ca)
		require.ErrorContains(t, err, "(complete)")
		require.ErrorContains(t, err, "until the process restarts", "the error must say what clears a CRL that is kept")
		require.Len(t, kept, 2)
	})

	t.Run("the error names the partition the CRL file lost", func(t *testing.T) {
		inForce := []*x509.RevocationList{partitionOf(t, certs.ClientCA, 3, 0)}
		fresh := []*x509.RevocationList{partitionOf(t, certs.ClientCA, 4, 1)}
		kept, err := KeepLastCRLs(inForce, fresh, ca, ca)
		require.ErrorContains(t, err, "distribution point "+first)
		require.NotContains(t, err.Error(), second, "the partition the CRL file holds is not missing")
		require.Len(t, kept, 2)
	})
}

// partitionOf returns the CRL of the given number that the CA file ca signs,
// lists no revocation, and covers the certificates of the distribution point of
// the given index alone, see partitionCRL.
func partitionOf(t *testing.T, ca string, number int64, distributionPoint int) *x509.RevocationList {
	t.Helper()
	keyPair, err := tls.LoadX509KeyPair(ca, strings.TrimSuffix(ca, "-cert.pem")+"-key.pem")
	require.NoError(t, err)
	der := partitionCRL(t, loadOneCert(t, ca), keyPair.PrivateKey.(crypto.Signer), number, distributionPoint)
	crls, err := ParseCRLs(TLSFileContents{Path: ca, Contents: pem.EncodeToMemory(&pem.Block{Type: "X509 CRL", Bytes: der})})
	require.NoError(t, err)
	require.Len(t, crls, 1)
	return crls[0]
}

// TestIncompletePEM checks that a file whose last PEM block is cut off is told
// from a whole one, and from one whose last block is followed by other text.
func TestIncompletePEM(t *testing.T) {
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	whole := fileContents(t, certs.CombinedCRL)
	require.NoError(t, IncompletePEM(whole))
	require.NoError(t, IncompletePEM(TLSFileContents{Path: whole.Path, Contents: append(append([]byte(nil), whole.Contents...), "# a comment\n"...)}))
	require.NoError(t, IncompletePEM(TLSFileContents{Path: whole.Path}), "an empty file has no block to be cut off")
	cut := TLSFileContents{Path: whole.Path, Contents: whole.Contents[:len(whole.Contents)-40]}
	require.ErrorContains(t, IncompletePEM(cut), "incomplete PEM block")
	require.ErrorContains(t, IncompletePEM(cut), whole.Path)

	// A CA file cut off in the opening line of its second certificate, before
	// that line says -----BEGIN in full, holds its first certificate alone.
	first := fileContents(t, certs.ServerCA)
	bundle := append(append([]byte(nil), first.Contents...), fileContents(t, certs.ClientCA).Contents...)
	for n := 1; n <= len("-----BEGIN"); n++ {
		cut := TLSFileContents{Path: first.Path, Contents: bundle[:len(first.Contents)+n]}
		require.ErrorContains(t, IncompletePEM(cut), "incomplete PEM block", "a CA file cut off after %q of its second certificate", bundle[len(first.Contents):len(first.Contents)+n])
	}
	require.NoError(t, IncompletePEM(TLSFileContents{Path: first.Path, Contents: bundle}))
	require.NoError(t, IncompletePEM(TLSFileContents{Path: first.Path, Contents: append(append([]byte(nil), first.Contents...), "-----\n"...)}), "a line of dashes that ends the file is not a cut-off opening line")
}

// crlsThatRevokeNothing returns the CRL of the given number that the CA file ca
// signs and that lists no revocation, of a higher number than the one tlstest
// wrote for that CA, as the CRL that takes a certificate off hold is.
func crlsThatRevokeNothing(t *testing.T, ca string, number int64) []*x509.RevocationList {
	t.Helper()
	caCert := loadOneCert(t, ca)
	keyPair, err := tls.LoadX509KeyPair(ca, strings.TrimSuffix(ca, "-cert.pem")+"-key.pem")
	require.NoError(t, err)
	der, err := x509.CreateRevocationList(rand.Reader, &x509.RevocationList{
		Number:     big.NewInt(number),
		ThisUpdate: time.Now().Add(-time.Hour),
		NextUpdate: time.Now().Add(24 * time.Hour),
	}, caCert, keyPair.PrivateKey.(crypto.Signer))
	require.NoError(t, err)
	crls, err := ParseCRLs(TLSFileContents{Path: ca, Contents: pem.EncodeToMemory(&pem.Block{Type: "X509 CRL", Bytes: der})})
	require.NoError(t, err)
	require.Len(t, crls, 1)
	return crls
}

// TestClientConfigCRL checks the revocation of server certificates by
// a client configured with a CRL, through real TLS handshakes: in
// every SSL mode, on resumed sessions, and against the chain that the
// client builds for the server itself in the modes where Go verifies
// none.
func TestClientConfigCRL(t *testing.T) {
	root := t.TempDir()
	certs := tlstest.CreateClientServerCertPairs(root)

	// The servers present the intermediate CA that signed both their
	// certificates and the CRL, as a real server chain does.
	revokedServer, err := ServerConfig(certs.RevokedServerCert, certs.RevokedServerKey, "", "", certs.ServerCA)
	require.NoError(t, err)
	validServer, err := ServerConfig(certs.ServerCert, certs.ServerKey, "", "", certs.ServerCA)
	require.NoError(t, err)

	for _, mode := range []SslMode{Preferred, Required, VerifyCA, VerifyIdentity} {
		t.Run(string(mode), func(t *testing.T) {
			t.Run("a revoked server certificate is rejected", func(t *testing.T) {
				clientConfig, err := ClientConfig(mode, "", "", certs.ServerCA, certs.ServerCRL, certs.RevokedServerName)
				require.NoError(t, err)

				res := handshake(t, revokedServer, clientConfig)
				require.ErrorContains(t, res.clientErr, "Certificate revoked: CommonName="+certs.RevokedServerName)
			})
			t.Run("a server certificate that is not revoked is accepted", func(t *testing.T) {
				clientConfig, err := ClientConfig(mode, "", "", certs.ServerCA, certs.ServerCRL, certs.ServerName)
				require.NoError(t, err)

				res := handshake(t, validServer, clientConfig)
				require.NoError(t, res.clientErr)
				require.NoError(t, res.serverErr)
			})
		})
	}

	// In the modes where Go verifies nothing, the chain the CRL is
	// held against is built to the configured CA, or to the system
	// roots without one, which the test CA is not among.
	for _, mode := range []SslMode{Preferred, Required} {
		t.Run(fmt.Sprintf("in %s mode, a server whose chain cannot be built to a trusted CA is rejected when a CRL is configured", mode), func(t *testing.T) {
			clientConfig, err := ClientConfig(mode, "", "", "", certs.ServerCRL, certs.ServerName)
			require.NoError(t, err)

			res := handshake(t, validServer, clientConfig)
			require.ErrorContains(t, res.clientErr, "cannot check the revocation of the peer's certificates against the configured CRL, since no chain to a trusted CA could be built")
		})
		t.Run(fmt.Sprintf("in %s mode, a server whose chain cannot be built to a trusted CA is accepted when no CRL is configured", mode), func(t *testing.T) {
			clientConfig, err := ClientConfig(mode, "", "", "", "", certs.ServerName)
			require.NoError(t, err)

			res := handshake(t, validServer, clientConfig)
			require.NoError(t, res.clientErr)
			require.NoError(t, res.serverErr)
		})
	}

	// These servers present their certificate alone, without the
	// intermediate CA that issued it.
	leafOnlyRevokedServer, err := ServerConfig(certs.RevokedServerCert, certs.RevokedServerKey, "", "", "")
	require.NoError(t, err)
	leafOnlyValidServer, err := ServerConfig(certs.ServerCert, certs.ServerKey, "", "", "")
	require.NoError(t, err)
	rootCA := path.Join(root, "ca-cert.pem")

	t.Run("a server that presents only its certificate is checked against the chain built to the configured CA", func(t *testing.T) {
		clientConfig, err := ClientConfig(Required, "", "", certs.ServerCA, certs.ServerCRL, certs.RevokedServerName)
		require.NoError(t, err)
		res := handshake(t, leafOnlyRevokedServer, clientConfig)
		require.ErrorContains(t, res.clientErr, "Certificate revoked: CommonName="+certs.RevokedServerName)

		clientConfig, err = ClientConfig(Required, "", "", certs.ServerCA, certs.ServerCRL, certs.ServerName)
		require.NoError(t, err)
		res = handshake(t, leafOnlyValidServer, clientConfig)
		require.NoError(t, res.clientErr)
		require.NoError(t, res.serverErr)
	})

	t.Run("a server that presents only its certificate is rejected when the configured CA is not its issuer", func(t *testing.T) {
		// The client trusts the root, and the server leaves out the
		// intermediate that would connect its certificate to it.
		clientConfig, err := ClientConfig(Required, "", "", rootCA, certs.ServerCRL, certs.ServerName)
		require.NoError(t, err)

		res := handshake(t, leafOnlyValidServer, clientConfig)
		require.ErrorContains(t, res.clientErr, "no chain to a trusted CA could be built")
	})

	t.Run("a server certificate is accepted when no CRL is configured for its issuer", func(t *testing.T) {
		// The only CRL configured comes from the clients' CA, which
		// has nothing to say about the server's certificate.
		clientConfig, err := ClientConfig(Required, "", "", certs.ServerCA, certs.ClientCRL, certs.ServerName)
		require.NoError(t, err)

		res := handshake(t, leafOnlyValidServer, clientConfig)
		require.NoError(t, res.clientErr)
		require.NoError(t, res.serverErr)
	})

	for _, mode := range []SslMode{Preferred, Required, VerifyCA, VerifyIdentity} {
		for _, version := range tlsVersions {
			t.Run(fmt.Sprintf("a revoked server certificate is rejected on a resumed %s session in %s mode", tls.VersionName(version), mode), func(t *testing.T) {
				// The session is established before the client has
				// the CRL and resumed once it does. The two client
				// configurations share the session cache, which is
				// keyed by server name.
				server := revokedServer.Clone()
				server.MinVersion = version
				server.MaxVersion = version
				sessionCache := tls.NewLRUClientSessionCache(1)
				beforeRevocation, err := ClientConfig(mode, "", "", certs.ServerCA, "", certs.RevokedServerName)
				require.NoError(t, err)
				beforeRevocation.MinVersion = version
				beforeRevocation.MaxVersion = version
				beforeRevocation.ClientSessionCache = sessionCache
				afterRevocation, err := ClientConfig(mode, "", "", certs.ServerCA, certs.ServerCRL, certs.RevokedServerName)
				require.NoError(t, err)
				afterRevocation.MinVersion = version
				afterRevocation.MaxVersion = version
				afterRevocation.ClientSessionCache = sessionCache
				resumed := recordResumption(afterRevocation)

				res := handshake(t, server, beforeRevocation)
				require.NoError(t, res.clientErr)
				require.NoError(t, res.serverErr)
				require.False(t, res.clientState.DidResume)
				require.Equal(t, version, res.clientState.Version)

				res = handshake(t, server, beforeRevocation)
				require.NoError(t, res.clientErr)
				require.NoError(t, res.serverErr)
				require.True(t, res.clientState.DidResume, "the client must resume the session for this test to be meaningful")

				res = handshake(t, server, afterRevocation)
				require.ErrorContains(t, res.clientErr, "Certificate revoked: CommonName="+certs.RevokedServerName)
				require.True(t, *resumed, "the rejected handshake must be a resumed one")
			})
		}
	}

	leaf := loadOneCert(t, certs.ServerCert)
	intermediate := loadOneCert(t, certs.ServerCA)
	keyPair, err := tls.LoadX509KeyPair(certs.ServerCert, certs.ServerKey)
	require.NoError(t, err)
	serverPresenting := func(chain ...*x509.Certificate) *tls.Config {
		certificate := tls.Certificate{PrivateKey: keyPair.PrivateKey}
		for _, cert := range chain {
			certificate.Certificate = append(certificate.Certificate, cert.Raw)
		}
		return &tls.Config{Certificates: []tls.Certificate{certificate}, MinVersion: tls.VersionTLS13}
	}

	t.Run("verify_ca hands the chain it builds to the check, so certificates beyond it are not inspected", func(t *testing.T) {
		// The server presents, after its own chain, a certificate
		// that the client's CRLs revoke along with that certificate's
		// issuer. Neither takes part in verifying the server.
		clientConfig, err := ClientConfig(VerifyCA, "", "", certs.ServerCA, certs.CombinedCRL, certs.ServerName)
		require.NoError(t, err)

		res := handshake(t, serverPresenting(leaf, intermediate, loadOneCert(t, certs.RevokedClientCert), loadOneCert(t, certs.ClientCA)), clientConfig)
		require.NoError(t, res.clientErr)
		require.NoError(t, res.serverErr)
	})

	// Revoke the intermediate CA that issued the server certificate,
	// under the root CA.
	intermediateName := strings.TrimSuffix(filepath.Base(certs.ServerCA), "-cert.pem")
	tlstest.RevokeCertAndRegenerateCRL(root, tlstest.CA, intermediateName)
	rootCRL := path.Join(root, "ca-crl.pem")

	for _, mode := range []SslMode{Required, VerifyCA, VerifyIdentity} {
		t.Run(fmt.Sprintf("in %s mode, a revoked intermediate in the chain to the configured root is rejected", mode), func(t *testing.T) {
			clientConfig, err := ClientConfig(mode, "", "", rootCA, rootCRL, certs.ServerName)
			require.NoError(t, err)

			res := handshake(t, validServer, clientConfig)
			require.ErrorContains(t, res.clientErr, "Certificate revoked: CommonName="+intermediate.Subject.CommonName)
		})
	}

	t.Run("an intermediate configured along with the root that revokes it is rejected as a trust anchor", func(t *testing.T) {
		// The CA file holds the intermediate along with the root, so
		// a chain may end at the intermediate, a trust anchor that
		// no chain checks. The root is configured too, and its CRL
		// lists the intermediate, so no chain may end there: the
		// server is rejected whether or not it presents the
		// intermediate.
		intermediatePEM, err := os.ReadFile(certs.ServerCA)
		require.NoError(t, err)
		rootPEM, err := os.ReadFile(rootCA)
		require.NoError(t, err)
		bundle := path.Join(t.TempDir(), "bundle.pem")
		require.NoError(t, os.WriteFile(bundle, append(intermediatePEM, rootPEM...), 0o600))
		clientConfig, err := ClientConfig(VerifyCA, "", "", bundle, rootCRL, certs.ServerName)
		require.NoError(t, err)

		for name, server := range map[string]*tls.Config{"presenting the intermediate": validServer, "presenting its certificate alone": leafOnlyValidServer} {
			res := handshake(t, server, clientConfig)
			require.ErrorContains(t, res.clientErr, "Certificate revoked: CommonName="+intermediate.Subject.CommonName, name)
		}
	})

	t.Run("an intermediate configured without the root that revokes it is a trust anchor that is not checked", func(t *testing.T) {
		clientConfig, err := ClientConfig(VerifyCA, "", "", certs.ServerCA, rootCRL, certs.ServerName)
		require.NoError(t, err)

		res := handshake(t, validServer, clientConfig)
		require.NoError(t, res.clientErr)
		require.NoError(t, res.serverErr)
	})
}

// TestPeerChainRoots checks what the modes that build the peer's
// chain themselves verify it against: the configured CA when there
// is one, and the system roots otherwise, resolved once when the
// configuration is built rather than on every handshake.
func TestPeerChainRoots(t *testing.T) {
	configured := x509.NewCertPool()
	roots, err := peerChainRoots(configured)
	require.NoError(t, err)
	require.Same(t, configured, roots)

	system, err := peerChainRoots(nil)
	require.NoError(t, err)
	require.NotNil(t, system)
}

// loadOneCert returns the single certificate in the PEM file.
func loadOneCert(t *testing.T, file string) *x509.Certificate {
	t.Helper()
	loaded, err := readx509Certificates(file)
	require.NoError(t, err)
	require.Len(t, loaded, 1)
	return loaded[0]
}

// TestServerTLSEnabled checks what makes a server do TLS, and that a
// CRL set for a server without TLS is refused rather than silently
// ignored. The helper only looks at whether the paths are set, so
// literal paths are enough.
func TestServerTLSEnabled(t *testing.T) {
	t.Run("nothing set does not enable TLS", func(t *testing.T) {
		enabled, err := ServerTLSEnabled("", "", "")
		require.NoError(t, err)
		require.False(t, enabled)
	})

	t.Run("a certificate and a key enable TLS", func(t *testing.T) {
		enabled, err := ServerTLSEnabled("server-cert.pem", "server-key.pem", "")
		require.NoError(t, err)
		require.True(t, enabled)
	})

	t.Run("a certificate and a key enable TLS with a CRL", func(t *testing.T) {
		enabled, err := ServerTLSEnabled("server-cert.pem", "server-key.pem", "client-crl.pem")
		require.NoError(t, err)
		require.True(t, enabled)
	})

	t.Run("a CRL without a certificate and a key is refused", func(t *testing.T) {
		_, err := ServerTLSEnabled("", "", "client-crl.pem")
		require.ErrorContains(t, err, "a CRL is configured without a certificate and a key")
	})

	t.Run("a CRL with a certificate but no key is refused", func(t *testing.T) {
		_, err := ServerTLSEnabled("server-cert.pem", "", "client-crl.pem")
		require.ErrorContains(t, err, "a CRL is configured without a certificate and a key")
	})
}

// TestTLSVersionToNumber checks that TLS 1.3, or no value, and the
// deprecated TLSv1.2 are accepted as a minimal TLS version, and that older
// versions are refused rather than silently raised. It then checks, through
// real handshakes, what a floor lowered to TLS 1.2 does: peers that support
// TLS 1.3 still negotiate it, with the post-quantum key exchange, and only
// a peer without it falls back to TLS 1.2.
func TestTLSVersionToNumber(t *testing.T) {
	for version, want := range map[string]uint16{
		"": tls.VersionTLS13, "TLSv1.3": tls.VersionTLS13, "tlsv1.3": tls.VersionTLS13,
		"TLSv1.2": tls.VersionTLS12, "tlsv1.2": tls.VersionTLS12,
	} {
		got, err := TLSVersionToNumber(version)
		require.NoError(t, err, "version %q", version)
		require.Equal(t, want, got, "version %q", version)
	}
	for _, version := range []string{"TLSv1.0", "TLSv1.1", "tlsv1.1"} {
		got, err := TLSVersionToNumber(version)
		require.ErrorContains(t, err, "is no longer supported", "version %q", version)
		require.Equal(t, uint16(tls.VersionTLS13), got, "version %q fails closed", version)
		require.Equal(t, vtrpc.Code_INVALID_ARGUMENT, vterrors.Code(err), "version %q", version)
	}
	for _, version := range []string{"TLSv1.4", "1.3", "bogus"} {
		got, err := TLSVersionToNumber(version)
		require.Equal(t, uint16(tls.VersionTLS13), got, "version %q fails closed", version)
		require.ErrorContains(t, err, "Invalid TLS version specified", "version %q", version)
		require.Equal(t, vtrpc.Code_INVALID_ARGUMENT, vterrors.Code(err), "version %q", version)
	}

	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	newServer := func(t *testing.T, minVersion, maxVersion uint16) *tls.Config {
		server, err := ServerConfig(certs.ServerCert, certs.ServerKey, "", "", certs.ServerCA)
		require.NoError(t, err)
		server.MinVersion = minVersion
		server.MaxVersion = maxVersion
		return server
	}
	newClient := func(t *testing.T, minVersion, maxVersion uint16) *tls.Config {
		client, err := ClientConfig(VerifyIdentity, "", "", certs.ServerCA, "", certs.ServerName)
		require.NoError(t, err)
		client.MinVersion = minVersion
		client.MaxVersion = maxVersion
		return client
	}
	// A MaxVersion of 0 means the newest version that Go supports.
	tests := []struct {
		name                     string
		server, client           *tls.Config
		wantVersion              uint16
		wantErr, wantPostQuantum bool
	}{{
		name:        "a server with a TLS 1.2 floor and a client with TLS 1.3",
		server:      newServer(t, tls.VersionTLS12, 0),
		client:      newClient(t, tls.VersionTLS13, 0),
		wantVersion: tls.VersionTLS13, wantPostQuantum: true,
	}, {
		name:        "a client with a TLS 1.2 floor and a server with TLS 1.3",
		server:      newServer(t, tls.VersionTLS13, 0),
		client:      newClient(t, tls.VersionTLS12, 0),
		wantVersion: tls.VersionTLS13, wantPostQuantum: true,
	}, {
		name:        "a server with a TLS 1.2 floor and a client without TLS 1.3",
		server:      newServer(t, tls.VersionTLS12, 0),
		client:      newClient(t, tls.VersionTLS12, tls.VersionTLS12),
		wantVersion: tls.VersionTLS12,
	}, {
		name:        "a client with a TLS 1.2 floor and a server without TLS 1.3",
		server:      newServer(t, tls.VersionTLS12, tls.VersionTLS12),
		client:      newClient(t, tls.VersionTLS12, 0),
		wantVersion: tls.VersionTLS12,
	}, {
		name:    "a server with the default floor and a client without TLS 1.3",
		server:  newServer(t, tls.VersionTLS13, 0),
		client:  newClient(t, tls.VersionTLS12, tls.VersionTLS12),
		wantErr: true,
	}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res := handshake(t, tt.server, tt.client)
			if tt.wantErr {
				require.Error(t, res.clientErr)
				require.Error(t, res.serverErr)
				return
			}
			require.NoError(t, res.clientErr)
			require.NoError(t, res.serverErr)
			require.Equal(t, tls.VersionName(tt.wantVersion),
				tls.VersionName(res.clientState.Version))
			if tt.wantPostQuantum {
				require.Equal(t, tls.X25519MLKEM768, res.clientState.CurveID)
			}
		})
	}
}

// TestServerConfigCRL checks the revocation of client certificates by
// a server configured with a CRL, through real TLS handshakes: on
// full and resumed handshakes, and with certificates presented beyond
// the verified chain.
func TestServerConfigCRL(t *testing.T) {
	root := t.TempDir()
	certs := tlstest.CreateClientServerCertPairs(root)

	newServerConfig := func(t *testing.T, crl string) *tls.Config {
		t.Helper()
		serverConfig, err := ServerConfig(certs.ServerCert, certs.ServerKey, certs.ClientCA, crl, certs.ServerCA)
		require.NoError(t, err)
		return serverConfig
	}
	newClientConfig := func(t *testing.T, cert, key string) *tls.Config {
		t.Helper()
		clientConfig, err := ClientConfig(VerifyIdentity, cert, key, certs.ServerCA, "", certs.ServerName)
		require.NoError(t, err)
		return clientConfig
	}

	t.Run("a CRL without a CA is refused, since no client certificate would be requested", func(t *testing.T) {
		_, err := ServerConfig(certs.ServerCert, certs.ServerKey, "", certs.ClientCRL, certs.ServerCA)
		require.ErrorContains(t, err, "a CRL is configured without a CA")
	})

	t.Run("a revoked client certificate is rejected", func(t *testing.T) {
		res := handshake(t, newServerConfig(t, certs.ClientCRL), newClientConfig(t, certs.RevokedClientCert, certs.RevokedClientKey))
		require.ErrorContains(t, res.serverErr, "Certificate revoked: CommonName="+certs.RevokedClientName)
	})

	t.Run("a client certificate that is not revoked is accepted", func(t *testing.T) {
		res := handshake(t, newServerConfig(t, certs.ClientCRL), newClientConfig(t, certs.ClientCert, certs.ClientKey))
		require.NoError(t, res.clientErr)
		require.NoError(t, res.serverErr)
	})

	for _, version := range tlsVersions {
		t.Run(fmt.Sprintf("a revoked client certificate is rejected on a resumed %s session", tls.VersionName(version)), func(t *testing.T) {
			// The session is established before the certificate is
			// revoked and then resumed against a server that has
			// since loaded the CRL. The two configurations share
			// their session ticket keys, which is what happens when
			// a server reloads its TLS configuration in place.
			var ticketKey [32]byte
			_, err := rand.Read(ticketKey[:])
			require.NoError(t, err)
			beforeRevocation := newServerConfig(t, "")
			beforeRevocation.MinVersion = version
			beforeRevocation.MaxVersion = version
			beforeRevocation.SetSessionTicketKeys([][32]byte{ticketKey})
			afterRevocation := newServerConfig(t, certs.ClientCRL)
			afterRevocation.MinVersion = version
			afterRevocation.MaxVersion = version
			afterRevocation.SetSessionTicketKeys([][32]byte{ticketKey})

			clientConfig := newClientConfig(t, certs.RevokedClientCert, certs.RevokedClientKey)
			clientConfig.MinVersion = version
			clientConfig.ClientSessionCache = tls.NewLRUClientSessionCache(1)
			resumed := recordResumption(afterRevocation)

			res := handshake(t, beforeRevocation, clientConfig)
			require.NoError(t, res.clientErr)
			require.NoError(t, res.serverErr)
			require.False(t, res.clientState.DidResume)
			require.Equal(t, version, res.clientState.Version)

			res = handshake(t, beforeRevocation, clientConfig)
			require.NoError(t, res.clientErr)
			require.NoError(t, res.serverErr)
			require.True(t, res.clientState.DidResume, "the client must resume the session for this test to be meaningful")

			res = handshake(t, afterRevocation, clientConfig)
			require.ErrorContains(t, res.serverErr, "Certificate revoked: CommonName="+certs.RevokedClientName)
			require.True(t, *resumed, "the rejected handshake must be a resumed one")
		})
	}

	// Revoke the clients' CA under the root.
	clientCA := loadOneCert(t, certs.ClientCA)
	tlstest.RevokeCertAndRegenerateCRL(root, tlstest.CA, strings.TrimSuffix(filepath.Base(certs.ClientCA), "-cert.pem"))
	rootCA := path.Join(root, "ca-cert.pem")
	rootCRL := path.Join(root, "ca-crl.pem")
	clientPresentingItsCA := func(t *testing.T) *tls.Config {
		t.Helper()
		clientConfig := newClientConfig(t, certs.ClientCert, certs.ClientKey)
		clientConfig.Certificates = []tls.Certificate{{
			Certificate: [][]byte{loadOneCert(t, certs.ClientCert).Raw, clientCA.Raw},
			PrivateKey:  clientConfig.Certificates[0].PrivateKey,
		}}
		return clientConfig
	}

	t.Run("a revoked intermediate in the chain to the configured root is rejected", func(t *testing.T) {
		serverConfig, err := ServerConfig(certs.ServerCert, certs.ServerKey, rootCA, rootCRL, certs.ServerCA)
		require.NoError(t, err)

		res := handshake(t, serverConfig, clientPresentingItsCA(t))
		require.ErrorContains(t, res.serverErr, "Certificate revoked: CommonName="+clientCA.Subject.CommonName)
	})

	t.Run("a configured intermediate that the configured root's CRL revokes ends no chain", func(t *testing.T) {
		// The server trusts the root and the clients' CA, so a
		// client's chain may end at either; the root's CRL revokes
		// the clients' CA, so a chain ending there is rejected too,
		// whether or not the client presents the CA.
		rootPEM, err := os.ReadFile(rootCA)
		require.NoError(t, err)
		clientCAPEM, err := os.ReadFile(certs.ClientCA)
		require.NoError(t, err)
		bundle := path.Join(t.TempDir(), "bundle.pem")
		require.NoError(t, os.WriteFile(bundle, append(clientCAPEM, rootPEM...), 0o600))
		serverConfig, err := ServerConfig(certs.ServerCert, certs.ServerKey, bundle, rootCRL, certs.ServerCA)
		require.NoError(t, err)

		for name, client := range map[string]*tls.Config{"presenting the CA": clientPresentingItsCA(t), "presenting its certificate alone": newClientConfig(t, certs.ClientCert, certs.ClientKey)} {
			res := handshake(t, serverConfig, client)
			require.ErrorContains(t, res.serverErr, "Certificate revoked: CommonName="+clientCA.Subject.CommonName, name)
		}
	})

	t.Run("the trust anchor is not checked against the CRL of its own issuer", func(t *testing.T) {
		// The server trusts the clients' CA alone, so it is the
		// anchor of every client's chain, trusted as configured: the
		// root's CRL, which revokes it, is not held against it, even
		// when the client presents the CA.
		rootCRLPEM, err := os.ReadFile(rootCRL)
		require.NoError(t, err)
		clientCRLPEM, err := os.ReadFile(certs.ClientCRL)
		require.NoError(t, err)
		bothCRLs := path.Join(t.TempDir(), "both-crl.pem")
		require.NoError(t, os.WriteFile(bothCRLs, append(clientCRLPEM, rootCRLPEM...), 0o600))

		res := handshake(t, newServerConfig(t, bothCRLs), clientPresentingItsCA(t))
		require.NoError(t, res.serverErr)
		require.NoError(t, res.clientErr)
	})

	t.Run("certificates presented beyond the verified chain are ignored", func(t *testing.T) {
		// The client presents, after its own chain, a certificate
		// that the server's CRLs revoke along with that certificate's
		// issuer. Neither takes part in verifying the client, so
		// neither is inspected.
		serverConfig, err := ServerConfig(certs.ServerCert, certs.ServerKey, certs.ClientCA, certs.CombinedCRL, certs.ServerCA)
		require.NoError(t, err)
		clientConfig := newClientConfig(t, certs.ClientCert, certs.ClientKey)
		clientConfig.Certificates = []tls.Certificate{{
			Certificate: [][]byte{
				loadOneCert(t, certs.ClientCert).Raw,
				loadOneCert(t, certs.RevokedServerCert).Raw,
				loadOneCert(t, certs.ServerCA).Raw,
			},
			PrivateKey: clientConfig.Certificates[0].PrivateKey,
		}}

		res := handshake(t, serverConfig, clientConfig)
		require.NoError(t, res.serverErr)
		require.NoError(t, res.clientErr)
	})
}

// TestCRLCheckerVerifiedChains checks that the certificates of a
// verified chain, but the trust anchor it ends at, are checked
// against the CRLs of their issuer, the next certificate of the
// chain, and that the certificates a peer presents are not checked
// on their own.
func TestCRLCheckerVerifiedChains(t *testing.T) {
	root := t.TempDir()
	certs := tlstest.CreateClientServerCertPairs(root)

	// Revoke the intermediate CA that issued the server certificate,
	// under the root CA that issued the intermediate.
	intermediateName := strings.TrimSuffix(filepath.Base(certs.ServerCA), "-cert.pem")
	tlstest.RevokeCertAndRegenerateCRL(root, tlstest.CA, intermediateName)
	rootCA := path.Join(root, "ca-cert.pem")
	rootCRL := path.Join(root, "ca-crl.pem")

	leaf := loadOneCert(t, certs.ServerCert)
	intermediate := loadOneCert(t, certs.ServerCA)
	rootCert := loadOneCert(t, rootCA)

	checker, err := newCRLChecker(rootCRL, rootCA)
	require.NoError(t, err)

	t.Run("a revoked certificate below the anchor is rejected", func(t *testing.T) {
		err := checker.check([][]*x509.Certificate{{leaf, intermediate, rootCert}})
		require.ErrorContains(t, err, "Certificate revoked: CommonName="+intermediate.Subject.CommonName)
	})

	t.Run("the anchor is not checked", func(t *testing.T) {
		err := checker.check([][]*x509.Certificate{{leaf, intermediate}})
		require.NoError(t, err)
	})

	t.Run("the certificates a peer presents are not checked on their own", func(t *testing.T) {
		err := checker.verifyConnection(tls.ConnectionState{PeerCertificates: []*x509.Certificate{intermediate, rootCert}})
		require.NoError(t, err)
	})

	t.Run("a configured anchor issued under a revoked configured CA ends no chain", func(t *testing.T) {
		// The CA file holds the root, the intermediate the root's
		// CRL revokes, and a CA certificate issued by that
		// intermediate: a chain ending at the last one is rejected
		// too, whether or not the peer presents the intermediate.
		keyPair, err := tls.LoadX509KeyPair(certs.ServerCA, strings.TrimSuffix(certs.ServerCA, "-cert.pem")+"-key.pem")
		require.NoError(t, err)
		subCAKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		require.NoError(t, err)
		subCADER, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
			SerialNumber:          big.NewInt(1 << 40),
			Subject:               pkix.Name{CommonName: "Sub CA"},
			NotBefore:             time.Now().Add(-time.Hour),
			NotAfter:              time.Now().Add(time.Hour),
			IsCA:                  true,
			BasicConstraintsValid: true,
			KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		}, intermediate, &subCAKey.PublicKey, keyPair.PrivateKey)
		require.NoError(t, err)
		subCA, err := x509.ParseCertificate(subCADER)
		require.NoError(t, err)
		subLeaf := signedLeaf(t, subCA, subCAKey, 1<<41, "sub.example.com")
		intermediatePEM, err := os.ReadFile(certs.ServerCA)
		require.NoError(t, err)
		rootPEM, err := os.ReadFile(rootCA)
		require.NoError(t, err)
		bundle := path.Join(t.TempDir(), "bundle.pem")
		require.NoError(t, os.WriteFile(bundle, slices.Concat(rootPEM, intermediatePEM, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: subCA.Raw})), 0o600))
		checker, err := newCRLChecker(rootCRL, bundle)
		require.NoError(t, err)

		err = checker.check([][]*x509.Certificate{{subLeaf, subCA}})
		require.ErrorContains(t, err, "Certificate revoked: CommonName="+intermediate.Subject.CommonName)
		err = checker.check([][]*x509.Certificate{{subLeaf, subCA}, {subLeaf, subCA, intermediate}, {subLeaf, subCA, intermediate, rootCert}})
		require.ErrorContains(t, err, "Certificate revoked: CommonName="+intermediate.Subject.CommonName)
	})

	t.Run("a configured anchor that its configured issuer's CRL revokes ends no chain", func(t *testing.T) {
		// The anchor's issuer is beyond the chain, but when both are
		// configured the checker holds the issuer and its CRL, with
		// no part for the peer in it.
		intermediatePEM, err := os.ReadFile(certs.ServerCA)
		require.NoError(t, err)
		rootPEM, err := os.ReadFile(rootCA)
		require.NoError(t, err)
		bundle := path.Join(t.TempDir(), "bundle.pem")
		require.NoError(t, os.WriteFile(bundle, append(intermediatePEM, rootPEM...), 0o600))
		checker, err := newCRLChecker(rootCRL, bundle)
		require.NoError(t, err)

		err = checker.check([][]*x509.Certificate{{leaf, intermediate}})
		require.ErrorContains(t, err, "Certificate revoked: CommonName="+intermediate.Subject.CommonName)
		err = checker.check([][]*x509.Certificate{{leaf, intermediate}, {leaf, intermediate, rootCert}})
		require.ErrorContains(t, err, "Certificate revoked: CommonName="+intermediate.Subject.CommonName)
	})
}

// TestCRLCheckerBindsChainIssuersOnce checks that the CRLs of an
// issuer that is not configured but found in a verified chain, such
// as an intermediate the peer presents while the CA file holds the
// root, are bound on first sight and kept, and that later handshakes
// through that issuer read what was kept rather than bind again.
func TestCRLCheckerBindsChainIssuersOnce(t *testing.T) {
	root := t.TempDir()
	certs := tlstest.CreateClientServerCertPairs(root)
	rootCert := loadOneCert(t, path.Join(root, "ca-cert.pem"))
	intermediate := loadOneCert(t, certs.ServerCA)
	leaf := loadOneCert(t, certs.ServerCert)
	chain := [][]*x509.Certificate{{leaf, intermediate, rootCert}}
	checker, err := newCRLChecker(certs.ServerCRL, path.Join(root, "ca-cert.pem"))
	require.NoError(t, err)
	_, cached := checker.bound.Load(string(intermediate.Raw))
	require.False(t, cached)

	require.NoError(t, checker.check(chain))
	_, cached = checker.bound.Load(string(intermediate.Raw))
	require.True(t, cached, "the intermediate's CRLs were not kept")
	_, cached = checker.bound.Load(string(rootCert.Raw))
	require.False(t, cached, "the configured root is bound when the checker is built, not here")

	// What was kept is what later connections read: a binding put
	// in its place decides them.
	checker.bound.Store(string(intermediate.Raw), crlBinding{err: errors.New("the kept binding")})
	err = checker.check(chain)
	require.ErrorContains(t, err, "cannot check the revocation of certificate CommonName="+certs.ServerName+": the kept binding")
}

// TestCRLCheckerRejectedChainsLeaveNoBindings checks that a chain
// rejected for a revoked CA certificate leaves no binding behind for
// the certificates below it: whoever holds the key of a revoked
// intermediate can mint any number of CA certificates under it, each
// of which Go verifies, and each would otherwise be bound and kept
// for the life of the configuration before the chain is rejected.
func TestCRLCheckerRejectedChainsLeaveNoBindings(t *testing.T) {
	root := t.TempDir()
	certs := tlstest.CreateClientServerCertPairs(root)
	tlstest.RevokeCertAndRegenerateCRL(root, tlstest.CA, strings.TrimSuffix(filepath.Base(certs.ServerCA), "-cert.pem"))
	rootCert := loadOneCert(t, path.Join(root, "ca-cert.pem"))
	intermediate := loadOneCert(t, certs.ServerCA)
	keyPair, err := tls.LoadX509KeyPair(certs.ServerCA, strings.TrimSuffix(certs.ServerCA, "-cert.pem")+"-key.pem")
	require.NoError(t, err)
	intermediateKey := keyPair.PrivateKey.(*ecdsa.PrivateKey)
	checker, err := newCRLChecker(path.Join(root, "ca-crl.pem"), path.Join(root, "ca-cert.pem"))
	require.NoError(t, err)

	for i := range 20 {
		subCAKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		require.NoError(t, err)
		subCADER, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
			// Well clear of the serial numbers the fixture hands out,
			// which grow with every fixture the process creates.
			SerialNumber:          big.NewInt(1<<40 + int64(i)),
			Subject:               pkix.Name{CommonName: fmt.Sprintf("Sub CA %d", i)},
			NotBefore:             time.Now().Add(-time.Hour),
			NotAfter:              time.Now().Add(time.Hour),
			IsCA:                  true,
			BasicConstraintsValid: true,
			KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		}, intermediate, &subCAKey.PublicKey, intermediateKey)
		require.NoError(t, err)
		subCA, err := x509.ParseCertificate(subCADER)
		require.NoError(t, err)
		leaf := signedLeaf(t, subCA, subCAKey, 1<<41+int64(i), fmt.Sprintf("leaf%d.example.com", i))

		err = checker.check([][]*x509.Certificate{{leaf, subCA, intermediate, rootCert}})
		require.ErrorContains(t, err, "Certificate revoked: CommonName="+intermediate.Subject.CommonName)
	}
	bindings := 0
	checker.bound.Range(func(any, any) bool { bindings++; return true })
	require.Zero(t, bindings, "the rejected chains left bindings behind")
}

// TestCRLCheckerBoundsTheBindings checks that the bindings kept for
// the issuers found in verified chains are bounded in number: a peer
// that holds the key of a permitted intermediate can present a CA
// certificate minted under it on every connection, each of which Go
// verifies, and none of which may be kept for the life of the
// configuration once enough are.
func TestCRLCheckerBoundsTheBindings(t *testing.T) {
	root := t.TempDir()
	certs := tlstest.CreateClientServerCertPairs(root)
	rootCert := loadOneCert(t, path.Join(root, "ca-cert.pem"))
	intermediate := loadOneCert(t, certs.ServerCA)
	keyPair, err := tls.LoadX509KeyPair(certs.ServerCA, strings.TrimSuffix(certs.ServerCA, "-cert.pem")+"-key.pem")
	require.NoError(t, err)
	intermediateKey := keyPair.PrivateKey.(*ecdsa.PrivateKey)
	checker, err := newCRLChecker(certs.ServerCRL, path.Join(root, "ca-cert.pem"))
	require.NoError(t, err)

	subCAKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	for i := range maxBoundIssuers + 5 {
		subCADER, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
			// Well clear of the serial numbers the fixture hands out,
			// which grow with every fixture the process creates.
			SerialNumber:          big.NewInt(1<<40 + int64(i)),
			Subject:               pkix.Name{CommonName: fmt.Sprintf("Sub CA %d", i)},
			NotBefore:             time.Now().Add(-time.Hour),
			NotAfter:              time.Now().Add(time.Hour),
			IsCA:                  true,
			BasicConstraintsValid: true,
			KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		}, intermediate, &subCAKey.PublicKey, intermediateKey)
		require.NoError(t, err)
		subCA, err := x509.ParseCertificate(subCADER)
		require.NoError(t, err)
		leaf := signedLeaf(t, subCA, subCAKey, 1<<41+int64(i), fmt.Sprintf("leaf%d.example.com", i))

		require.NoError(t, checker.check([][]*x509.Certificate{{leaf, subCA, intermediate, rootCert}}))
	}
	bindings := 0
	checker.bound.Range(func(any, any) bool { bindings++; return true })
	require.LessOrEqual(t, bindings, maxBoundIssuers)
	require.Positive(t, bindings)

	t.Run("connections at once do not overshoot the bound", func(t *testing.T) {
		// One slot is left, and many handshakes race for it.
		checker, err := newCRLChecker(certs.ServerCRL, path.Join(root, "ca-cert.pem"))
		require.NoError(t, err)
		checker.boundIssuers.Store(maxBoundIssuers - 1)
		const handshakes = 200
		issuers := make([]*x509.Certificate, 0, handshakes)
		for i := range handshakes {
			der, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
				SerialNumber:          big.NewInt(1<<42 + int64(i)),
				Subject:               pkix.Name{CommonName: fmt.Sprintf("Racing Sub CA %d", i)},
				NotBefore:             time.Now().Add(-time.Hour),
				NotAfter:              time.Now().Add(time.Hour),
				IsCA:                  true,
				BasicConstraintsValid: true,
				KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
			}, intermediate, &subCAKey.PublicKey, intermediateKey)
			require.NoError(t, err)
			issuer, err := x509.ParseCertificate(der)
			require.NoError(t, err)
			issuers = append(issuers, issuer)
		}

		start := make(chan struct{})
		var wg sync.WaitGroup
		for _, issuer := range issuers {
			wg.Go(func() {
				<-start
				_, err := checker.crlsOf(issuer)
				require.NoError(t, err)
			})
		}
		close(start)
		wg.Wait()
		bindings := 0
		checker.bound.Range(func(any, any) bool { bindings++; return true })
		require.LessOrEqual(t, bindings, 1, "more bindings were kept than slots were left")
		require.LessOrEqual(t, checker.boundIssuers.Load(), int64(maxBoundIssuers))
	})
}

// selfSignedCA returns a self-signed CA certificate and its key, with
// the given serial number and common name, or with rawSubject as its
// subject when it is set.
func selfSignedCA(t *testing.T, serial int64, commonName string, rawSubject []byte) (*x509.Certificate, *ecdsa.PrivateKey) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(serial),
		Subject:               pkix.Name{CommonName: commonName},
		RawSubject:            rawSubject,
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return cert, key
}

// TestCRLCheckerIssuersSharingASubject checks that a CRL from a CA is
// not held against the certificates of another CA that carries the
// same subject with a different key, as a re-keyed CA and its
// predecessor do: the CRL's authority key identifier names the key
// that signed it.
func TestCRLCheckerIssuersSharingASubject(t *testing.T) {
	root := t.TempDir()
	tlstest.CreateCA(root)
	tlstest.CreateIntermediateCA(root, tlstest.CA, "01", "old-ca", "Shared CA")
	tlstest.CreateIntermediateCA(root, tlstest.CA, "02", "new-ca", "Shared CA")
	tlstest.CreateSignedCert(root, "old-ca", "03", "old-leaf", "old.example.com")
	tlstest.CreateCRL(root, "new-ca")
	rootCert := loadOneCert(t, path.Join(root, "ca-cert.pem"))
	oldCA := loadOneCert(t, path.Join(root, "old-ca-cert.pem"))
	newCA := loadOneCert(t, path.Join(root, "new-ca-cert.pem"))
	oldLeaf := loadOneCert(t, path.Join(root, "old-leaf-cert.pem"))
	require.Equal(t, oldCA.RawSubject, newCA.RawSubject)
	require.NotEqual(t, oldCA.PublicKey, newCA.PublicKey)

	// Both CAs are configured, but only the new one has a CRL.
	oldPEM, err := os.ReadFile(path.Join(root, "old-ca-cert.pem"))
	require.NoError(t, err)
	newPEM, err := os.ReadFile(path.Join(root, "new-ca-cert.pem"))
	require.NoError(t, err)
	bundle := path.Join(root, "shared-ca-bundle.pem")
	require.NoError(t, os.WriteFile(bundle, append(oldPEM, newPEM...), 0o600))
	checker, err := newCRLChecker(path.Join(root, "new-ca-crl.pem"), bundle)
	require.NoError(t, err)

	err = checker.check([][]*x509.Certificate{{oldLeaf, oldCA, rootCert}})
	require.NoError(t, err)

	t.Run("the CRLs of both CAs apply, each to the certificates of its own", func(t *testing.T) {
		// The old CA revokes its leaf; the new CA's CRL, under the
		// same name and with a higher number, revokes a leaf of its
		// own and must not supersede the old CA's CRL.
		tlstest.RevokeCertAndRegenerateCRL(root, "old-ca", "old-leaf")
		tlstest.CreateSignedCert(root, "new-ca", "04", "new-leaf", "new.example.com")
		tlstest.RevokeCertAndRegenerateCRL(root, "new-ca", "new-leaf")
		tlstest.RevokeCertAndRegenerateCRL(root, "new-ca", "new-leaf")
		oldCRL, err := os.ReadFile(path.Join(root, "old-ca-crl.pem"))
		require.NoError(t, err)
		newCRL, err := os.ReadFile(path.Join(root, "new-ca-crl.pem"))
		require.NoError(t, err)
		require.Positive(t, loadOneCRL(t, path.Join(root, "new-ca-crl.pem")).Number.Cmp(loadOneCRL(t, path.Join(root, "old-ca-crl.pem")).Number), "the new CA's CRL must be the newer one by number for this test to be meaningful")
		bothCRLs := path.Join(t.TempDir(), "both-crl.pem")
		require.NoError(t, os.WriteFile(bothCRLs, append(newCRL, oldCRL...), 0o600))
		checker, err := newCRLChecker(bothCRLs, bundle)
		require.NoError(t, err)

		err = checker.check([][]*x509.Certificate{{oldLeaf, oldCA, rootCert}})
		require.ErrorContains(t, err, "Certificate revoked: CommonName=old.example.com")
		newLeaf := loadOneCert(t, path.Join(root, "new-leaf-cert.pem"))
		err = checker.check([][]*x509.Certificate{{newLeaf, newCA, rootCert}})
		require.ErrorContains(t, err, "Certificate revoked: CommonName=new.example.com")
	})
}

// TestNewCRLCheckerDeltaCRL checks that a delta CRL is refused: the
// checker applies each CRL on its own, and a delta CRL's entries only
// make sense together with the base CRL it amends, an entry that
// takes a certificate off hold included.
func TestNewCRLCheckerDeltaCRL(t *testing.T) {
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	ca := loadOneCert(t, certs.ServerCA)
	keyPair, err := tls.LoadX509KeyPair(certs.ServerCA, strings.TrimSuffix(certs.ServerCA, "-cert.pem")+"-key.pem")
	require.NoError(t, err)
	baseNumber, err := asn1.Marshal(1)
	require.NoError(t, err)
	der, err := x509.CreateRevocationList(rand.Reader, &x509.RevocationList{
		Number:          big.NewInt(2),
		ThisUpdate:      time.Now().Add(-time.Hour),
		NextUpdate:      time.Now().Add(time.Hour),
		ExtraExtensions: []pkix.Extension{{Id: asn1.ObjectIdentifier{2, 5, 29, 27}, Critical: true, Value: baseNumber}},
	}, ca, keyPair.PrivateKey.(crypto.Signer))
	require.NoError(t, err)

	_, err = newCRLChecker(crlFile(t, der), certs.ServerCA)
	require.ErrorContains(t, err, "delta CRLs are not supported")
}

// crlFile writes a DER encoded CRL to a PEM file and returns its path.
func crlFile(t *testing.T, der []byte) string {
	t.Helper()
	file := path.Join(t.TempDir(), "crl.pem")
	require.NoError(t, os.WriteFile(file, pem.EncodeToMemory(&pem.Block{Type: "X509 CRL", Bytes: der}), 0o600))
	return file
}

// TestCRLCheckerCRLThatCannotBeValidated checks that a CRL from the
// issuer that cannot be validated fails closed rather than passing for
// the CRL of another CA under the same name: one signed with an
// algorithm that Go cannot verify is refused when it is loaded, and
// one whose signature does not verify is refused when its issuer is
// configured, and rejects the connection when its issuer is only in
// the chain.
func TestCRLCheckerCRLThatCannotBeValidated(t *testing.T) {
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	ca := loadOneCert(t, certs.ServerCA)
	keyPair, err := tls.LoadX509KeyPair(certs.ServerCA, strings.TrimSuffix(certs.ServerCA, "-cert.pem")+"-key.pem")
	require.NoError(t, err)
	leaf := loadOneCert(t, certs.ServerCert)
	template := &x509.RevocationList{Number: big.NewInt(1), ThisUpdate: time.Now().Add(-time.Hour), NextUpdate: time.Now().Add(time.Hour)}
	validDER, err := x509.CreateRevocationList(rand.Reader, template, ca, keyPair.PrivateKey.(crypto.Signer))
	require.NoError(t, err)

	t.Run("a CRL signed with an unsupported algorithm is refused", func(t *testing.T) {
		// The signature algorithm, ecdsa-with-SHA256, is rewritten,
		// inside and outside the signed part, to an identifier that
		// Go does not know.
		ecdsaWithSHA256 := mustMarshal(t, pkix.AlgorithmIdentifier{Algorithm: asn1.ObjectIdentifier{1, 2, 840, 10045, 4, 3, 2}})
		require.Equal(t, 2, bytes.Count(validDER, ecdsaWithSHA256))
		unknownAlgorithm := slices.Clone(ecdsaWithSHA256)
		unknownAlgorithm[len(unknownAlgorithm)-1] = 0x09
		unsupportedDER := bytes.ReplaceAll(validDER, ecdsaWithSHA256, unknownAlgorithm)
		unsupported, err := x509.ParseRevocationList(unsupportedDER)
		require.NoError(t, err)
		require.Equal(t, x509.UnknownSignatureAlgorithm, unsupported.SignatureAlgorithm)

		_, err = newCRLChecker(crlFile(t, unsupportedDER), "")
		require.ErrorContains(t, err, "cannot be validated")
	})

	corruptDER := slices.Clone(validDER)
	corruptDER[len(corruptDER)-1] ^= 0xff
	corrupt, err := x509.ParseRevocationList(corruptDER)
	require.NoError(t, err)
	require.Equal(t, ca.SubjectKeyId, corrupt.AuthorityKeyId)

	t.Run("a CRL whose signature does not verify is refused when its issuer is configured", func(t *testing.T) {
		_, err := newCRLChecker(crlFile(t, corruptDER), certs.ServerCA)
		require.ErrorContains(t, err, "its signature does not verify")
	})

	t.Run("a CRL whose signature does not verify rejects the connection when its issuer is only in the chain", func(t *testing.T) {
		checker, err := newCRLChecker(crlFile(t, corruptDER), "")
		require.NoError(t, err)

		err = checker.check([][]*x509.Certificate{{leaf, ca}})
		require.ErrorContains(t, err, "cannot check the revocation of certificate CommonName="+certs.ServerName+": the CRL from issuer "+ca.Subject.CommonName+" cannot be validated: its signature does not verify")
	})
}

// TestNewCRLCheckerIndirectCRL checks that an indirect CRL is refused:
// its entries may belong to other issuers than the CRL's, which the
// checker, keying every CRL by its issuer, cannot tell.
func TestNewCRLCheckerIndirectCRL(t *testing.T) {
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	ca := loadOneCert(t, certs.ServerCA)
	keyPair, err := tls.LoadX509KeyPair(certs.ServerCA, strings.TrimSuffix(certs.ServerCA, "-cert.pem")+"-key.pem")
	require.NoError(t, err)
	distributionPoint, err := asn1.Marshal(struct {
		IndirectCRL bool `asn1:"tag:4,optional"`
	}{IndirectCRL: true})
	require.NoError(t, err)
	der, err := x509.CreateRevocationList(rand.Reader, &x509.RevocationList{
		Number:          big.NewInt(1),
		ThisUpdate:      time.Now().Add(-time.Hour),
		NextUpdate:      time.Now().Add(time.Hour),
		ExtraExtensions: []pkix.Extension{{Id: asn1.ObjectIdentifier{2, 5, 29, 28}, Critical: true, Value: distributionPoint}},
	}, ca, keyPair.PrivateKey.(crypto.Signer))
	require.NoError(t, err)

	_, err = newCRLChecker(crlFile(t, der), certs.ServerCA)
	require.ErrorContains(t, err, "indirect CRLs are not supported")
}

// TestCRLCheckerNewestCompleteCRL checks that of several complete CRLs
// from one issuer, the newest one alone applies: a certificate that an
// older one lists and the newest one dropped, as one taken off hold,
// is not revoked, while one the newest lists is.
func TestCRLCheckerNewestCompleteCRL(t *testing.T) {
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	ca := loadOneCert(t, certs.ServerCA)
	keyPair, err := tls.LoadX509KeyPair(certs.ServerCA, strings.TrimSuffix(certs.ServerCA, "-cert.pem")+"-key.pem")
	require.NoError(t, err)
	leaf := loadOneCert(t, certs.ServerCert)
	chain := [][]*x509.Certificate{{leaf, ca}}
	completeCRL := func(number int64, issued time.Time, serials ...*big.Int) []byte {
		template := &x509.RevocationList{Number: big.NewInt(number), ThisUpdate: issued, NextUpdate: issued.Add(24 * time.Hour)}
		for _, serial := range serials {
			template.RevokedCertificateEntries = append(template.RevokedCertificateEntries, x509.RevocationListEntry{SerialNumber: serial, RevocationTime: issued})
		}
		der, err := x509.CreateRevocationList(rand.Reader, template, ca, keyPair.PrivateKey.(crypto.Signer))
		require.NoError(t, err)
		return der
	}
	older := time.Now().Add(-2 * time.Hour)
	newer := time.Now().Add(-time.Hour)
	holdThenReleased := []struct {
		name string
		file string
	}{
		{"older first", crlsFile(t, completeCRL(1, older, leaf.SerialNumber), completeCRL(2, newer))},
		{"newer first", crlsFile(t, completeCRL(2, newer), completeCRL(1, older, leaf.SerialNumber))},
	}
	for _, tc := range holdThenReleased {
		t.Run("a certificate the newest CRL dropped is not revoked, "+tc.name, func(t *testing.T) {
			checker, err := newCRLChecker(tc.file, certs.ServerCA)
			require.NoError(t, err)
			require.NoError(t, checker.check(chain))
		})
	}

	t.Run("a certificate the newest CRL lists is revoked", func(t *testing.T) {
		checker, err := newCRLChecker(crlsFile(t, completeCRL(1, older), completeCRL(2, newer, leaf.SerialNumber)), certs.ServerCA)
		require.NoError(t, err)
		err = checker.check(chain)
		require.ErrorContains(t, err, "Certificate revoked: CommonName="+certs.ServerName)
	})

	// Two CRLs with the same number, issued at the same time, are
	// neither newer than the other, and both apply, whichever comes
	// first in the file.
	tied := []struct {
		name string
		file string
	}{
		{"listing first", crlsFile(t, completeCRL(3, newer, leaf.SerialNumber), completeCRL(3, newer))},
		{"listing second", crlsFile(t, completeCRL(3, newer), completeCRL(3, newer, leaf.SerialNumber))},
	}
	for _, tc := range tied {
		t.Run("a certificate that one of two CRLs of the same version lists is revoked, "+tc.name, func(t *testing.T) {
			checker, err := newCRLChecker(tc.file, certs.ServerCA)
			require.NoError(t, err)
			err = checker.check(chain)
			require.ErrorContains(t, err, "Certificate revoked: CommonName="+certs.ServerName)
		})
	}
}

// crlsFile writes the DER encoded CRLs to one PEM file and returns
// its path.
func crlsFile(t *testing.T, crls ...[]byte) string {
	t.Helper()
	var content []byte
	for _, der := range crls {
		content = append(content, pem.EncodeToMemory(&pem.Block{Type: "X509 CRL", Bytes: der})...)
	}
	file := path.Join(t.TempDir(), "crls.pem")
	require.NoError(t, os.WriteFile(file, content, 0o600))
	return file
}

// TestCRLCheckerPartitionedCRLs checks that the CRLs of one issuer
// that its issuing distribution point partitions, one per
// distribution point, each apply, and that a newer one supersedes
// the older one of its own partition alone.
func TestCRLCheckerPartitionedCRLs(t *testing.T) {
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	ca := loadOneCert(t, certs.ServerCA)
	keyPair, err := tls.LoadX509KeyPair(certs.ServerCA, strings.TrimSuffix(certs.ServerCA, "-cert.pem")+"-key.pem")
	require.NoError(t, err)
	leaf := loadOneCert(t, certs.ServerCert)
	chain := [][]*x509.Certificate{{leaf, ca}}
	partition := func(number int64, distributionPoint int, serials ...*big.Int) []byte {
		return partitionCRL(t, ca, keyPair.PrivateKey.(crypto.Signer), number, distributionPoint, serials...)
	}

	t.Run("every partition applies", func(t *testing.T) {
		checker, err := newCRLChecker(crlsFile(t, partition(1, 0), partition(1, 1, leaf.SerialNumber)), certs.ServerCA)
		require.NoError(t, err)
		err = checker.check(chain)
		require.ErrorContains(t, err, "Certificate revoked: CommonName="+certs.ServerName)
	})

	t.Run("a newer partition supersedes the older one of its own distribution point alone", func(t *testing.T) {
		checker, err := newCRLChecker(crlsFile(t, partition(1, 0, leaf.SerialNumber), partition(2, 0), partition(1, 1, big.NewInt(42))), certs.ServerCA)
		require.NoError(t, err)
		require.NoError(t, checker.check(chain))
	})
}

// partitionCRL DER encodes a CRL from ca with the given number,
// scoped by its issuing distribution point to the distribution point
// of the given index, revoking the given serial numbers.
func partitionCRL(t *testing.T, ca *x509.Certificate, key crypto.Signer, number int64, distributionPoint int, serials ...*big.Int) []byte {
	t.Helper()
	uri := mustMarshal(t, asn1.RawValue{Class: asn1.ClassContextSpecific, Tag: 6, Bytes: fmt.Appendf(nil, "http://crl.example.com/%d", distributionPoint)})
	fullName := mustMarshal(t, asn1.RawValue{Class: asn1.ClassContextSpecific, Tag: 0, IsCompound: true, Bytes: uri})
	scope := mustMarshal(t, struct{ DistributionPoint asn1.RawValue }{asn1.RawValue{Class: asn1.ClassContextSpecific, Tag: 0, IsCompound: true, Bytes: fullName}})
	template := &x509.RevocationList{
		Number:          big.NewInt(number),
		ThisUpdate:      time.Now().Add(-time.Duration(number) * time.Hour),
		NextUpdate:      time.Now().Add(time.Hour),
		ExtraExtensions: []pkix.Extension{{Id: asn1.ObjectIdentifier{2, 5, 29, 28}, Critical: true, Value: scope}},
	}
	for _, serial := range serials {
		template.RevokedCertificateEntries = append(template.RevokedCertificateEntries, x509.RevocationListEntry{SerialNumber: serial, RevocationTime: template.ThisUpdate})
	}
	der, err := x509.CreateRevocationList(rand.Reader, template, ca, key)
	require.NoError(t, err)
	return der
}

// TestNewCRLCheckerWarnsOncePerRevokedAnchor checks that a configured
// CA certificate revoked by its configured issuer's CRL is warned
// about once: not once per CRL of the issuer that lists it, and not
// again when the checker is built again for the same configuration,
// which the MySQL client does for every connection.
func TestNewCRLCheckerWarnsOncePerRevokedAnchor(t *testing.T) {
	warnings := atomic.Int32{}
	warn := log.Warn
	log.Warn = func(string, ...slog.Attr) { warnings.Add(1) }
	t.Cleanup(func() { log.Warn = warn })

	root := t.TempDir()
	certs := tlstest.CreateClientServerCertPairs(root)
	rootCert := loadOneCert(t, path.Join(root, "ca-cert.pem"))
	rootKeyPair, err := tls.LoadX509KeyPair(path.Join(root, "ca-cert.pem"), path.Join(root, "ca-key.pem"))
	require.NoError(t, err)
	intermediate := loadOneCert(t, certs.ServerCA)
	// Both partitions of the root's CRL list the intermediate.
	crls := crlsFile(t,
		partitionCRL(t, rootCert, rootKeyPair.PrivateKey.(crypto.Signer), 1, 0, intermediate.SerialNumber),
		partitionCRL(t, rootCert, rootKeyPair.PrivateKey.(crypto.Signer), 1, 1, intermediate.SerialNumber),
	)
	intermediatePEM, err := os.ReadFile(certs.ServerCA)
	require.NoError(t, err)
	bundle := path.Join(t.TempDir(), "bundle.pem")
	require.NoError(t, os.WriteFile(bundle, append(intermediatePEM, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: rootCert.Raw})...), 0o600))

	for range 2 {
		checker, err := newCRLChecker(crls, bundle)
		require.NoError(t, err)
		require.Contains(t, checker.revokedAnchors, string(intermediate.Raw))
	}
	require.EqualValues(t, 1, warnings.Load())
}

// TestCRLCheckerCAThatMayNotSignCRLs checks that a CRL that the key
// of a CA certificate signed while the certificate is not allowed to
// sign CRLs, for want of the cRLSign key usage, fails closed: the
// configuration is refused when the CA is configured, and the
// connection is rejected when the CA is only in the chain.
func TestCRLCheckerCAThatMayNotSignCRLs(t *testing.T) {
	// The CA may sign certificates but not CRLs; a copy of it that
	// may is what signs the CRL, with the same key.
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "No CRL Signing CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	require.NoError(t, err)
	ca, err := x509.ParseCertificate(caDER)
	require.NoError(t, err)
	caFile := path.Join(t.TempDir(), "ca-cert.pem")
	require.NoError(t, os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.Raw}), 0o600))
	leaf := signedLeaf(t, ca, caKey, 2, "leaf.example.com")

	crlSigner := *ca
	crlSigner.KeyUsage |= x509.KeyUsageCRLSign
	crlDER, err := x509.CreateRevocationList(rand.Reader, &x509.RevocationList{
		Number:     big.NewInt(1),
		ThisUpdate: time.Now().Add(-time.Hour),
		NextUpdate: time.Now().Add(time.Hour),
	}, &crlSigner, caKey)
	require.NoError(t, err)
	crl := crlFile(t, crlDER)
	notAllowed := "the CRL from issuer No CRL Signing CA cannot be validated: the certificate of that issuer is not allowed to sign CRLs"

	t.Run("with the CA configured, the configuration is refused", func(t *testing.T) {
		_, err := newCRLChecker(crl, caFile)
		require.ErrorContains(t, err, notAllowed)
	})

	t.Run("with the CA only in the chain, the connection is rejected", func(t *testing.T) {
		checker, err := newCRLChecker(crl, "")
		require.NoError(t, err)

		err = checker.check([][]*x509.Certificate{{leaf, ca}})
		require.ErrorContains(t, err, "cannot check the revocation of certificate CommonName=leaf.example.com: "+notAllowed)
	})
}

// signedLeaf returns an end-entity certificate with the given serial
// number and common name, issued by ca with its key.
func signedLeaf(t *testing.T, ca *x509.Certificate, caKey *ecdsa.PrivateKey, serial int64, commonName string) *x509.Certificate {
	t.Helper()
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	der, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: commonName},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
	}, ca, &leafKey.PublicKey, caKey)
	require.NoError(t, err)
	leaf, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return leaf
}

// TestNewCRLCheckerCriticalExtensions checks that a CRL is refused
// when it, or one of its entries, carries a critical extension whose
// meaning the checker does not handle, as RFC 5280 requires, while a
// non-critical one it does not know is ignored.
func TestNewCRLCheckerCriticalExtensions(t *testing.T) {
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	ca := loadOneCert(t, certs.ServerCA)
	keyPair, err := tls.LoadX509KeyPair(certs.ServerCA, strings.TrimSuffix(certs.ServerCA, "-cert.pem")+"-key.pem")
	require.NoError(t, err)
	unknown := asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 99999, 1}
	flag := mustMarshal(t, true)
	crlWith := func(extensions []pkix.Extension, entryExtensions []pkix.Extension) string {
		der, err := x509.CreateRevocationList(rand.Reader, &x509.RevocationList{
			Number:                    big.NewInt(1),
			ThisUpdate:                time.Now().Add(-time.Hour),
			NextUpdate:                time.Now().Add(time.Hour),
			ExtraExtensions:           extensions,
			RevokedCertificateEntries: []x509.RevocationListEntry{{SerialNumber: big.NewInt(42), RevocationTime: time.Now().Add(-time.Hour), ExtraExtensions: entryExtensions}},
		}, ca, keyPair.PrivateKey.(crypto.Signer))
		require.NoError(t, err)
		return crlFile(t, der)
	}

	for _, tc := range []struct {
		name string
		file string
		want string
	}{
		{"an unknown critical extension", crlWith([]pkix.Extension{{Id: unknown, Critical: true, Value: flag}}, nil), "critical extension 1.3.6.1.4.1.99999.1"},
		{"an unknown critical entry extension", crlWith(nil, []pkix.Extension{{Id: unknown, Critical: true, Value: flag}}), "critical extension 1.3.6.1.4.1.99999.1"},
		{"an issuing distribution point followed by trailing data", crlWith([]pkix.Extension{{Id: asn1.ObjectIdentifier{2, 5, 29, 28}, Critical: true, Value: append(mustMarshal(t, struct{}{}), 0x00)}}, nil), "cannot be parsed"},
	} {
		t.Run(tc.name+" is refused", func(t *testing.T) {
			_, err := newCRLChecker(tc.file, certs.ServerCA)
			require.ErrorContains(t, err, tc.want)
		})
	}

	t.Run("an unknown non-critical extension is ignored", func(t *testing.T) {
		_, err := newCRLChecker(crlWith([]pkix.Extension{{Id: unknown, Value: flag}}, []pkix.Extension{{Id: unknown, Value: flag}}), certs.ServerCA)
		require.NoError(t, err)
	})
}

// TestNewCRLCheckerPartialCRL checks that a CRL that its issuing
// distribution point limits to part of what its issuer revoked is
// refused, as grpc-go refuses it, since the checker applies every CRL
// as the complete list: one limited to end-entity certificates, to CA
// certificates, to both, which RFC 5280 forbids, to attribute
// certificates, or to some revocation reasons. One that names a
// distribution point without limiting the CRL otherwise is accepted.
func TestNewCRLCheckerPartialCRL(t *testing.T) {
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	ca := loadOneCert(t, certs.ServerCA)
	keyPair, err := tls.LoadX509KeyPair(certs.ServerCA, strings.TrimSuffix(certs.ServerCA, "-cert.pem")+"-key.pem")
	require.NoError(t, err)
	scopedCRL := func(scope any) string {
		der, err := x509.CreateRevocationList(rand.Reader, &x509.RevocationList{
			Number:          big.NewInt(1),
			ThisUpdate:      time.Now().Add(-time.Hour),
			NextUpdate:      time.Now().Add(time.Hour),
			ExtraExtensions: []pkix.Extension{{Id: asn1.ObjectIdentifier{2, 5, 29, 28}, Critical: true, Value: mustMarshal(t, scope)}},
		}, ca, keyPair.PrivateKey.(crypto.Signer))
		require.NoError(t, err)
		return crlFile(t, der)
	}
	type scope struct {
		OnlyContainsUserCerts      bool           `asn1:"tag:1,optional"`
		OnlyContainsCACerts        bool           `asn1:"tag:2,optional"`
		OnlySomeReasons            asn1.BitString `asn1:"tag:3,optional"`
		OnlyContainsAttributeCerts bool           `asn1:"tag:5,optional"`
	}

	for _, tc := range []struct {
		name  string
		scope scope
		want  string
	}{
		{"end-entity certificates", scope{OnlyContainsUserCerts: true}, "limited to end-entity certificates"},
		{"CA certificates", scope{OnlyContainsCACerts: true}, "limited to CA certificates"},
		{"both end-entity and CA certificates", scope{OnlyContainsUserCerts: true, OnlyContainsCACerts: true}, "limited to"},
		{"attribute certificates", scope{OnlyContainsAttributeCerts: true}, "limited to attribute certificates"},
		{"some revocation reasons", scope{OnlySomeReasons: asn1.BitString{Bytes: []byte{0x40}, BitLength: 2}}, "limited to some revocation reasons"},
	} {
		t.Run("a CRL limited to "+tc.name+" is refused", func(t *testing.T) {
			_, err := newCRLChecker(scopedCRL(tc.scope), certs.ServerCA)
			require.ErrorContains(t, err, tc.want)
		})
	}

	t.Run("a CRL that names its distribution point is accepted", func(t *testing.T) {
		uri := mustMarshal(t, asn1.RawValue{Class: asn1.ClassContextSpecific, Tag: 6, Bytes: []byte("http://crl.example.com/ca.crl")})
		fullName := mustMarshal(t, asn1.RawValue{Class: asn1.ClassContextSpecific, Tag: 0, IsCompound: true, Bytes: uri})
		_, err := newCRLChecker(scopedCRL(struct{ DistributionPoint asn1.RawValue }{asn1.RawValue{Class: asn1.ClassContextSpecific, Tag: 0, IsCompound: true, Bytes: fullName}}), certs.ServerCA)
		require.NoError(t, err)
	})
}

// TestNewCRLCheckerFutureCRL checks that a CRL whose thisUpdate lies
// in the future, beyond what clock skew accounts for, is refused, so
// that a CRL staged ahead of time cannot supersede the current one.
func TestNewCRLCheckerFutureCRL(t *testing.T) {
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	ca := loadOneCert(t, certs.ServerCA)
	keyPair, err := tls.LoadX509KeyPair(certs.ServerCA, strings.TrimSuffix(certs.ServerCA, "-cert.pem")+"-key.pem")
	require.NoError(t, err)
	crlIssuedAt := func(issued time.Time) string {
		der, err := x509.CreateRevocationList(rand.Reader, &x509.RevocationList{Number: big.NewInt(1), ThisUpdate: issued, NextUpdate: issued.Add(24 * time.Hour)}, ca, keyPair.PrivateKey.(crypto.Signer))
		require.NoError(t, err)
		return crlFile(t, der)
	}

	_, err = newCRLChecker(crlIssuedAt(time.Now().Add(time.Hour)), certs.ServerCA)
	require.ErrorContains(t, err, "is not valid yet")

	_, err = newCRLChecker(crlIssuedAt(time.Now().Add(time.Minute)), certs.ServerCA)
	require.NoError(t, err, "a CRL issued within the clock skew allowance is accepted")
}

// TestCRLCheckerAlternateVerifiedChain checks that a peer whose
// verification found several chains passes when any of them holds no
// revoked certificate, as verification itself accepts the peer on any
// valid chain: an intermediate cross-signed by two roots may be
// revoked by one root and not the other, as during a CA rollover.
func TestCRLCheckerAlternateVerifiedChain(t *testing.T) {
	rootA, rootAKey := selfSignedCA(t, 1, "Root A", nil)
	rootB, rootBKey := selfSignedCA(t, 2, "Root B", nil)
	crossKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	crossSigned := func(serial int64, root *x509.Certificate, rootKey *ecdsa.PrivateKey) *x509.Certificate {
		der, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
			SerialNumber:          big.NewInt(serial),
			Subject:               pkix.Name{CommonName: "Cross-signed CA"},
			NotBefore:             time.Now().Add(-time.Hour),
			NotAfter:              time.Now().Add(time.Hour),
			IsCA:                  true,
			BasicConstraintsValid: true,
			KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		}, root, &crossKey.PublicKey, rootKey)
		require.NoError(t, err)
		cert, err := x509.ParseCertificate(der)
		require.NoError(t, err)
		return cert
	}
	crossA := crossSigned(10, rootA, rootAKey)
	crossB := crossSigned(20, rootB, rootBKey)
	leaf := signedLeaf(t, crossA, crossKey, 3, "leaf.example.com")

	// Root A revokes its cross-signed certificate; root B has not.
	crlDER, err := x509.CreateRevocationList(rand.Reader, &x509.RevocationList{
		Number:                    big.NewInt(1),
		ThisUpdate:                time.Now().Add(-time.Hour),
		NextUpdate:                time.Now().Add(time.Hour),
		RevokedCertificateEntries: []x509.RevocationListEntry{{SerialNumber: crossA.SerialNumber, RevocationTime: time.Now().Add(-time.Hour)}},
	}, rootA, rootAKey)
	require.NoError(t, err)
	bundle := path.Join(t.TempDir(), "roots.pem")
	require.NoError(t, os.WriteFile(bundle, append(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: rootA.Raw}), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: rootB.Raw})...), 0o600))
	checker, err := newCRLChecker(crlFile(t, crlDER), bundle)
	require.NoError(t, err)

	t.Run("the chain through the other root carries the peer", func(t *testing.T) {
		err := checker.check([][]*x509.Certificate{{leaf, crossA, rootA}, {leaf, crossB, rootB}})
		require.NoError(t, err)
	})

	t.Run("the peer fails when the only chain holds the revoked certificate", func(t *testing.T) {
		err := checker.check([][]*x509.Certificate{{leaf, crossA, rootA}})
		require.ErrorContains(t, err, "Certificate revoked: CommonName=Cross-signed CA")
	})
}

// TestCRLCheckerAnchorWithSeveralConfiguredIssuers checks that a
// configured anchor whose key was certified twice, under two
// configured roots as in a cross-signing rollover, is revoked by
// descent only when every one of its configured issuers is, as a
// chain through the clean one would carry the peer, and that the
// order of the CA file decides nothing.
func TestCRLCheckerAnchorWithSeveralConfiguredIssuers(t *testing.T) {
	rootA, rootAKey := selfSignedCA(t, 1, "Root A", nil)
	rootB, rootBKey := selfSignedCA(t, 2, "Root B", nil)
	crossKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	certify := func(serial int64, commonName string, parent *x509.Certificate, parentKey *ecdsa.PrivateKey, key *ecdsa.PrivateKey) *x509.Certificate {
		der, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
			SerialNumber:          big.NewInt(serial),
			Subject:               pkix.Name{CommonName: commonName},
			NotBefore:             time.Now().Add(-time.Hour),
			NotAfter:              time.Now().Add(time.Hour),
			IsCA:                  true,
			BasicConstraintsValid: true,
			KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		}, parent, &key.PublicKey, parentKey)
		require.NoError(t, err)
		cert, err := x509.ParseCertificate(der)
		require.NoError(t, err)
		return cert
	}
	crossA := certify(10, "Cross-signed CA", rootA, rootAKey, crossKey)
	crossB := certify(20, "Cross-signed CA", rootB, rootBKey, crossKey)
	anchorKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	anchor := certify(30, "Anchor CA", crossA, crossKey, anchorKey)
	leaf := signedLeaf(t, anchor, anchorKey, 40, "leaf.example.com")
	revoking := func(root *x509.Certificate, rootKey *ecdsa.PrivateKey, cross *x509.Certificate) []byte {
		der, err := x509.CreateRevocationList(rand.Reader, &x509.RevocationList{
			Number:                    big.NewInt(1),
			ThisUpdate:                time.Now().Add(-time.Hour),
			NextUpdate:                time.Now().Add(time.Hour),
			RevokedCertificateEntries: []x509.RevocationListEntry{{SerialNumber: cross.SerialNumber, RevocationTime: time.Now().Add(-time.Hour)}},
		}, root, rootKey)
		require.NoError(t, err)
		return der
	}
	bundle := func(certs ...*x509.Certificate) string {
		var content []byte
		for _, cert := range certs {
			content = append(content, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw})...)
		}
		file := path.Join(t.TempDir(), "bundle.pem")
		require.NoError(t, os.WriteFile(file, content, 0o600))
		return file
	}
	orders := map[string]string{
		"revoked issuer first": bundle(rootA, rootB, crossA, crossB, anchor),
		"clean issuer first":   bundle(rootA, rootB, crossB, crossA, anchor),
	}

	for name, ca := range orders {
		t.Run("with one configured issuer revoked, the anchor stands, "+name, func(t *testing.T) {
			checker, err := newCRLChecker(crlsFile(t, revoking(rootA, rootAKey, crossA)), ca)
			require.NoError(t, err)
			require.NoError(t, checker.check([][]*x509.Certificate{{leaf, anchor}}))
		})
		t.Run("with every configured issuer revoked, the anchor falls, "+name, func(t *testing.T) {
			checker, err := newCRLChecker(crlsFile(t, revoking(rootA, rootAKey, crossA), revoking(rootB, rootBKey, crossB)), ca)
			require.NoError(t, err)
			err = checker.check([][]*x509.Certificate{{leaf, anchor}})
			require.ErrorContains(t, err, "Certificate revoked: CommonName=Cross-signed CA")
		})
	}
}

// TestCRLCheckerIssuerOfEachChain checks that each chain is checked
// with its own certificates as the issuers: with a CA certificate
// that may not sign CRLs in one chain and one carrying the same key
// and name that may in another, the first chain fails on the CRL
// signed by that key, whatever the second one holds, and the second
// fails on its own revocation.
func TestCRLCheckerIssuerOfEachChain(t *testing.T) {
	rootA, rootAKey := selfSignedCA(t, 1, "Root A", nil)
	rootB, rootBKey := selfSignedCA(t, 2, "Root B", nil)
	crossKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	crossSigned := func(serial int64, keyUsage x509.KeyUsage, root *x509.Certificate, rootKey *ecdsa.PrivateKey) *x509.Certificate {
		der, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
			SerialNumber:          big.NewInt(serial),
			Subject:               pkix.Name{CommonName: "Cross-signed CA"},
			NotBefore:             time.Now().Add(-time.Hour),
			NotAfter:              time.Now().Add(time.Hour),
			IsCA:                  true,
			BasicConstraintsValid: true,
			KeyUsage:              keyUsage,
		}, root, &crossKey.PublicKey, rootKey)
		require.NoError(t, err)
		cert, err := x509.ParseCertificate(der)
		require.NoError(t, err)
		return cert
	}
	crossA := crossSigned(10, x509.KeyUsageCertSign, rootA, rootAKey)
	crossB := crossSigned(20, x509.KeyUsageCertSign|x509.KeyUsageCRLSign, rootB, rootBKey)
	require.Equal(t, crossA.SubjectKeyId, crossB.SubjectKeyId)
	leaf := signedLeaf(t, crossB, crossKey, 3, "leaf.example.com")

	// The cross-signed key signs a CRL, and root B revokes its
	// cross-signed certificate.
	crossCRL, err := x509.CreateRevocationList(rand.Reader, &x509.RevocationList{Number: big.NewInt(1), ThisUpdate: time.Now().Add(-time.Hour), NextUpdate: time.Now().Add(time.Hour)}, crossB, crossKey)
	require.NoError(t, err)
	rootBCRL, err := x509.CreateRevocationList(rand.Reader, &x509.RevocationList{
		Number:                    big.NewInt(1),
		ThisUpdate:                time.Now().Add(-time.Hour),
		NextUpdate:                time.Now().Add(time.Hour),
		RevokedCertificateEntries: []x509.RevocationListEntry{{SerialNumber: crossB.SerialNumber, RevocationTime: time.Now().Add(-time.Hour)}},
	}, rootB, rootBKey)
	require.NoError(t, err)
	roots := path.Join(t.TempDir(), "roots.pem")
	require.NoError(t, os.WriteFile(roots, append(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: rootA.Raw}), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: rootB.Raw})...), 0o600))
	checker, err := newCRLChecker(crlsFile(t, crossCRL, rootBCRL), roots)
	require.NoError(t, err)

	notAllowed := "cannot check the revocation of certificate CommonName=leaf.example.com: the CRL from issuer Cross-signed CA cannot be validated: the certificate of that issuer is not allowed to sign CRLs"
	err = checker.check([][]*x509.Certificate{{leaf, crossA, rootA}})
	require.ErrorContains(t, err, notAllowed)
	err = checker.check([][]*x509.Certificate{{leaf, crossB, rootB}})
	require.ErrorContains(t, err, "Certificate revoked: CommonName=Cross-signed CA")
	err = checker.check([][]*x509.Certificate{{leaf, crossA, rootA}, {leaf, crossB, rootB}})
	require.ErrorContains(t, err, notAllowed)
}

// TestCRLCheckerCRLWithoutAuthorityKeyIdentifier checks that a CRL
// without an authority key identifier, as OpenSSL writes them unless
// told otherwise, is accepted and applied, and that such a CRL under
// the issuer's name that the issuer does not validate is refused,
// since nothing then tells it from a CRL of the issuer's that has
// gone bad, while one whose identifier names another key is passed
// over as another CA's.
func TestCRLCheckerCRLWithoutAuthorityKeyIdentifier(t *testing.T) {
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	ca := loadOneCert(t, certs.ServerCA)
	keyPair, err := tls.LoadX509KeyPair(certs.ServerCA, strings.TrimSuffix(certs.ServerCA, "-cert.pem")+"-key.pem")
	require.NoError(t, err)
	revokedLeaf := loadOneCert(t, certs.RevokedServerCert)
	chain := [][]*x509.Certificate{{revokedLeaf, ca}}
	// Go will not create a CRL without one, so this one is put
	// together by hand: a bare list with no extension at all.
	der := crlWithoutExtensions(t, ca, keyPair.PrivateKey.(*ecdsa.PrivateKey), revokedLeaf.SerialNumber)
	crl, err := x509.ParseRevocationList(der)
	require.NoError(t, err)
	require.Empty(t, crl.AuthorityKeyId)

	checker, err := newCRLChecker(crlFile(t, der), certs.ServerCA)
	require.NoError(t, err)
	err = checker.check(chain)
	require.ErrorContains(t, err, "Certificate revoked: CommonName="+certs.RevokedServerName)

	// Another CA under the same name, with a key of its own.
	other, otherKey := selfSignedCA(t, 1, "", ca.RawSubject)

	t.Run("such a CRL that the issuer does not validate is refused", func(t *testing.T) {
		_, err := newCRLChecker(crlFile(t, crlWithoutExtensions(t, other, otherKey)), certs.ServerCA)
		require.ErrorContains(t, err, "the CRL from issuer "+ca.Subject.CommonName+" cannot be validated: its signature does not verify")
	})

	t.Run("a CRL whose authority key identifier names another key is passed over", func(t *testing.T) {
		otherDER, err := x509.CreateRevocationList(rand.Reader, &x509.RevocationList{
			Number:                    big.NewInt(1),
			ThisUpdate:                time.Now().Add(-time.Hour),
			NextUpdate:                time.Now().Add(time.Hour),
			RevokedCertificateEntries: []x509.RevocationListEntry{{SerialNumber: revokedLeaf.SerialNumber, RevocationTime: time.Now().Add(-time.Hour)}},
		}, other, otherKey)
		require.NoError(t, err)
		checker, err := newCRLChecker(crlFile(t, otherDER), certs.ServerCA)
		require.NoError(t, err)
		require.NoError(t, checker.check(chain))
	})

	// A CRL that the issuer's key signed under another key's
	// identifier: the identifiers are what tells a CRL apart, and
	// they are compared before the signature, so that a certificate
	// presented under an issuer's name with another key costs no
	// signature check per CRL of that issuer.
	mislabeled := *ca
	mislabeled.SubjectKeyId = other.SubjectKeyId
	mislabeledDER, err := x509.CreateRevocationList(rand.Reader, &x509.RevocationList{
		Number:                    big.NewInt(1),
		ThisUpdate:                time.Now().Add(-time.Hour),
		NextUpdate:                time.Now().Add(time.Hour),
		RevokedCertificateEntries: []x509.RevocationListEntry{{SerialNumber: revokedLeaf.SerialNumber, RevocationTime: time.Now().Add(-time.Hour)}},
	}, &mislabeled, keyPair.PrivateKey.(crypto.Signer))
	require.NoError(t, err)
	mislabeledCRL, err := x509.ParseRevocationList(mislabeledDER)
	require.NoError(t, err)
	require.NoError(t, mislabeledCRL.CheckSignatureFrom(ca), "the issuer must validate the CRL for this test to be meaningful")

	t.Run("a CRL under another key's identifier is passed over before its signature is checked when its issuer is only in the chain", func(t *testing.T) {
		checker, err := newCRLChecker(crlFile(t, mislabeledDER), "")
		require.NoError(t, err)
		require.NoError(t, checker.check(chain))
	})

	t.Run("a CRL under another key's identifier that the configured issuer's key signed is refused", func(t *testing.T) {
		// Passed over, every CRL of a CA whose tool writes another
		// identifier than the certificate's would enforce nothing,
		// silently.
		_, err := newCRLChecker(crlFile(t, mislabeledDER), certs.ServerCA)
		require.ErrorContains(t, err, "the CRL from issuer "+ca.Subject.CommonName+" names another key than the configured CA certificate's as its authority, yet that certificate's key signed it")
	})
}

// TestCRLCheckerIssuerWithoutSubjectKeyIdentifier checks that a CA
// certificate without a subject key identifier is told from another
// key by the identifier derived from its key, as RFC 5280 derives
// it, so that a CRL naming that identifier binds to it and one
// naming another key is passed over without a signature check, as
// with a certificate that carries its identifier.
func TestCRLCheckerIssuerWithoutSubjectKeyIdentifier(t *testing.T) {
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "No SKI CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	withIdentifier, err := x509.CreateCertificate(rand.Reader, template, template, &caKey.PublicKey, caKey)
	require.NoError(t, err)
	ca := withoutSubjectKeyIdentifier(t, withIdentifier, caKey)
	require.Empty(t, ca.SubjectKeyId)
	leaf := signedLeaf(t, ca, caKey, 2, "leaf.example.com")
	chain := [][]*x509.Certificate{{leaf, ca}}
	crlNaming := func(authorityKeyID []byte) []byte {
		signer := *ca
		signer.SubjectKeyId = authorityKeyID
		der, err := x509.CreateRevocationList(rand.Reader, &x509.RevocationList{
			Number:                    big.NewInt(1),
			ThisUpdate:                time.Now().Add(-time.Hour),
			NextUpdate:                time.Now().Add(time.Hour),
			RevokedCertificateEntries: []x509.RevocationListEntry{{SerialNumber: leaf.SerialNumber, RevocationTime: time.Now().Add(-time.Hour)}},
		}, &signer, caKey)
		require.NoError(t, err)
		return der
	}
	derived := keyIdentifier(ca)
	require.NotEmpty(t, derived)

	t.Run("a CRL naming the derived identifier binds", func(t *testing.T) {
		checker, err := newCRLChecker(crlFile(t, crlNaming(derived)), "")
		require.NoError(t, err)
		err = checker.check(chain)
		require.ErrorContains(t, err, "Certificate revoked: CommonName=leaf.example.com")
	})

	t.Run("a CRL naming another key is passed over", func(t *testing.T) {
		other, _ := selfSignedCA(t, 3, "Other", nil)
		checker, err := newCRLChecker(crlFile(t, crlNaming(other.SubjectKeyId)), "")
		require.NoError(t, err)
		require.NoError(t, checker.check(chain))
	})
}

// withoutSubjectKeyIdentifier re-signs the self-signed certificate
// encoded in der with key, leaving the subject key identifier
// extension out, which Go's constructor always writes for a CA.
func withoutSubjectKeyIdentifier(t *testing.T, der []byte, key *ecdsa.PrivateKey) *x509.Certificate {
	t.Helper()
	type validity struct {
		NotBefore, NotAfter time.Time
	}
	type publicKeyInfo struct {
		Algorithm pkix.AlgorithmIdentifier
		PublicKey asn1.BitString
	}
	type tbsCertificate struct {
		Version            int `asn1:"optional,explicit,default:0,tag:0"`
		SerialNumber       *big.Int
		SignatureAlgorithm pkix.AlgorithmIdentifier
		Issuer             asn1.RawValue
		Validity           validity
		Subject            asn1.RawValue
		PublicKey          publicKeyInfo
		Extensions         []pkix.Extension `asn1:"omitempty,optional,explicit,tag:3"`
	}
	signed, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	var tbs tbsCertificate
	rest, err := asn1.Unmarshal(signed.RawTBSCertificate, &tbs)
	require.NoError(t, err)
	require.Empty(t, rest)
	tbs.Extensions = slices.DeleteFunc(tbs.Extensions, func(extension pkix.Extension) bool {
		return extension.Id.Equal(asn1.ObjectIdentifier{2, 5, 29, 14})
	})
	tbsDER, err := asn1.Marshal(tbs)
	require.NoError(t, err)
	digest := sha256.Sum256(tbsDER)
	signature, err := ecdsa.SignASN1(rand.Reader, key, digest[:])
	require.NoError(t, err)
	certDER, err := asn1.Marshal(struct {
		TBSCertificate     asn1.RawValue
		SignatureAlgorithm pkix.AlgorithmIdentifier
		SignatureValue     asn1.BitString
	}{
		TBSCertificate:     asn1.RawValue{FullBytes: tbsDER},
		SignatureAlgorithm: tbs.SignatureAlgorithm,
		SignatureValue:     asn1.BitString{Bytes: signature, BitLength: len(signature) * 8},
	})
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(certDER)
	require.NoError(t, err)
	return cert
}

// TestNewCRLCheckerEmptyCRLFile checks that a CRL file that holds no
// CRL is refused rather than silently enforcing nothing.
func TestNewCRLCheckerEmptyCRLFile(t *testing.T) {
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	// A certificate is valid PEM but not a CRL.
	_, err := newCRLChecker(certs.ServerCert, "")
	require.ErrorContains(t, err, "no CRL found in file")
}

// TestCertIsRevokedWarnsPerExpiredCRL checks that each expired CRL gets
// its own throttled warning, so that one stale CRL that is consulted
// often does not hide another one that also needs updating.
func TestCertIsRevokedWarnsPerExpiredCRL(t *testing.T) {
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	cert := loadOneCert(t, certs.ServerCert)
	expired := time.Now().Add(-time.Hour)
	var crls []*x509.RevocationList
	for _, ca := range []string{certs.ServerCA, certs.ClientCA} {
		crls = append(crls, loadOneCRL(t, crlDueAt(t, ca, 1, expired)))
	}

	checker, err := newCRLCheckerFrom(crls, nil)
	require.NoError(t, err)
	for _, crl := range crls {
		require.False(t, checker.isRevoked(cert, crl))
	}
	for _, crl := range crls {
		warned, found := expiredCRLWarnings.Load(expiredCRLKey(crl))
		require.True(t, found, "the CRL from %s was not warned about", crl.Issuer.CommonName)
		require.False(t, warned.(time.Time).IsZero())
	}

	t.Run("CRLs of one issuer due at the same time are told apart by their number", func(t *testing.T) {
		var keys []string
		for number := int64(1); number <= 2; number++ {
			crl := loadOneCRL(t, crlDueAt(t, certs.ServerCA, number, expired))
			checker, err := newCRLCheckerFrom([]*x509.RevocationList{crl}, nil)
			require.NoError(t, err)
			require.False(t, checker.isRevoked(cert, crl))
			_, found := expiredCRLWarnings.Load(expiredCRLKey(crl))
			require.True(t, found, "CRL number %d was not warned about", number)
			keys = append(keys, expiredCRLKey(crl))
		}
		require.NotEqual(t, keys[0], keys[1])
	})

	t.Run("handshakes consulting an expired CRL at once warn about it once", func(t *testing.T) {
		warnings := atomic.Int32{}
		warn := log.Warn
		log.Warn = func(string, ...slog.Attr) { warnings.Add(1) }
		t.Cleanup(func() { log.Warn = warn })
		crl := loadOneCRL(t, crlDueAt(t, certs.ServerCA, 7, expired))
		checker, err := newCRLCheckerFrom([]*x509.RevocationList{crl}, nil)
		require.NoError(t, err)

		var handshakes sync.WaitGroup
		for range 50 {
			handshakes.Go(func() { checker.isRevoked(cert, crl) })
		}
		handshakes.Wait()
		require.EqualValues(t, 1, warnings.Load())
	})

	t.Run("a CRL without a due date is not warned about", func(t *testing.T) {
		// The nextUpdate field is optional, and a CRL without one
		// parses with a zero due date, which every moment is past.
		crl := loadOneCRL(t, certs.ServerCRL)
		require.True(t, crl.NextUpdate.IsZero(), "the fixture CRL must carry no nextUpdate for this test to be meaningful")
		checker, err := newCRLCheckerFrom([]*x509.RevocationList{crl}, nil)
		require.NoError(t, err)
		require.False(t, checker.isRevoked(cert, crl))
		_, found := expiredCRLWarnings.Load(expiredCRLKey(crl))
		require.False(t, found, "a CRL without a due date was warned about as past it")
	})

	t.Run("CRLs that differ in content alone are told apart", func(t *testing.T) {
		// The CRL number is optional, so two CRLs of one issuer due
		// at the same time can carry the same number, or none.
		ca := loadOneCert(t, certs.ServerCA)
		keyPair, err := tls.LoadX509KeyPair(certs.ServerCA, strings.TrimSuffix(certs.ServerCA, "-cert.pem")+"-key.pem")
		require.NoError(t, err)
		var keys []string
		for serial := int64(1); serial <= 2; serial++ {
			der, err := x509.CreateRevocationList(rand.Reader, &x509.RevocationList{
				Number:                    big.NewInt(1),
				ThisUpdate:                expired.Add(-2 * time.Hour),
				NextUpdate:                expired,
				RevokedCertificateEntries: []x509.RevocationListEntry{{SerialNumber: big.NewInt(serial), RevocationTime: expired.Add(-2 * time.Hour)}},
			}, ca, keyPair.PrivateKey.(crypto.Signer))
			require.NoError(t, err)
			crl, err := x509.ParseRevocationList(der)
			require.NoError(t, err)
			keys = append(keys, expiredCRLKey(crl))
		}
		require.NotEqual(t, keys[0], keys[1])
	})
}

// crlDueAt writes an empty CRL with the given number, due at
// nextUpdate, signed by the CA whose certificate file is given, whose
// key file sits next to it, and returns its path.
func crlDueAt(t *testing.T, caCert string, number int64, nextUpdate time.Time) string {
	t.Helper()
	ca := loadOneCert(t, caCert)
	keyPair, err := tls.LoadX509KeyPair(caCert, strings.TrimSuffix(caCert, "-cert.pem")+"-key.pem")
	require.NoError(t, err)
	der, err := x509.CreateRevocationList(rand.Reader, &x509.RevocationList{
		Number:     big.NewInt(number),
		ThisUpdate: nextUpdate.Add(-2 * time.Hour),
		NextUpdate: nextUpdate,
	}, ca, keyPair.PrivateKey.(crypto.Signer))
	require.NoError(t, err)
	return crlFile(t, der)
}

// loadOneCRL loads the CRL file and returns its only CRL.
func loadOneCRL(t *testing.T, file string) *x509.RevocationList {
	t.Helper()
	crls, err := loadCRLSet(file)
	require.NoError(t, err)
	require.Len(t, crls, 1)
	return crls[0]
}

// mustMarshal DER encodes v.
func mustMarshal(t *testing.T, v any) []byte {
	t.Helper()
	der, err := asn1.Marshal(v)
	require.NoError(t, err)
	return der
}

// crlWithoutExtensions DER encodes and signs, with the given CA and
// its key, a CRL revoking the given serial numbers that carries no
// extension at all, which Go's own constructor cannot produce: it
// always writes the authority key identifier.
func crlWithoutExtensions(t *testing.T, ca *x509.Certificate, key *ecdsa.PrivateKey, serials ...*big.Int) []byte {
	t.Helper()
	type revokedCertificate struct {
		SerialNumber   *big.Int
		RevocationTime time.Time
	}
	var revoked []revokedCertificate
	for _, serial := range serials {
		revoked = append(revoked, revokedCertificate{SerialNumber: serial, RevocationTime: time.Now().Add(-time.Hour).UTC().Truncate(time.Second)})
	}
	ecdsaWithSHA256 := pkix.AlgorithmIdentifier{Algorithm: asn1.ObjectIdentifier{1, 2, 840, 10045, 4, 3, 2}}
	tbs, err := asn1.Marshal(struct {
		Version             int
		Signature           pkix.AlgorithmIdentifier
		Issuer              asn1.RawValue
		ThisUpdate          time.Time
		NextUpdate          time.Time
		RevokedCertificates []revokedCertificate `asn1:"optional"`
	}{
		Version:             1,
		Signature:           ecdsaWithSHA256,
		Issuer:              asn1.RawValue{FullBytes: ca.RawSubject},
		ThisUpdate:          time.Now().Add(-time.Hour).UTC().Truncate(time.Second),
		NextUpdate:          time.Now().Add(time.Hour).UTC().Truncate(time.Second),
		RevokedCertificates: revoked,
	})
	require.NoError(t, err)
	digest := sha256.Sum256(tbs)
	signature, err := ecdsa.SignASN1(rand.Reader, key, digest[:])
	require.NoError(t, err)
	der, err := asn1.Marshal(struct {
		TBSCertList        asn1.RawValue
		SignatureAlgorithm pkix.AlgorithmIdentifier
		SignatureValue     asn1.BitString
	}{
		TBSCertList:        asn1.RawValue{FullBytes: tbs},
		SignatureAlgorithm: ecdsaWithSHA256,
		SignatureValue:     asn1.BitString{Bytes: signature, BitLength: len(signature) * 8},
	})
	require.NoError(t, err)
	return der
}
