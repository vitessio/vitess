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

package servenv

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"log/slog"
	"math/big"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"vitess.io/vitess/go/vt/log/logtest"
	"vitess.io/vitess/go/vt/vterrors"

	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

type testCert struct {
	cert *x509.Certificate
	der  []byte
	key  *ecdsa.PrivateKey
}

// newTestCert creates a certificate with the given common name. If parent is
// nil, the certificate is self-signed.
func newTestCert(t *testing.T, cn string, isCA bool, parent *testCert) *testCert {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	serial, err := rand.Int(rand.Reader, big.NewInt(1<<62))
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  isCA,
		DNSNames:              []string{"localhost"},
	}
	signer, signerKey := tmpl, key
	if parent != nil {
		signer, signerKey = parent.cert, parent.key
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, signer, &key.PublicKey, signerKey)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return &testCert{cert: cert, der: der, key: key}
}

// handshake performs a TLS handshake where the server requires and verifies
// client certificates against ca, and the client presents clientChain. It
// returns a context carrying the server side peer info, as gRPC would.
func handshake(t *testing.T, ca *testCert, clientChain ...*testCert) context.Context {
	t.Helper()
	serverCert := newTestCert(t, "server", false, ca)
	pool := x509.NewCertPool()
	pool.AddCert(ca.cert)

	clientTLSCert := tls.Certificate{PrivateKey: clientChain[0].key}
	for _, c := range clientChain {
		clientTLSCert.Certificate = append(clientTLSCert.Certificate, c.der)
	}

	serverConn, clientConn := net.Pipe()
	t.Cleanup(func() {
		clientConn.Close()
		serverConn.Close()
	})

	// A TLS 1.3 client finishes its handshake before the server has checked
	// its certificate, and nothing then reads from the unbuffered pipe, so a
	// server that rejects the certificate would block sending its alert.
	// The deadline makes that handshake fail instead of hang.
	deadline := time.Now().Add(30 * time.Second)
	require.NoError(t, serverConn.SetDeadline(deadline))
	require.NoError(t, clientConn.SetDeadline(deadline))

	server := tls.Server(serverConn, &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{serverCert.der}, PrivateKey: serverCert.key}},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    pool,
	})
	client := tls.Client(clientConn, &tls.Config{
		Certificates: []tls.Certificate{clientTLSCert},
		RootCAs:      pool,
		ServerName:   "localhost",
	})

	errc := make(chan error, 1)
	go func() { errc <- client.Handshake() }()
	require.NoError(t, server.Handshake())
	require.NoError(t, <-errc)

	return peer.NewContext(t.Context(), &peer.Peer{
		AuthInfo: credentials.TLSInfo{State: server.ConnectionState()},
	})
}

func TestMtlsAuthPluginIgnoresUnverifiedPeerCertificates(t *testing.T) {
	// The CA's subject contains the allowed substring too, so the rejections
	// below also check that only the leaf of a verified chain is authorized.
	ca := newTestCert(t, "allowed-ca", true, nil)
	plugin := &MtlsAuthPlugin{clientCertSubstrings: []string{"CN=allowed"}}

	// A valid CA-issued leaf with an allowed subject is accepted.
	allowedLeaf := newTestCert(t, "allowed", false, ca)
	_, err := plugin.Authenticate(handshake(t, ca, allowedLeaf), "/test")
	require.NoError(t, err)

	// A valid CA-issued leaf with an unlisted subject is rejected.
	otherLeaf := newTestCert(t, "other", false, ca)
	_, err = plugin.Authenticate(handshake(t, ca, otherLeaf), "/test")
	assert.Equal(t, codes.Unauthenticated, status.Code(err))

	// The same unlisted leaf followed by a self-signed certificate with an
	// allowed subject must still be rejected: the extra certificate is not
	// part of the verified chain.
	forged := newTestCert(t, "allowed", false, nil)
	ctx := handshake(t, ca, otherLeaf, forged)
	tlsInfo := mustTLSInfo(t, ctx)
	require.Len(t, tlsInfo.State.PeerCertificates, 2, "the forged certificate should be presented by the client")
	_, err = plugin.Authenticate(ctx, "/test")
	assert.Equal(t, codes.Unauthenticated, status.Code(err))
}

func TestMtlsAuthPluginIgnoresIntermediateCertificates(t *testing.T) {
	// The intermediate CA's subject contains the allowed substring, and it is
	// part of the verified chain, so the rejection below checks that only the
	// leaf of a verified chain is authorized.
	ca := newTestCert(t, "test-ca", true, nil)
	intermediate := newTestCert(t, "allowed-intermediate", true, ca)
	plugin := &MtlsAuthPlugin{clientCertSubstrings: []string{"CN=allowed"}}

	// A leaf with an allowed subject, issued by the intermediate, is accepted.
	allowedLeaf := newTestCert(t, "allowed", false, intermediate)
	_, err := plugin.Authenticate(handshake(t, ca, allowedLeaf, intermediate), "/test")
	require.NoError(t, err)

	// A leaf with an unlisted subject, issued by the same intermediate, is
	// rejected.
	otherLeaf := newTestCert(t, "other", false, intermediate)
	ctx := handshake(t, ca, otherLeaf, intermediate)
	chains := mustTLSInfo(t, ctx).State.VerifiedChains
	require.Len(t, chains, 1)
	require.Len(t, chains[0], 3, "the intermediate should be in the verified chain")
	_, err = plugin.Authenticate(ctx, "/test")
	assert.Equal(t, codes.Unauthenticated, status.Code(err))
}

func TestMtlsAuthPluginMatchesAnyEntry(t *testing.T) {
	ca := newTestCert(t, "test-ca", true, nil)
	leaf := newTestCert(t, "allowed", false, ca)

	// Only the middle entry matches, and only the middle of the subject
	// "CN=allowed": an entry need not be the first or the last one, nor the
	// start, the end or the whole of the subject.
	plugin := &MtlsAuthPlugin{clientCertSubstrings: []string{"CN=other", "allow", "CN=another"}}
	_, err := plugin.Authenticate(handshake(t, ca, leaf), "/test")
	require.NoError(t, err)
}

func TestMtlsAuthPluginEmptySubstring(t *testing.T) {
	ca := newTestCert(t, "test-ca", true, nil)
	leaf := newTestCert(t, "other", false, ca)

	// The initializer refuses a value with an empty entry. Authenticate
	// guards against one too, so that a plugin built any other way doesn't
	// admit every client.
	plugin := &MtlsAuthPlugin{clientCertSubstrings: []string{"CN=allowed", ""}}
	_, err := plugin.Authenticate(handshake(t, ca, leaf), "/test")
	assert.Equal(t, codes.Unauthenticated, status.Code(err))
}

func TestMtlsAuthPluginNoVerifiedChains(t *testing.T) {
	plugin := &MtlsAuthPlugin{clientCertSubstrings: []string{"CN=allowed"}}
	ctx := peer.NewContext(t.Context(), &peer.Peer{
		AuthInfo: credentials.TLSInfo{State: tls.ConnectionState{
			PeerCertificates: []*x509.Certificate{{Subject: pkix.Name{CommonName: "allowed"}}},
		}},
	})
	_, err := plugin.Authenticate(ctx, "/test")
	assert.Equal(t, codes.Unauthenticated, status.Code(err))
}

// TestMtlsAuthPluginLogsRejections checks that a rejected client is logged
// with the reason, its peer address and its certificate subject, and with the
// subject of a CA certificate in its verified chain that would have matched,
// so that an operator can tell why a client fails.
func TestMtlsAuthPluginLogsRejections(t *testing.T) {
	const (
		notTLS          = "rejected a gRPC client that is not connected over TLS"
		unverified      = "rejected a gRPC client without a verified client certificate; client certificates are only verified with --grpc-ca"
		rejected        = "rejected a gRPC client whose certificate subject contains none of --grpc-auth-mtls-allowed-substrings"
		rejectedCAMatch = rejected + "; a CA certificate in its chain matches, but only the client certificate's own subject is checked"
	)
	ca := newTestCert(t, "test-ca", true, nil)
	intermediate := newTestCert(t, "allowed-intermediate", true, ca)
	newPlugin := func() *MtlsAuthPlugin {
		return &MtlsAuthPlugin{
			clientCertSubstrings: []string{"CN=allowed"},
			rejectionLogs:        newMtlsRejectionLogs(),
		}
	}
	peerAddr := &net.TCPAddr{IP: net.IPv4(192, 0, 2, 1), Port: 4321}
	// notTLSContext is the context of an RPC on a connection without TLS.
	notTLSContext := func() context.Context {
		return peer.NewContext(t.Context(), &peer.Peer{Addr: peerAddr})
	}
	// unverifiedContext is the context of an RPC on a TLS connection whose
	// client certificate, with an allowed subject, was not verified.
	unverifiedContext := func() context.Context {
		return peer.NewContext(t.Context(), &peer.Peer{
			Addr: peerAddr,
			AuthInfo: credentials.TLSInfo{State: tls.ConnectionState{
				PeerCertificates: []*x509.Certificate{{Subject: pkix.Name{CommonName: "allowed"}}},
			}},
		})
	}

	t.Run("unlisted subject", func(t *testing.T) {
		logs := logtest.Capture(t, slog.LevelInfo)
		leaf := newTestCert(t, "other", false, ca)
		_, err := newPlugin().Authenticate(handshake(t, ca, leaf), "/test")
		require.Equal(t, codes.Unauthenticated, status.Code(err))

		record := logs.Record(t, rejected)
		assert.Equal(t, "WARN", record["level"])
		assert.Equal(t, "CN=other", record["client_cert_subject"])
		assert.Equal(t, "/test", record["method"])
		assert.NotContains(t, record, "matching_ca_subject")
	})

	t.Run("unlisted subject issued by a matching CA", func(t *testing.T) {
		logs := logtest.Capture(t, slog.LevelInfo)
		leaf := newTestCert(t, "other", false, intermediate)
		_, err := newPlugin().Authenticate(handshake(t, ca, leaf, intermediate), "/test")
		require.Equal(t, codes.Unauthenticated, status.Code(err))

		record := logs.Record(t, rejectedCAMatch)
		assert.Equal(t, "CN=other", record["client_cert_subject"])
		assert.Equal(t, "CN=allowed-intermediate", record["matching_ca_subject"])
	})

	t.Run("no verified chain", func(t *testing.T) {
		logs := logtest.Capture(t, slog.LevelInfo)
		_, err := newPlugin().Authenticate(unverifiedContext(), "/test")
		require.Equal(t, codes.Unauthenticated, status.Code(err))

		record := logs.Record(t, unverified)
		assert.Equal(t, "WARN", record["level"])
		assert.Equal(t, "/test", record["method"])
		assert.Equal(t, "192.0.2.1:4321", record["peer"])
	})

	t.Run("not connected over TLS", func(t *testing.T) {
		logs := logtest.Capture(t, slog.LevelInfo)
		_, err := newPlugin().Authenticate(notTLSContext(), "/test")
		require.Equal(t, codes.Unauthenticated, status.Code(err))

		record := logs.Record(t, notTLS)
		assert.Equal(t, "WARN", record["level"])
		assert.Equal(t, "/test", record["method"])
		assert.Equal(t, "192.0.2.1:4321", record["peer"])
	})

	t.Run("each reason has its own rate limit", func(t *testing.T) {
		// One plugin rejects a client for each reason in turn: a single
		// rate limit would log only the first of them.
		logs := logtest.Capture(t, slog.LevelInfo)
		plugin := newPlugin()
		for _, ctx := range []context.Context{
			handshake(t, ca, newTestCert(t, "other", false, ca)),
			handshake(t, ca, newTestCert(t, "other", false, intermediate), intermediate),
			unverifiedContext(),
			notTLSContext(),
		} {
			_, err := plugin.Authenticate(ctx, "/test")
			require.Equal(t, codes.Unauthenticated, status.Code(err))
		}
		for _, msg := range []string{rejected, rejectedCAMatch, unverified, notTLS} {
			logs.Record(t, msg)
		}
	})

	t.Run("allowed subject", func(t *testing.T) {
		logs := logtest.Capture(t, slog.LevelInfo)
		leaf := newTestCert(t, "allowed", false, intermediate)
		_, err := newPlugin().Authenticate(handshake(t, ca, leaf, intermediate), "/test")
		require.NoError(t, err)
		assert.Empty(t, logs.String())
	})
}

func TestMtlsAuthPluginInitializer(t *testing.T) {
	old := clientCertSubstrings
	t.Cleanup(func() { clientCertSubstrings = old })

	tests := []struct {
		name  string
		value string
		// substrings is nil when the initializer must refuse value.
		substrings []string
	}{
		{name: "empty", value: ""},
		{name: "only separators", value: ":"},
		{name: "no empty entry", value: "CN=a:CN=b", substrings: []string{"CN=a", "CN=b"}},
		{name: "leading colon", value: ":CN=a"},
		{name: "trailing colon", value: "CN=a:"},
		{name: "repeated colon", value: "CN=a::CN=b"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clientCertSubstrings = tt.value
			plugin, err := mtlsAuthPluginInitializer()
			if tt.substrings == nil {
				// The error names the flag and shows its value.
				require.ErrorContains(t, err, "--grpc-auth-mtls-allowed-substrings="+strconv.Quote(tt.value))
				assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.substrings, plugin.(*MtlsAuthPlugin).clientCertSubstrings)
			assert.NotNil(t, plugin.(*MtlsAuthPlugin).rejectionLogs, "the plugin must log rejected clients")
		})
	}
}

func mustTLSInfo(t *testing.T, ctx context.Context) credentials.TLSInfo {
	t.Helper()
	p, ok := peer.FromContext(ctx)
	require.True(t, ok)
	tlsInfo, ok := p.AuthInfo.(credentials.TLSInfo)
	require.True(t, ok)
	return tlsInfo
}
