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

package servenv

import (
	"context"
	"crypto/x509"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/spf13/pflag"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/utils"
	"vitess.io/vitess/go/vt/vterrors"

	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

var (
	// clientCertSubstrings is the raw, colon-separated value of
	// `--grpc-auth-mtls-allowed-substrings`.
	clientCertSubstrings string
	// MtlsAuthPlugin implements AuthPlugin interface
	_ Authenticator = (*MtlsAuthPlugin)(nil)
)

func registerGRPCServerAuthMTLSFlags(fs *pflag.FlagSet) {
	utils.SetFlagStringVar(fs, &clientCertSubstrings, "grpc-auth-mtls-allowed-substrings", clientCertSubstrings, "Colon-separated list of substrings, at least one of which must appear in the subject of the verified client certificate. Required with --grpc-auth-mode=mtls, where no entry can be empty.")
}

// MtlsAuthPlugin implements client certificate authorization for grpc. It
// admits a client when the subject of its verified client certificate
// contains at least one non-empty entry of `--grpc-auth-mtls-allowed-substrings`.
type MtlsAuthPlugin struct {
	clientCertSubstrings []string
	// rejectionLogger, if set, logs the clients that Authenticate rejects.
	// It is rate-limited, as any client that --grpc-ca verifies can make
	// every RPC fail this way.
	rejectionLogger *logutil.ThrottledLogger
}

// mtlsRejectionLogInterval is the shortest interval between two log lines
// about rejected clients.
const mtlsRejectionLogInterval = time.Minute

// Authenticate implements Authenticator interface. This method will be used inside a middleware in grpc_server to authenticate
// incoming requests.
func (ma *MtlsAuthPlugin) Authenticate(ctx context.Context, fullMethod string) (context.Context, error) {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return nil, status.Errorf(codes.Unauthenticated, "no peer connection info")
	}
	tlsInfo, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok {
		return nil, status.Errorf(codes.Unauthenticated, "not connected via TLS")
	}
	// Only authorize on the leaf certificate of a chain that was verified
	// against the configured CA. tlsInfo.State.PeerCertificates is the
	// unverified list the client presented, and may contain arbitrary
	// self-signed certificates after the leaf.
	for _, chain := range tlsInfo.State.VerifiedChains {
		if len(chain) > 0 && ma.allows(chain[0].Subject.String()) {
			return ctx, nil
		}
	}
	ma.logRejection(p, fullMethod, tlsInfo.State.VerifiedChains)
	return nil, status.Errorf(codes.Unauthenticated, "client certificate not authorized")
}

// allows reports whether subject contains one of the allowed substrings.
func (ma *MtlsAuthPlugin) allows(subject string) bool {
	// The initializer refuses empty entries, but skip them here too: an
	// empty entry would match every subject.
	for _, substring := range ma.clientCertSubstrings {
		if substring != "" && strings.Contains(subject, substring) {
			return true
		}
	}
	return false
}

// logRejection logs a client that Authenticate rejected, with the subject of
// its verified leaf certificate, so that an operator can tell which client
// failed and why. When the subject of a CA certificate in the verified chain
// would have matched, it names that certificate too: only the leaf subject is
// authorized, and a substring that matches a CA admits no client.
func (ma *MtlsAuthPlugin) logRejection(p *peer.Peer, fullMethod string, chains [][]*x509.Certificate) {
	if ma.rejectionLogger == nil {
		return
	}
	attrs := []slog.Attr{slog.String("method", fullMethod)}
	if p.Addr != nil {
		attrs = append(attrs, slog.String("peer", p.Addr.String()))
	}
	var leafSubject, matchingCASubject string
	verified := false
	for _, chain := range chains {
		if len(chain) == 0 {
			continue
		}
		if !verified {
			verified = true
			leafSubject = chain[0].Subject.String()
		}
		for _, cert := range chain[1:] {
			if matchingCASubject == "" && ma.allows(cert.Subject.String()) {
				matchingCASubject = cert.Subject.String()
			}
		}
	}
	if !verified {
		ma.rejectionLogger.Warn("rejected a gRPC client without a verified client certificate", attrs...)
		return
	}
	attrs = append(attrs, slog.String("client_cert_subject", leafSubject))
	if matchingCASubject != "" {
		attrs = append(attrs, slog.String("matching_ca_subject", matchingCASubject))
		ma.rejectionLogger.Warn("rejected a gRPC client whose certificate subject contains none of --grpc-auth-mtls-allowed-substrings; a CA certificate in its chain matches, but only the client certificate's own subject is checked", attrs...)
		return
	}
	ma.rejectionLogger.Warn("rejected a gRPC client whose certificate subject contains none of --grpc-auth-mtls-allowed-substrings", attrs...)
}

func mtlsAuthPluginInitializer() (Authenticator, error) {
	// An empty entry, from an empty value or a leading, trailing or repeated
	// colon, used to match every subject, and so admitted every client with a
	// certificate that --grpc-ca verifies. Refuse it rather than ignore it: a
	// process that ignored it would start, and the RPCs of the clients that
	// only the empty entry admitted would fail with nothing logged on the
	// server.
	substrings := strings.Split(clientCertSubstrings, ":")
	if slices.Contains(substrings, "") {
		return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "--grpc-auth-mtls-allowed-substrings=%q has an empty entry, from an empty value or a leading, trailing or repeated colon: an empty entry used to match every client certificate subject and is no longer allowed; list only non-empty entries, and check that the subject of each client's certificate contains one of them", clientCertSubstrings)
	}
	mtlsAuthPlugin := &MtlsAuthPlugin{
		clientCertSubstrings: substrings,
		rejectionLogger:      logutil.NewThrottledLogger("mtls auth plugin", mtlsRejectionLogInterval),
	}
	log.Info("mtls auth plugin has initialized successfully with allowed client cert name substrings", slog.Any("client_cert_substrings", mtlsAuthPlugin.clientCertSubstrings))
	return mtlsAuthPlugin, nil
}

// ClientCertSubstrings returns the value of the
// `--grpc-auth-mtls-allowed-substrings` flag.
func ClientCertSubstrings() string {
	return clientCertSubstrings
}

func init() {
	RegisterAuthPlugin("mtls", mtlsAuthPluginInitializer)
	grpcAuthServerFlagHooks = append(grpcAuthServerFlagHooks, registerGRPCServerAuthMTLSFlags)
}
