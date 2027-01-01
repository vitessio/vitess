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

package vttls

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"

	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vterrors"
)

// SslMode indicates the type of SSL mode to use. This matches
// the MySQL SSL modes as mentioned at:
// https://dev.mysql.com/doc/refman/8.0/en/connection-options.html#option_general_ssl-mode
type SslMode string

// Disabled disables SSL and connects over plain text
const Disabled SslMode = "disabled"

// Preferred establishes an SSL connection if the server supports it.
// It does not validate the certificate provided by the server.
const Preferred SslMode = "preferred"

// Required requires an SSL connection to the server.
// It does not validate the certificate provided by the server.
const Required SslMode = "required"

// VerifyCA requires an SSL connection to the server.
// It validates the CA against the configured CA certificate(s).
const VerifyCA SslMode = "verify_ca"

// VerifyIdentity requires an SSL connection to the server.
// It validates the CA against the configured CA certificate(s) and
// also validates the certificate based on the hostname.
// This is the setting you want when you want to connect safely to
// a MySQL server and want to be protected against man-in-the-middle
// attacks.
const VerifyIdentity SslMode = "verify_identity"

// String returns the string representation, part of the Value interface
// for allowing this to be retrieved for a flag.
func (mode *SslMode) String() string {
	return string(*mode)
}

// Type returns the value type, part of the pflag Value interface
// for allowing this to be used as a generic flag.
func (mode *SslMode) Type() string {
	return "SslMode"
}

// Set updates the value of the SslMode pointer, part of the Value interface
// for allowing to update a flag.
func (mode *SslMode) Set(value string) error {
	parsedMode := SslMode(strings.ToLower(value))
	switch parsedMode {
	case "":
		*mode = Preferred
		return nil
	case Disabled, Preferred, Required, VerifyCA, VerifyIdentity:
		*mode = parsedMode
		return nil
	}
	return vterrors.Errorf(vtrpc.Code_INVALID_ARGUMENT, "Invalid SSL mode specified: %s. Allowed options are disabled, preferred, required, verify_ca, verify_identity", value)
}

// TLSVersionToNumber converts a configured minimal TLS version to Go's
// number for it. An empty value means the default, TLS 1.3, which the
// post-quantum key exchange that Go offers by default needs. TLSv1.2 is
// deprecated: the MySQL protocol and LDAP settings accept it so that peers
// without TLS 1.3 can still connect, and v26 removes it. Those callers
// lower the MinVersion of the config that ClientConfig or ServerConfig
// returns, and call WarnDeprecatedTLSMinVersion when the setting loads.
// On an error it also returns TLS 1.3, so that a caller that ignores the
// error fails closed.
func TLSVersionToNumber(version string) (uint16, error) {
	switch strings.ToLower(version) {
	case "", "tlsv1.3":
		return tls.VersionTLS13, nil
	case "tlsv1.2":
		return tls.VersionTLS12, nil
	case "tlsv1.0", "tlsv1.1":
		return tls.VersionTLS13, vterrors.Errorf(vtrpc.Code_INVALID_ARGUMENT,
			"TLS version %s is no longer supported: the minimum is TLSv1.3, "+
				"or the deprecated TLSv1.2 until v26", version)
	default:
		return tls.VersionTLS13, vterrors.Errorf(vtrpc.Code_INVALID_ARGUMENT,
			"Invalid TLS version specified: %s. Allowed options are TLSv1.3 "+
				"and, until v26, the deprecated TLSv1.2", version)
	}
}

// deprecatedTLSMinVersionWarning is the warning that
// WarnDeprecatedTLSMinVersion logs.
const deprecatedTLSMinVersionWarning = "TLSv1.2 as the minimal TLS version is " +
	"deprecated, and v26 removes it. Peers that support TLS 1.3 still negotiate " +
	"TLS 1.3, but peers without it use classical key exchange. Set it to TLSv1.3, " +
	"or unset it, once every peer supports TLS 1.3."

// WarnDeprecatedTLSMinVersion logs that setting asks for the deprecated
// minimal TLS version TLSv1.2. It is called when the setting loads, at
// startup, rather than on each connection.
func WarnDeprecatedTLSMinVersion(setting string) {
	log.Warn(deprecatedTLSMinVersionWarning, slog.String("setting", setting))
}

// ClientConfig returns the TLS config to use for a client to
// connect to a server with the provided parameters. It requires TLS 1.3:
// only a caller whose setting asks for the deprecated TLSv1.2, see
// TLSVersionToNumber, lowers its MinVersion.
//
// The certificate, key and CA files are loaded together once per set of
// paths, and loaded again by ReloadCachedFiles; the CRL is read on every
// call.
func ClientConfig(mode SslMode, cert, key, ca, crl, name string) (*tls.Config, error) {
	return clientConfig(mode, cert, key, ca, crl, name, false)
}

// ReloadedClientConfig is ClientConfig for credentials that are built again
// after a reload, as a gRPC connection's are on its next handshake, while the
// process reloads its files. Where ClientConfig makes do with a CRL file that
// cannot be reloaded, it fails, so that the caller falls back to what the last
// reload loaded, see LastLoadedClientConfig, and tries again later: on a CRL
// file that is not a regular file, such as a named pipe, which ClientConfig
// reads as it is and may wait on for its writer, and on a CRL file that ends
// in an incomplete PEM block, for which ClientConfig keeps the CRLs it
// checked before, with the files they were loaded with, rather than the
// files the reload loaded since.
func ReloadedClientConfig(mode SslMode, cert, key, ca, crl, name string) (*tls.Config, error) {
	return clientConfig(mode, cert, key, ca, crl, name, true)
}

// clientConfig is ClientConfig, or ReloadedClientConfig when reloaded is set.
func clientConfig(mode SslMode, cert, key, ca, crl, name string, reloaded bool) (*tls.Config, error) {
	k := clientFilesKey{ca: ca}
	if cert != "" && key != "" {
		k.cert, k.key = cert, key
	}
	files := &clientFiles{}
	if k != (clientFilesKey{}) {
		var err error
		if files, err = loadClientFiles(k); err != nil {
			return nil, err
		}
	}

	var checker *crlChecker
	if crl != "" {
		var err error
		if files, checker, err = loadClientCRL(crlWatch{crl: crl, files: k}, files, reloaded); err != nil {
			return nil, err
		}
	}
	return newClientConfig(mode, name, files, checker)
}

// LastLoadedClientConfig returns the config that ClientConfig returns for the
// same arguments, built from the certificate, key, CA and CRL files as the
// last read of the CRL file that succeeded loaded them together, by
// ClientConfig or ReloadCachedFiles, without reading any file. It is for
// credentials that are built again after a reload, as a gRPC connection's are
// on its next handshake, and that cannot be while the CRL file cannot be used,
// as when it is empty, missing, or cut off by a failed download: what the last
// reload loaded is what the files held last, where the config the credentials
// last built may be the one they were dialed with, long before that reload.
// The files are the ones the CRLs were loaded with, not the ones cached since:
// a CA that a later reload added would otherwise be trusted with none of its
// CRLs. It fails unless FilesReloaded, and for settings without a CRL file,
// which have nothing that a config could fail on after the first one.
//
// It also fails unless the CRLs were loaded after the ClientCRLLoads after,
// which the caller read before it built the config it uses: a config built
// since is no older than they are, and may be newer, as one built from a CRL
// file that is a named pipe is, whose CRLs no load stores. Falling back to
// CRLs loaded while the file was still a regular file would then drop the
// revocations that only the pipe gave.
func LastLoadedClientConfig(mode SslMode, cert, key, ca, crl, name string, after uint64) (*tls.Config, error) {
	k := clientFilesKey{ca: ca}
	if cert != "" && key != "" {
		k.cert, k.key = cert, key
	}
	p, ok := clientCRLsInForce.Load(crlWatch{crl: crl, files: k})
	if !ok || crl == "" {
		return nil, vterrors.Errorf(vtrpc.Code_FAILED_PRECONDITION, "no CRLs of the CRL file %s were loaded with the files of its configuration", crl)
	}
	state := p.(*clientCRLState)
	if state.loaded <= after {
		return nil, vterrors.Errorf(vtrpc.Code_FAILED_PRECONDITION, "the CRLs of the CRL file %s were last loaded with the files of its configuration before the config in use was built", crl)
	}
	checker, err := newCRLCheckerFrom(state.crls, state.files.caCertificates)
	if err != nil {
		return nil, err
	}
	return newClientConfig(mode, name, state.files, checker)
}

// newClientConfig returns the config of ClientConfig, built from files, and
// checking the CRLs of checker, if any.
func newClientConfig(mode SslMode, name string, files *clientFiles, checker *crlChecker) (*tls.Config, error) {
	config := &tls.Config{
		MinVersion: tls.VersionTLS13,
	}

	// Set the server name if any.
	if name != "" {
		config.ServerName = name
	}

	// The client-side cert & key, and the server CA, if any.
	config.Certificates = files.certificates
	config.RootCAs = files.roots

	// The modes that build the peer's chain themselves verify it
	// against the configured CA, or the system roots without one,
	// resolved once here rather than on every handshake.
	var roots *x509.CertPool
	if mode == VerifyCA || (checker != nil && (mode == Preferred || mode == Required)) {
		var err error
		if roots, err = peerChainRoots(config.RootCAs); err != nil {
			return nil, err
		}
	}

	switch mode {
	case Disabled:
		return nil, vterrors.Errorf(vtrpc.Code_INVALID_ARGUMENT, "can't create config for disabled mode")
	case Preferred, Required:
		config.InsecureSkipVerify = true
		if checker != nil {
			config.VerifyConnection = func(cs tls.ConnectionState) error {
				// Go verifies nothing in these modes, so the chain
				// that the CRLs are held against is built here, to
				// the configured CA or the system roots, as verify_ca
				// does. A peer whose chain cannot be built is
				// rejected: its certificates cannot be checked, and
				// the ones it presents are its own to choose.
				chains, err := verifyPeerChain(roots, cs)
				if err != nil {
					return vterrors.Errorf(vtrpc.Code_UNAUTHENTICATED, "cannot check the revocation of the peer's certificates against the configured CRL, since no chain to a trusted CA could be built for them: %v", err)
				}
				return checker.check(chains)
			}
		}
	case VerifyCA:
		config.InsecureSkipVerify = true
		config.VerifyConnection = func(cs tls.ConnectionState) error {
			// The chains built here are handed to the CRL check,
			// since Go builds none of its own in this mode.
			chains, err := verifyPeerChain(roots, cs)
			if err != nil {
				return err
			}
			if checker == nil {
				return nil
			}
			return checker.check(chains)
		}
	case VerifyIdentity:
		// Go's own verification is the strictest and correct.
		if checker != nil {
			config.VerifyConnection = checker.verifyConnection
		}
	default:
		return nil, vterrors.Errorf(vtrpc.Code_INVALID_ARGUMENT, "invalid mode: %s", mode)
	}

	return config, nil
}

// peerChainRoots returns what the peer's chain is verified against
// in the modes that build it themselves: the configured CA when
// there is one, and the system roots otherwise.
func peerChainRoots(configured *x509.CertPool) (*x509.CertPool, error) {
	if configured != nil {
		return configured, nil
	}
	return x509.SystemCertPool()
}

// verifyPeerChain verifies the certificate chain the peer presented
// against roots and returns the chains it built.
func verifyPeerChain(roots *x509.CertPool, cs tls.ConnectionState) ([][]*x509.Certificate, error) {
	opts := x509.VerifyOptions{
		Roots:         roots,
		Intermediates: x509.NewCertPool(),
	}
	for _, cert := range cs.PeerCertificates[1:] {
		opts.Intermediates.AddCert(cert)
	}
	return cs.PeerCertificates[0].Verify(opts)
}

// ServerTLSEnabled reports whether a server is configured for TLS,
// that is, whether both its certificate and its key are set. A CRL
// set without them is refused: it could not apply to a server that
// does not do TLS, and would otherwise be silently ignored, leaving
// the server in plaintext while the operator configured revocation.
func ServerTLSEnabled(cert, key, crl string) (bool, error) {
	if cert != "" && key != "" {
		return true, nil
	}
	if crl != "" {
		return false, vterrors.Errorf(vtrpc.Code_INVALID_ARGUMENT, "a CRL is configured without a certificate and a key: the server is not configured for TLS, so the CRL could not apply")
	}
	return false, nil
}

// ServerTLSFiles are the files a server's TLS config is built from. An
// empty field is a file the server does not use.
type ServerTLSFiles struct {
	Cert, Key, CA, CRL, ServerCA string
}

// TLSFileContents are what a TLS file holds, with the path it was read
// from. A config built from contents that were read already holds what the
// caller checked, rather than what the file happened to hold the next time
// it was read, and still names the file in its errors.
type TLSFileContents struct {
	Path     string
	Contents []byte
}

// used returns whether the file is configured, and so was read.
func (f TLSFileContents) used() bool { return f.Path != "" }

// ServerFileContents are what the files of a ServerTLSFiles hold.
type ServerFileContents struct {
	Cert, Key, CA, CRL, ServerCA TLSFileContents
}

// Read reads the files of files. A file whose path is empty is not read and
// holds nothing.
func (files ServerTLSFiles) Read() (ServerFileContents, error) {
	return files.read(false)
}

// ReadForReload is Read for a reload: it refuses a file that is not a regular
// file, such as a named pipe, without waiting on it, see readTLSFile.
func (files ServerTLSFiles) ReadForReload() (ServerFileContents, error) {
	return files.read(true)
}

// read reads the files of files, refusing a file that is not a regular file
// with regularOnly, see readTLSFile.
func (files ServerTLSFiles) read(regularOnly bool) (ServerFileContents, error) {
	contents := ServerFileContents{
		Cert:     TLSFileContents{Path: files.Cert},
		Key:      TLSFileContents{Path: files.Key},
		CA:       TLSFileContents{Path: files.CA},
		CRL:      TLSFileContents{Path: files.CRL},
		ServerCA: TLSFileContents{Path: files.ServerCA},
	}
	for _, file := range []struct {
		file *TLSFileContents
		role string
	}{
		{&contents.Cert, "certificate"}, {&contents.Key, "key"}, {&contents.CA, "ca"}, {&contents.CRL, "crl"}, {&contents.ServerCA, "server ca"},
	} {
		if !file.file.used() {
			continue
		}
		var body []byte
		var err error
		if regularOnly || file.file == &contents.CRL {
			body, err = readTLSFile(file.file.Path, regularOnly)
		} else {
			// A first load: a certificate, key or CA file that is not a
			// regular file is read once per process, and shared with the
			// clients that name it, see readSharedTLSFile.
			body, err = readSharedTLSFile(file.file.Path, readTLSFile)
		}
		if _, notRegular := errors.AsType[*notRegularFileError](err); notRegular {
			return ServerFileContents{}, err
		}
		if err != nil {
			// What os.ReadFile says is the reason the file could not be read,
			// that it is a directory, or is there and may not be read: the
			// path alone leaves an operator looking for a file that is there.
			return ServerFileContents{}, vterrors.Errorf(vtrpc.Code_NOT_FOUND, "failed to read %s file: %s: %v", file.role, file.file.Path, err)
		}
		file.file.Contents = body
	}
	return contents, nil
}

// ServerConfig returns the TLS config to use for a server to
// accept client connections. It requires TLS 1.3: only a caller whose
// setting asks for the deprecated TLSv1.2, see TLSVersionToNumber, lowers
// its MinVersion. It reads every file anew, so that it picks up
// certificates, keys, CAs and CRLs that changed on disk.
func ServerConfig(cert, key, ca, crl, serverCA string) (*tls.Config, error) {
	contents, err := ServerTLSFiles{Cert: cert, Key: key, CA: ca, CRL: crl, ServerCA: serverCA}.Read()
	if err != nil {
		return nil, err
	}
	return ServerConfigFromContents(contents)
}

// ServerConfigFromContents returns the TLS config ServerConfig builds, from
// what its files hold rather than by reading them, for a caller that read
// them itself and knows they are one set of files. Like ServerConfig it
// requires TLS 1.3, and only a caller whose setting asks for the deprecated
// TLSv1.2 lowers that floor.
func ServerConfigFromContents(files ServerFileContents) (*tls.Config, error) {
	config := &tls.Config{
		MinVersion: tls.VersionTLS13,
	}

	var certificate tls.Certificate
	var err error

	if files.ServerCA.used() {
		// The chain of the server CA file is presented with the server's
		// own certificate, so the pair is made of one followed by the
		// other. The copy keeps the contents of both files as they are.
		chain := make([]byte, 0, len(files.Cert.Contents)+len(files.ServerCA.Contents))
		chain = append(chain, files.Cert.Contents...)
		chain = append(chain, files.ServerCA.Contents...)
		certificate, err = tls.X509KeyPair(chain, files.Key.Contents)
		if err != nil {
			// The cause, as for the pair without the server CA below: a
			// certificate next to a key that is not its own says so here, and
			// an operator told only which files were read has to work out that
			// the two do not belong together.
			err = vterrors.Errorf(vtrpc.Code_NOT_FOUND, "failed to load and merge tls certificate with CA, ca %s, cert %s, key: %s: %v", files.ServerCA.Path, files.Cert.Path, files.Key.Path, err)
		}
	} else {
		certificate, err = tls.X509KeyPair(files.Cert.Contents, files.Key.Contents)
		if err != nil {
			err = vterrors.Errorf(vtrpc.Code_NOT_FOUND, "failed to load tls certificate, cert %s, key: %s: %v", files.Cert.Path, files.Key.Path, err)
		}
	}

	if err != nil {
		return nil, err
	}
	config.Certificates = []tls.Certificate{certificate}

	// if specified, load ca to validate client,
	// and enforce clients present valid certs.
	var caCertificates []*x509.Certificate
	if files.CA.used() {
		certificatePool := x509.NewCertPool()
		if !certificatePool.AppendCertsFromPEM(files.CA.Contents) {
			return nil, vterrors.Errorf(vtrpc.Code_UNKNOWN, "failed to append certificates from ca file: %s", files.CA.Path)
		}
		caCertificates = parseX509Certificates(files.CA.Contents)

		config.ClientCAs = certificatePool
		config.ClientAuth = tls.RequireAndVerifyClientCert
	}

	if files.CRL.used() {
		if !files.CA.used() {
			// Without a CA no client certificate is requested, so
			// there would be nothing to check the CRL against.
			return nil, vterrors.Errorf(vtrpc.Code_INVALID_ARGUMENT, "a CRL is configured without a CA: no client certificate is requested without one, so the CRL could not apply")
		}
		crls, err := ParseCRLs(files.CRL)
		if err != nil {
			return nil, err
		}
		checker, err := newCRLCheckerFrom(crls, caCertificates)
		if err != nil {
			return nil, err
		}
		config.VerifyConnection = checker.verifyConnection
	}

	return config, nil
}

// ParseCRLs returns the CRLs that the contents of the CRL file crl hold, the
// CRLs a server's config checks client certificates against. A server keeps
// the CRLs of the config it has in use, and gives them to KeepLastCRLs with the
// CRLs of the CRL file, so that a CRL file that no longer has a CRL of an
// issuer the server still trusts does not drop that issuer's revocations. A CRL
// file that holds nothing parsable, an empty one above all, is an error here:
// a server that keeps its config has to be told its CRL file cannot be used,
// rather than have that file quietly left out of what it checks against.
func ParseCRLs(crl TLSFileContents) ([]*x509.RevocationList, error) {
	if !crl.used() {
		return nil, nil
	}
	return parseCRLSet(crl.Path, crl.Contents)
}

// KeepLastCRLs returns fresh, the CRLs that a CRL file holds now, together
// with the last CRLs of inForce, the ones a config checked until now, of the
// issuers that fresh holds no CRL of. inForceCA is the CA file that config was
// built from, and ca the one the config to come is built from. The error names
// the issuers whose last CRL was kept, and is nil when nothing of inForce was.
// It does all this only while FilesReloaded: a process that does not reload its
// files takes the CRL file as it is, as Vitess did before reloads, and fresh is
// returned unchanged.
//
// Halfway through a rotation to another CA, the CRL file can hold that CA's
// CRL alone, or a CRL file for several CAs can be read while half-written, and
// either says nothing about the CAs still trusted. Dropping their CRLs then
// would admit a client that was refused a moment before. So:
//
//   - While a certificate stays in the CA file, its last CRL stays in force
//     until the CRL file holds a CRL of it again.
//   - While the CA file keeps every certificate it held, every chain it let
//     peers build still holds, and the last CRL of an intermediate CA that
//     only a peer's chain holds stays in force too. A CA file that only gains
//     certificates, as one does at the start of a rotation, keeps it. Its CRL
//     is dropped once the CA file loses a certificate: only a handshake shows
//     whether the intermediate is still trusted then. The CRL
//     of any other issuer that the CRL file held, such as a CA that the CA
//     file does not trust at all, cannot be told from an intermediate's here,
//     and is kept the same way.
//
// A CRL file that does hold a CRL of an issuer is taken as it is for that
// issuer, so a CRL file put back to an earlier one takes effect. A complete CRL
// of an issuer, one without an issuing distribution point, covers every
// certificate of the issuer, and so replaces every partition of the issuer that
// was kept. What is returned holds at most one CRL of inForce per issuer and
// partition, so it does not grow with every CRL a process is given. A restart
// forgets what was kept.
func KeepLastCRLs(inForce, fresh []*x509.RevocationList, inForceCA, ca TLSFileContents) ([]*x509.RevocationList, error) {
	issuers := parseX509Certificates(ca.Contents)
	return keepLastCRLs(inForce, fresh, issuers, holdsCertificates(issuers, parseX509Certificates(inForceCA.Contents)))
}

// keepLastCRLs is KeepLastCRLs for the certificates of the CA file, issuers,
// where caKept says whether they hold every certificate of the CA file that
// inForce was checked under.
func keepLastCRLs(inForce, fresh []*x509.RevocationList, issuers []*x509.Certificate, caKept bool) ([]*x509.RevocationList, error) {
	if !FilesReloaded() {
		return fresh, nil
	}
	// What a reload on a timer finds nearly every time: the CRL file holds
	// every CRL in force, so nothing is missing and no signature is checked.
	inFresh := make(map[string]struct{}, len(fresh))
	for _, crl := range fresh {
		inFresh[string(crl.Raw)] = struct{}{}
	}
	// What was in force and the CRL file no longer holds, each CRL once.
	var left []*x509.RevocationList
	inLeft := make(map[string]struct{})
	for _, crl := range inForce {
		_, found := inFresh[string(crl.Raw)]
		_, listed := inLeft[string(crl.Raw)]
		if !found && !listed {
			inLeft[string(crl.Raw)] = struct{}{}
			left = append(left, crl)
		}
	}
	if len(left) == 0 {
		return fresh, nil
	}

	// kept holds each CRL once: two certificates of the CA file with the same
	// subject and key, as a renewed or cross-signed CA certificate has, both
	// validate the same CRL, and carrying it for each would double what is
	// kept on every reload.
	kept := append([]*x509.RevocationList(nil), fresh...)
	inKept := inFresh
	var missing []string
	carry := func(issuer string, last, freshOfIssuer []*x509.RevocationList) {
		for _, crl := range carriedCRLs(newestCompleteCRLs(last), freshOfIssuer) {
			if _, done := inKept[string(crl.Raw)]; done {
				continue
			}
			inKept[string(crl.Raw)] = struct{}{}
			kept = append(kept, crl)
			missing = append(missing, fmt.Sprintf("%s (%s)", issuer, describeCRLScope(crl)))
		}
	}

	// The certificates of the CA file, whose CRLs are told apart by their
	// signatures.
	ofCA := make(map[string]struct{}, len(left))
	seenIssuers := make(map[string]struct{}, len(issuers))
	for _, issuer := range issuers {
		if _, done := seenIssuers[string(issuer.Raw)]; done {
			continue
		}
		seenIssuers[string(issuer.Raw)] = struct{}{}
		last := crlsValidatedBy(left, issuer)
		for _, crl := range last {
			ofCA[string(crl.Raw)] = struct{}{}
		}
		if len(last) > 0 {
			carry(issuer.Subject.String(), last, crlsValidatedBy(fresh, issuer))
		}
	}

	// The intermediates, of which only their CRLs are known here: an issuer is
	// told by its name and the key its CRLs name as their authority, and a CRL
	// that names no key is taken to be of every key of its name, so that one
	// of them cannot stay in the way of a re-keyed intermediate's.
	//
	// Without the intermediate's certificate, nothing here tells which key
	// signed a CRL that names none. Kept next to a CRL of a re-keyed
	// intermediate of the same name, it would not verify against the new key,
	// and the checker, which refuses such a CRL rather than pass it over,
	// would refuse every peer of the new key until a restart. So when the last
	// CRL of an intermediate names no key and the CRL file holds a CRL of a
	// key of its name, that CRL replaces it, and the certificates of the old
	// key are checked against the CRLs of that key that the CRL file holds,
	// as Vitess did before reloads. RFC 5280 section 5.2.1 has conforming CAs
	// name their key in every CRL.
	if caKept {
		type issuerKey struct{ name, key string }
		var order []issuerKey
		lastOf := make(map[issuerKey][]*x509.RevocationList)
		for _, crl := range left {
			if _, done := ofCA[string(crl.Raw)]; done {
				continue
			}
			k := issuerKey{string(crl.RawIssuer), string(crl.AuthorityKeyId)}
			if _, found := lastOf[k]; !found {
				order = append(order, k)
			}
			lastOf[k] = append(lastOf[k], crl)
		}
		for _, k := range order {
			var freshOfIssuer []*x509.RevocationList
			for _, crl := range fresh {
				if string(crl.RawIssuer) == k.name && (k.key == "" || len(crl.AuthorityKeyId) == 0 || string(crl.AuthorityKeyId) == k.key) {
					freshOfIssuer = append(freshOfIssuer, crl)
				}
			}
			carry(lastOf[k][0].Issuer.String(), lastOf[k], freshOfIssuer)
		}
	}

	if len(missing) == 0 {
		return kept, nil
	}
	return kept, vterrors.Errorf(vtrpc.Code_FAILED_PRECONDITION,
		"the CRL file holds no CRL of %s, whose last CRL therefore stays in force: put a CRL of each of them, of that scope or a complete one, in the CRL file. "+
			"Otherwise, a CA certificate's CRL stays in force until the CA file no longer holds it, an intermediate CA's until the CA file loses a certificate it held, and any of them until the process restarts",
		strings.Join(missing, "; "))
}

// carriedCRLs returns the CRLs of last, the newest CRLs of one issuer that were
// in force, that the CRLs of that issuer that the CRL file holds now,
// freshOfIssuer, leave out: the ones of a partition that freshOfIssuer has no
// CRL of, unless it has a complete CRL of the issuer, which covers every
// partition.
func carriedCRLs(last, freshOfIssuer []*x509.RevocationList) []*x509.RevocationList {
	scopes := make(map[string]struct{}, len(freshOfIssuer))
	for _, crl := range freshOfIssuer {
		scopes[crlScope(crl)] = struct{}{}
	}
	if _, complete := scopes[""]; complete {
		return nil
	}
	var carried []*x509.RevocationList
	for _, crl := range last {
		if _, found := scopes[crlScope(crl)]; !found {
			carried = append(carried, crl)
		}
	}
	return carried
}

// newKeptCRLChecker builds the checker of inForce, the CRLs that keepLastCRLs
// returned for fresh, under issuers. A CRL that was kept can be one that
// issuers refuse: one that names no key, kept for an issuer that the CA file
// has since gained a re-keyed certificate of, does not verify against the new
// key. The CRL file no longer holds it, and the same files load after a
// restart, so when fresh alone is not refused, the error names the CRLs that
// were kept, and says what clears them.
func newKeptCRLChecker(inForce, fresh []*x509.RevocationList, issuers []*x509.Certificate) (*crlChecker, error) {
	checker, err := newCRLCheckerFrom(inForce, issuers)
	if err == nil || len(inForce) == len(fresh) {
		return checker, err
	}
	if _, freshErr := newCRLCheckerFrom(fresh, issuers); freshErr != nil {
		return nil, err
	}
	inFresh := make(map[string]struct{}, len(fresh))
	for _, crl := range fresh {
		inFresh[string(crl.Raw)] = struct{}{}
	}
	var kept []string
	for _, crl := range inForce {
		if _, found := inFresh[string(crl.Raw)]; !found {
			kept = append(kept, fmt.Sprintf("%s (%s)", crl.Issuer.String(), describeCRLScope(crl)))
		}
	}
	return nil, vterrors.Wrapf(err,
		"the CA file refuses a CRL kept in force from an earlier CRL file, which the CRL file no longer holds, of %s: put a CRL of that issuer, signed by the same key and naming it as its authority, in the CRL file. "+
			"Otherwise only a CA file that no longer holds that issuer's certificate, or for an intermediate CA one that loses a certificate it held, or a restart, clears it",
		strings.Join(kept, "; "))
}

// holdsCertificates reports whether certs holds every certificate of held.
func holdsCertificates(certs, held []*x509.Certificate) bool {
	set := make(map[string]struct{}, len(certs))
	for _, cert := range certs {
		set[string(cert.Raw)] = struct{}{}
	}
	for _, cert := range held {
		if _, found := set[string(cert.Raw)]; !found {
			return false
		}
	}
	return true
}

// ServerConfigWithCRL returns a copy of config, which ServerConfig built
// from the CA file ca, that checks client certificates against crls, under
// the certificates of ca. The certificate, key and CA of config stay as they
// are: a server reloads its CRL alone with it.
//
// crls are what KeepLastCRLs returned for fresh, the CRLs that a caller read
// from the CRL file with ParseCRLs: those, with the CRLs kept in force for the
// issuers that the CRL file has no CRL of. Of two CRLs of one issuer the
// newest is the one that applies. When a CRL that was kept is what ca refuses,
// the error says so, see newKeptCRLChecker.
func ServerConfigWithCRL(config *tls.Config, ca TLSFileContents, crls, fresh []*x509.RevocationList) (*tls.Config, error) {
	checker, err := newKeptCRLChecker(crls, fresh, parseX509Certificates(ca.Contents))
	if err != nil {
		return nil, err
	}
	withCRL := config.Clone()
	withCRL.VerifyConnection = checker.verifyConnection
	return withCRL, nil
}

// readx509Certificates returns the certificates in the PEM file ca, see
// parseX509Certificates.
func readx509Certificates(ca string) ([]*x509.Certificate, error) {
	b, err := os.ReadFile(ca)
	if err != nil {
		return nil, vterrors.Errorf(vtrpc.Code_NOT_FOUND, "failed to read ca file: %s", ca)
	}
	certificates := parseX509Certificates(b)
	if len(certificates) == 0 {
		return nil, vterrors.Errorf(vtrpc.Code_UNKNOWN, "no certificates found in ca file: %s", ca)
	}
	return certificates, nil
}

// parseX509Certificates parses the certificates in the PEM contents b,
// skipping the blocks that are not parsable certificates just like
// x509.CertPool.AppendCertsFromPEM does.
func parseX509Certificates(b []byte) []*x509.Certificate {
	var certificates []*x509.Certificate
	for len(b) > 0 {
		var block *pem.Block
		block, b = pem.Decode(b)
		if block == nil {
			break
		}
		if block.Type != "CERTIFICATE" || len(block.Headers) != 0 {
			continue
		}
		certificate, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			continue
		}
		certificates = append(certificates, certificate)
	}
	return certificates
}
