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
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"

	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vterrors"
)

// clientFilesKey identifies the files that a client config is built
// from, other than its CRL, which ClientConfig reads on every call.
// cert and key are either both set or both empty.
type clientFilesKey struct {
	cert, key, ca string
}

// clientFiles is what was loaded from the files of a clientFilesKey: the
// first load from one read of each file, a reload from reads of them that
// agree.
type clientFiles struct {
	certificates []tls.Certificate
	roots        *x509.CertPool
	// caCertificates are the certificates in the CA file, which the
	// CRLs may be signed by.
	caCertificates []*x509.Certificate
	digest         [sha256.Size]byte
}

// crlWatch identifies a CRL file and the configuration whose CA its CRLs
// are validated under.
type crlWatch struct {
	crl   string
	files clientFilesKey
}

// clientFileContents are the contents of the files of a clientFilesKey.
type clientFileContents struct {
	cert, key, ca []byte
}

var (
	// cachedClientFiles maps each clientFilesKey that ClientConfig
	// loaded to its *clientFiles. A load that fails is not cached, so
	// the next call tries again.
	cachedClientFiles sync.Map
	// watchedCRLs maps the crlWatch of each CRL file that ClientConfig
	// read to the SHA-256 digest of its contents when last seen by
	// ReloadCachedFiles, or to the zero digest once ClientConfig read
	// contents that ReloadCachedFiles has not seen.
	watchedCRLs sync.Map
	// clientCRLsInForce maps the crlWatch of each CRL file that ClientConfig
	// read to the CRLs that the config it last built from that file checks,
	// which the next config is built with when the file no longer holds a CRL
	// of a CA still trusted; see keepCRLsOfTrustedCAs.
	clientCRLsInForce sync.Map
	// clientCRLLocks maps the crlWatch of each CRL file that ClientConfig
	// read to the *sync.Mutex held from reading the file to storing what
	// is in force, so that a slower call cannot store an older CRL over
	// the one a later read stored.
	clientCRLLocks sync.Map

	// reloadMu is held by ReloadCachedFiles, and by the first load of
	// the files of a clientFilesKey or of a CRL file until it is cached
	// or watched, so that a reload either waits for it and then reads
	// the files again, or has finished before it reads them: a reload
	// cannot pass by a first load that then caches files from before a
	// rotation the reload saw.
	reloadMu              sync.Mutex
	cachedFilesGeneration atomic.Uint64

	// readFile reads the certificate, key, CA and CRL files. Tests
	// replace it to change the files between two reads.
	readFile = os.ReadFile
)

// maxReadAttempts bounds how many times the files of a configuration
// are read again, looking for two reads in a row that agree, before
// the files are taken as still changing.
const maxReadAttempts = 5

// CachedFilesGeneration returns a number that changes whenever
// ReloadCachedFiles finds that a file changed. A config built by
// ClientConfig before it changed may hold what the files held before.
func CachedFilesGeneration() uint64 {
	return cachedFilesGeneration.Load()
}

// loadClientFiles returns what the files of k hold, read on the first call
// for k and again by every ReloadCachedFiles that finds them changed.
func loadClientFiles(k clientFilesKey) (*clientFiles, error) {
	if f, ok := cachedClientFiles.Load(k); ok {
		return f.(*clientFiles), nil
	}
	reloadMu.Lock()
	defer reloadMu.Unlock()
	if f, ok := cachedClientFiles.Load(k); ok {
		return f.(*clientFiles), nil
	}

	// The first load reads each file once, as Vitess did before its files
	// could be reloaded, because a file may hold something that is read once
	// and then holds nothing: a key from `--tablet-grpc-key <(vault kv get
	// -field=key secret/tls)` is empty on the second read, and the two reads
	// of readConsistently would agree on the empty file. Only a reload needs
	// two reads that agree, and it can afford to require them: a file it
	// cannot read again has already given what it holds to the config in use.
	contents, err := k.read()
	if err != nil {
		return nil, err
	}
	f, err := contents.parse(k)
	if err != nil {
		return nil, err
	}
	cachedClientFiles.Store(k, f)
	return f, nil
}

// readConsistently reads the files of k until two reads in a row agree, so
// that the contents it returns are of one set of files, rather than, say, the
// old key pair and the new CA of a rotation that replaced the files between
// the reads. ReloadCachedFiles reads this way; the load at startup does not,
// see loadClientFiles.
func (k clientFilesKey) readConsistently() (clientFileContents, error) {
	contents, err := k.read()
	if err != nil {
		return contents, err
	}
	for attempt := 1; ; attempt++ {
		again, err := k.read()
		if err != nil {
			return again, err
		}
		if again.digest() == contents.digest() {
			return contents, nil
		}
		if attempt == maxReadAttempts {
			return again, vterrors.Errorf(vtrpc.Code_UNAVAILABLE, "the tls files cert %s, key %s, ca %s kept changing across %d attempts to read them consistently", k.cert, k.key, k.ca, maxReadAttempts)
		}
		contents = again
	}
}

func (k clientFilesKey) read() (clientFileContents, error) {
	var (
		c   clientFileContents
		err error
	)
	if k.cert != "" {
		if c.cert, err = readFile(k.cert); err != nil {
			return c, vterrors.Errorf(vtrpc.Code_NOT_FOUND, "failed to load tls certificate, cert %s, key: %s: %v", k.cert, k.key, err)
		}
		if c.key, err = readFile(k.key); err != nil {
			return c, vterrors.Errorf(vtrpc.Code_NOT_FOUND, "failed to load tls certificate, cert %s, key: %s: %v", k.cert, k.key, err)
		}
	}
	if k.ca != "" {
		if c.ca, err = readFile(k.ca); err != nil {
			// The cause, as for the certificate and the key above: the path
			// alone leaves an operator looking for a file that is there.
			return c, vterrors.Errorf(vtrpc.Code_NOT_FOUND, "failed to read ca file: %s: %v", k.ca, err)
		}
	}
	return c, nil
}

func (c clientFileContents) digest() [sha256.Size]byte {
	h := sha256.New()
	for _, content := range [][]byte{c.cert, c.key, c.ca} {
		// Length-prefixed, so that no two sets of files digest alike.
		_ = binary.Write(h, binary.BigEndian, uint64(len(content)))
		h.Write(content)
	}
	var digest [sha256.Size]byte
	copy(digest[:], h.Sum(nil))
	return digest
}

func (c clientFileContents) parse(k clientFilesKey) (*clientFiles, error) {
	f := &clientFiles{digest: c.digest()}
	if k.cert != "" {
		crt, err := tls.X509KeyPair(c.cert, c.key)
		if err != nil {
			return nil, vterrors.Errorf(vtrpc.Code_NOT_FOUND, "failed to load tls certificate, cert %s, key: %s: %v", k.cert, k.key, err)
		}
		f.certificates = []tls.Certificate{crt}
	}
	if k.ca != "" {
		f.roots = x509.NewCertPool()
		if !f.roots.AppendCertsFromPEM(c.ca) {
			return nil, vterrors.Errorf(vtrpc.Code_UNKNOWN, "failed to append certificates from ca file: %s", k.ca)
		}
		f.caCertificates = parseX509Certificates(c.ca)
	}
	return f, nil
}

// loadClientCRL returns the checker of the CRLs that the CRL file of w
// holds, and has ReloadCachedFiles watch the file. files is what the caller
// loaded from the other files of w. The CRLs are validated under the CA
// certificates that are cached for them by the time the CRL file is read,
// which a reload may have replaced since, so the files returned, rather than
// files, are what the config is to be built from.
func loadClientCRL(w crlWatch, files *clientFiles) (*clientFiles, *crlChecker, error) {
	if _, watched := watchedCRLs.Load(w); !watched {
		reloadMu.Lock()
		defer reloadMu.Unlock()
	}
	lock, _ := clientCRLLocks.LoadOrStore(w, &sync.Mutex{})
	mu := lock.(*sync.Mutex)
	mu.Lock()
	defer mu.Unlock()
	// Taken under the lock, so that no call stores what is in force for
	// older CA certificates than the ones an earlier call stored it for: a
	// call that was delayed since it loaded its files would drop the CRL of a
	// CA that has been added to the CA file meanwhile.
	if cached, ok := cachedClientFiles.Load(w.files); ok {
		files = cached.(*clientFiles)
	}
	issuers := files.caCertificates
	body, err := readFile(w.crl)
	if err != nil {
		return nil, nil, err
	}
	crls, err := parseCRLSet(w.crl, body)
	if err != nil {
		return nil, nil, err
	}
	var previous []*x509.RevocationList
	if p, ok := clientCRLsInForce.Load(w); ok {
		previous = p.([]*x509.RevocationList)
	}
	// While a CA certificate stays trusted, its last CRL stays in force when
	// the CRL file holds none of it, as for a server: halfway through a
	// rotation to another CA, the CRL file can hold that CA's CRL alone. A
	// config is still built, as one was before, and ReloadCachedFiles reports
	// the CRL file; it is logged here when what is kept changes.
	inForce, missing := keepCRLsOfTrustedCAs(previous, crls, issuers)
	checker, err := newCRLCheckerFrom(inForce, issuers)
	if err != nil {
		return nil, nil, err
	}
	if missing != nil && !sameCRLs(previous, inForce) {
		log.Warn("A client's CRL file holds no CRL of a CA it still trusts; that CA's last CRL stays in force",
			slog.String("crl", w.crl), slog.Any("error", missing))
	}
	clientCRLsInForce.Store(w, inForce)
	watchCRL(w, body)
	return files, checker, nil
}

// sameCRLs reports whether a and b hold the same CRLs, in any order.
func sameCRLs(a, b []*x509.RevocationList) bool {
	if len(a) != len(b) {
		return false
	}
	raws := make(map[string]int, len(a))
	for _, crl := range a {
		raws[string(crl.Raw)]++
	}
	for _, crl := range b {
		if raws[string(crl.Raw)] == 0 {
			return false
		}
		raws[string(crl.Raw)]--
	}
	return true
}

// watchCRL has ReloadCachedFiles watch the CRL file of w, whose
// contents body a config was just built from. When those contents are
// not the ones ReloadCachedFiles last saw, the next reload counts a
// change whatever it finds, so that the configs built from either the
// contents it saw or these are built again: keeping the digest it saw
// would miss a file that changes back, and storing this one would miss
// a change that only ClientConfig has read.
func watchCRL(w crlWatch, body []byte) {
	digest := sha256.Sum256(body)
	if seen, loaded := watchedCRLs.LoadOrStore(w, digest); loaded && seen != digest {
		watchedCRLs.Store(w, [sha256.Size]byte{})
	}
}

// ReloadCachedFiles reads again the certificate, key, CA and CRL files
// of the configs that ClientConfig built, so that the configs it
// builds from then on use what the files now hold. The files of a
// config are loaded together, from two reads of them in a row that
// agree: when any of them cannot be loaded, or they keep changing, the
// config keeps all that was loaded before, and the error is returned.
// A CRL file that cannot be read or parsed, or that the CA of its
// configuration does not validate, is reported, and does not count as
// a change; ClientConfig fails while it stays that way. A CRL file that
// holds no CRL of a CA still trusted, whose last CRL the configs keep
// in force, is reported too, and counts as a change when it changed.
// ReloadCachedFiles reports whether any file changed.
func ReloadCachedFiles() (changed bool, err error) {
	reloadMu.Lock()
	defer reloadMu.Unlock()

	var errs []error
	cachedClientFiles.Range(func(k, cached any) bool {
		key := k.(clientFilesKey)
		contents, err := key.readConsistently()
		if err == nil && contents.digest() == cached.(*clientFiles).digest {
			return true
		}
		var fresh *clientFiles
		if err == nil {
			fresh, err = contents.parse(key)
		}
		if err != nil {
			errs = append(errs, err)
			return true
		}
		cachedClientFiles.Store(k, fresh)
		changed = true
		return true
	})

	// The CRLs are validated under the CAs that the loop above
	// published, as ClientConfig validates them.
	watchedCRLs.Range(func(w, seen any) bool {
		watch := w.(crlWatch)
		body, err := readFile(watch.crl)
		var crls []*x509.RevocationList
		if err == nil {
			crls, err = parseCRLSet(watch.crl, body)
		}
		var missing error
		if err == nil {
			var issuers []*x509.Certificate
			if f, ok := cachedClientFiles.Load(watch.files); ok {
				issuers = f.(*clientFiles).caCertificates
			}
			// The CRLs the configs built from this file check are the ones
			// the next config is built with when the file holds no CRL of a
			// CA still trusted, as loadClientCRL builds it.
			var previous []*x509.RevocationList
			if p, ok := clientCRLsInForce.Load(watch); ok {
				previous = p.([]*x509.RevocationList)
			}
			var inForce []*x509.RevocationList
			inForce, missing = keepCRLsOfTrustedCAs(previous, crls, issuers)
			_, err = newCRLCheckerFrom(inForce, issuers)
		}
		if err != nil {
			errs = append(errs, vterrors.Wrapf(err, "failed to load crl file: %s", watch.crl))
			return true
		}
		// The CRL file is used all the same, with the last CRL of each CA
		// it holds none of, and reported on every reload until it is fixed.
		if missing != nil {
			errs = append(errs, vterrors.Wrapf(missing, "crl file: %s", watch.crl))
		}
		if digest := sha256.Sum256(body); digest != seen.([sha256.Size]byte) {
			// A config built meanwhile may have stored the zero
			// digest, which the next reload then counts as a change.
			watchedCRLs.CompareAndSwap(w, seen, digest)
			changed = true
		}
		return true
	})

	if changed {
		cachedFilesGeneration.Add(1)
	}
	return changed, vterrors.Aggregate(errs)
}
