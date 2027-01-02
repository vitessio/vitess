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
	"bytes"
	"crypto"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"os/signal"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/tlstest"
	"vitess.io/vitess/go/vt/vttls"
)

// liveTLSFiles returns fixed paths under a fresh directory to install
// TLS files at, as a deployment rotates them in place.
func liveTLSFiles(t *testing.T) vttls.ServerTLSFiles {
	live := t.TempDir()
	return vttls.ServerTLSFiles{
		Cert:     path.Join(live, "cert.pem"),
		Key:      path.Join(live, "key.pem"),
		CA:       path.Join(live, "ca.pem"),
		CRL:      path.Join(live, "crl.pem"),
		ServerCA: path.Join(live, "server-ca.pem"),
	}
}

// installTLSFiles copies the server side of certs to the paths of
// files.
func installTLSFiles(t *testing.T, files vttls.ServerTLSFiles, certs tlstest.ClientServerKeyPairs) {
	t.Helper()
	for dst, src := range map[string]string{files.Cert: certs.ServerCert, files.Key: certs.ServerKey, files.CA: certs.ClientCA, files.CRL: certs.ClientCRL, files.ServerCA: certs.ServerCA} {
		copyFile(t, dst, src)
	}
}

func copyFile(t *testing.T, dst, src string) {
	t.Helper()
	b, err := os.ReadFile(src)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(dst, b, 0o600))
}

func readCert(t *testing.T, file string) *x509.Certificate {
	t.Helper()
	b, err := os.ReadFile(file)
	require.NoError(t, err)
	block, _ := pem.Decode(b)
	require.NotNil(t, block)
	cert, err := x509.ParseCertificate(block.Bytes)
	require.NoError(t, err)
	return cert
}

// configSink records the configs a reloader hands over.
type configSink struct {
	mu      sync.Mutex
	configs []*tls.Config
}

func (s *configSink) store(config *tls.Config) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.configs = append(s.configs, config)
}

func (s *configSink) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.configs)
}

func (s *configSink) current() *tls.Config {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.configs[len(s.configs)-1]
}

func (s *configSink) leaf() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.configs[len(s.configs)-1].Certificates[0].Certificate[0]
}

func TestTLSReloaderReloadsOnSignal(t *testing.T) {
	oldCerts := tlstest.CreateClientServerCertPairs(t.TempDir())
	newCerts := tlstest.CreateClientServerCertPairs(t.TempDir())
	files := liveTLSFiles(t)
	installTLSFiles(t, files, oldCerts)

	var sink configSink
	reloader, err := NewTLSReloader(t.Name(), files, tls.VersionTLS12, sink.store)
	require.NoError(t, err)
	require.Equal(t, readCert(t, oldCerts.ServerCert).Raw, sink.leaf())

	signals := make(chan os.Signal, 1)
	reloader.Start(t.Context(), signals, true, 0)
	t.Cleanup(reloader.Stop)

	installTLSFiles(t, files, newCerts)
	signals <- syscall.SIGHUP
	newLeaf := readCert(t, newCerts.ServerCert)
	assert.Eventually(t, func() bool {
		return sink.count() == 2
	}, 30*time.Second, 10*time.Millisecond)
	require.Equal(t, newLeaf.Raw, sink.leaf())
	require.Equal(t, newLeaf.NotAfter.Unix(), tlsCertNotAfter.Counts()[t.Name()])
	require.NotZero(t, tlsReloadSuccessTimestamp.Counts()[t.Name()])
}

// TestTLSReloaderStartOnProcessSignals checks that a server's TLS files
// are reloaded on the process's SIGHUPs only with
// --tls-reload-on-sighup, so that a SIGHUP sent to reload the table
// ACLs, for one, leaves them as they were loaded.
func TestTLSReloaderStartOnProcessSignals(t *testing.T) {
	// Stands for the process's other handlers of SIGHUP, which keep it
	// from terminating the process.
	sighups := make(chan os.Signal, 1)
	signal.Notify(sighups, syscall.SIGHUP)
	t.Cleanup(func() { signal.Stop(sighups) })
	sighup := func() {
		require.NoError(t, syscall.Kill(os.Getpid(), syscall.SIGHUP))
		select {
		case <-sighups:
		case <-time.After(30 * time.Second):
			require.FailNow(t, "the SIGHUP must have been delivered")
		}
	}

	oldCerts := tlstest.CreateClientServerCertPairs(t.TempDir())
	newCerts := tlstest.CreateClientServerCertPairs(t.TempDir())
	files := liveTLSFiles(t)
	installTLSFiles(t, files, oldCerts)

	var ignoring, reloading configSink
	ignorer, err := NewTLSReloader(t.Name()+"-ignoring", files, tls.VersionTLS12, ignoring.store)
	require.NoError(t, err)
	ignorer.StartOnProcessSignals(false, 0)
	t.Cleanup(ignorer.Stop)
	reloader, err := NewTLSReloader(t.Name()+"-reloading", files, tls.VersionTLS12, reloading.store)
	require.NoError(t, err)
	reloader.StartOnProcessSignals(true, 0)
	t.Cleanup(reloader.Stop)

	installTLSFiles(t, files, newCerts)
	sighup()
	assert.Eventually(t, func() bool {
		return reloading.count() == 2
	}, 30*time.Second, 10*time.Millisecond, "a SIGHUP must reload the files with --tls-reload-on-sighup")
	require.Equal(t, readCert(t, newCerts.ServerCert).Raw, reloading.leaf())
	require.Equal(t, 1, ignoring.count(), "a SIGHUP must not reload the files without --tls-reload-on-sighup")
	require.Equal(t, readCert(t, oldCerts.ServerCert).Raw, ignoring.leaf())
}

// TestTLSReloaderStartOnProcessSignalsOnTheIntervalAlone checks that a
// server's TLS files are reloaded on the interval without
// --tls-reload-on-sighup, as for a Kubernetes secret.
func TestTLSReloaderStartOnProcessSignalsOnTheIntervalAlone(t *testing.T) {
	oldCerts := tlstest.CreateClientServerCertPairs(t.TempDir())
	newCerts := tlstest.CreateClientServerCertPairs(t.TempDir())
	files := liveTLSFiles(t)
	installTLSFiles(t, files, oldCerts)

	var sink configSink
	reloader, err := NewTLSReloader(t.Name(), files, tls.VersionTLS12, sink.store)
	require.NoError(t, err)
	reloader.StartOnProcessSignals(false, 10*time.Millisecond)
	t.Cleanup(reloader.Stop)

	installTLSFiles(t, files, newCerts)
	newLeaf := readCert(t, newCerts.ServerCert).Raw
	assert.Eventually(t, func() bool {
		return sink.count() > 1 && bytes.Equal(newLeaf, sink.leaf())
	}, 30*time.Second, 10*time.Millisecond, "the interval must reload the files without --tls-reload-on-sighup")
}

// TestTLSReloaderReloadsTheCRLAloneOnSignal checks that a signal that
// does not reload every file, as vtgate's MySQL server gets without
// --tls-reload-on-sighup, reloads the CRL alone, and keeps the
// certificate, key and CA. TestTLSReloaderReloadCRLRefusesACRLTheCADoesNotValidate
// checks the CA it validates the CRL under.
func TestTLSReloaderReloadsTheCRLAloneOnSignal(t *testing.T) {
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	otherCerts := tlstest.CreateClientServerCertPairs(t.TempDir())
	files := liveTLSFiles(t)
	installTLSFiles(t, files, certs)
	// A CRL of another CA, which revokes none of the clients of certs.
	copyFile(t, files.CRL, otherCerts.ClientCRL)

	var sink configSink
	reloader, err := NewTLSReloader(t.Name(), files, tls.VersionTLS12, sink.store)
	require.NoError(t, err)
	signals := make(chan os.Signal, 1)
	reloader.Start(t.Context(), signals, false, 0)
	t.Cleanup(reloader.Stop)
	client := func(cert, key string) *tls.Config {
		config, err := vttls.ClientConfig(vttls.VerifyIdentity, cert, key, certs.ServerCA, "", certs.ServerName)
		require.NoError(t, err)
		return config
	}
	res := tryTLSHandshake(t, sink.current(), client(certs.RevokedClientCert, certs.RevokedClientKey))
	require.NoError(t, res.serverErr, "the client must be accepted before the CRL revokes it for this test to be meaningful")

	// Every file rotates to other certificates, but for the CRL, which
	// now revokes a client of certs.
	installTLSFiles(t, files, otherCerts)
	copyFile(t, files.CRL, certs.ClientCRL)
	signals <- syscall.SIGHUP
	assert.Eventually(t, func() bool {
		return sink.count() == 2
	}, 30*time.Second, 10*time.Millisecond)

	require.Equal(t, readCert(t, certs.ServerCert).Raw, sink.leaf(), "the server must keep its certificate")
	res = tryTLSHandshake(t, sink.current(), client(certs.ClientCert, certs.ClientKey))
	require.NoError(t, res.serverErr, "the server must keep the CA it was built with")
	res = tryTLSHandshake(t, sink.current(), client(certs.RevokedClientCert, certs.RevokedClientKey))
	require.ErrorContains(t, res.serverErr, "Certificate revoked", "the server must check clients against the reloaded CRL")
}

// TestTLSReloaderAppliesTheCRLWhenAReloadOfEveryFileFails checks that a reload
// of every file, as --tls-reload-on-sighup and --tls-reload-interval ask for,
// still applies the CRL the CRL file holds when it cannot build a config out of
// the files, and counts that reload as a failure. A key that cannot be used
// must not be a reason to keep accepting a client the CRL revokes: a SIGHUP
// without --tls-reload-on-sighup refuses that client whatever else is wrong with
// the files, so reloading every file would otherwise make revocation weaker
// than it was before these files could be reloaded at all.
func TestTLSReloaderAppliesTheCRLWhenAReloadOfEveryFileFails(t *testing.T) {
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	otherCerts := tlstest.CreateClientServerCertPairs(t.TempDir())
	files := liveTLSFiles(t)
	installTLSFiles(t, files, certs)
	// A CRL of another CA, which revokes none of the clients of certs.
	copyFile(t, files.CRL, otherCerts.ClientCRL)

	var sink configSink
	reloader, err := NewTLSReloader(t.Name(), files, tls.VersionTLS12, sink.store)
	require.NoError(t, err)
	signals := make(chan os.Signal, 1)
	reloader.Start(t.Context(), signals, true, 0)
	t.Cleanup(reloader.Stop)
	client := func(cert, key string) *tls.Config {
		config, err := vttls.ClientConfig(vttls.VerifyIdentity, cert, key, certs.ServerCA, "", certs.ServerName)
		require.NoError(t, err)
		return config
	}
	res := tryTLSHandshake(t, sink.current(), client(certs.RevokedClientCert, certs.RevokedClientKey))
	require.NoError(t, res.serverErr, "the client must be accepted before the CRL revokes it for this test to be meaningful")

	// The CRL now revokes a client of certs, and the key file is left empty, as
	// a rotation that wrote the CRL and was still writing the key would leave
	// it. No reload of every file makes a config out of that.
	copyFile(t, files.CRL, certs.ClientCRL)
	require.NoError(t, os.WriteFile(files.Key, nil, 0o600))

	errorsBefore := tlsReloadErrors.Counts()[t.Name()]
	// Zero the gauge of the last successful reload, so that a reload that wrongly
	// reports a success is visible: a real success in the same second as this
	// line would otherwise look the same.
	tlsReloadSuccessTimestamp.Set(t.Name(), 0)
	signals <- syscall.SIGHUP
	assert.Eventually(t, func() bool {
		return sink.count() == 2
	}, 30*time.Second, 10*time.Millisecond,
		"a reload that cannot build a config must still hand over the current config with the CRL the file holds")

	res = tryTLSHandshake(t, sink.current(), client(certs.RevokedClientCert, certs.RevokedClientKey))
	require.ErrorContains(t, res.serverErr, "Certificate revoked", "the failed reload must not hold back the new CRL")
	res = tryTLSHandshake(t, sink.current(), client(certs.ClientCert, certs.ClientKey))
	require.NoError(t, res.serverErr, "the server must keep the CA it was built with")
	require.Equal(t, readCert(t, certs.ServerCert).Raw, sink.leaf(), "the server must keep serving the certificate it had")
	assert.Equal(t, errorsBefore+1, tlsReloadErrors.Counts()[t.Name()],
		"the failed reload must be counted once, whatever the CRL reload does")
	assert.Zero(t, tlsReloadSuccessTimestamp.Counts()[t.Name()],
		"a reload that made no config is a failed reload whatever its CRL reload did, and must not move the time of the last successful reload")
}

// TestTLSReloaderKeepsTheLastCRLOfAnIntermediateWhileTheCAFileKeepsItsCertificates
// checks that the last CRL of an intermediate CA that only the clients' chains
// hold stays in force while the CA file keeps every certificate it held. With
// only the root in the CA file, a CRL file that then holds another CA's CRL
// alone, halfway through a rotation, says nothing about the intermediate that
// issues the clients' certificates: dropping its CRL would admit a client it
// revokes. Neither does a CA file that gains the other CA's root next to the
// first, the first step of a rotation. Once the CA file loses the root, so may
// what the clients chain to, and its CRL goes.
func TestTLSReloaderKeepsTheLastCRLOfAnIntermediateWhileTheCAFileKeepsItsCertificates(t *testing.T) {
	// Only a process that reloads its TLS files keeps the last CRL of an issuer.
	vttls.SetFilesReloadedForTest(t, true)
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	other := tlstest.CreateClientServerCertPairs(t.TempDir())
	root := path.Join(path.Dir(certs.ClientCA), "ca-cert.pem")
	files := liveTLSFiles(t)
	installTLSFiles(t, files, certs)
	copyFile(t, files.CA, root)
	key, err := os.ReadFile(files.Key)
	require.NoError(t, err)

	var sink configSink
	reloader, err := NewTLSReloader(t.Name(), files, tls.VersionTLS12, sink.store)
	require.NoError(t, err)
	// The clients present their certificate followed by the intermediate's,
	// which the server needs to build their chain to the root.
	handshake := func(cert, key string) tlsHandshakeResult {
		t.Helper()
		chain := path.Join(t.TempDir(), "chain.pem")
		leaf, err := os.ReadFile(cert)
		require.NoError(t, err)
		intermediate, err := os.ReadFile(certs.ClientCA)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(chain, append(leaf, intermediate...), 0o600))
		config, err := vttls.ClientConfig(vttls.VerifyIdentity, chain, key, certs.ServerCA, "", certs.ServerName)
		require.NoError(t, err)
		return tryTLSHandshake(t, sink.current(), config)
	}
	revoked := func() tlsHandshakeResult { return handshake(certs.RevokedClientCert, certs.RevokedClientKey) }
	require.ErrorContains(t, revoked().serverErr, "Certificate revoked", "the intermediate's CRL must revoke this client for this test to be meaningful")
	require.NoError(t, handshake(certs.ClientCert, certs.ClientKey).serverErr, "a client of the intermediate that no CRL revokes must be accepted for this test to be meaningful")
	intermediate := readCert(t, certs.ClientCA).Subject.String()

	// The key is unusable, and the CRL file holds another CA's CRL: this reload
	// makes no config, and keeps the intermediate's CRL with the CRL file's.
	require.NoError(t, os.WriteFile(files.Key, nil, 0o600))
	copyFile(t, files.CRL, other.ClientCRL)
	require.Error(t, reloader.Reload(false))
	require.ErrorContains(t, revoked().serverErr, "Certificate revoked", "a failed reload must keep the last CRL of an intermediate while the CA file stays the same")

	// The key is back, and the CRL file still holds the other CA's CRL alone:
	// the reload makes a config, keeps the intermediate's CRL, and says so.
	require.NoError(t, os.WriteFile(files.Key, key, 0o600))
	require.ErrorContains(t, reloader.Reload(false), intermediate, "a CRL file that holds no CRL of an intermediate still trusted must be reported, naming it")
	require.ErrorContains(t, revoked().serverErr, "Certificate revoked", "a reload that succeeds must keep the last CRL of an intermediate while the CA file stays the same")
	require.NoError(t, handshake(certs.ClientCert, certs.ClientKey).serverErr, "a client of the intermediate that no CRL revokes must still be accepted")

	// The CA file gains the other CA's root next to the first: every chain the
	// clients built still holds, and the intermediate's CRL stays.
	rootPEM, err := os.ReadFile(root)
	require.NoError(t, err)
	otherRoot := path.Join(path.Dir(other.ClientCA), "ca-cert.pem")
	otherRootPEM, err := os.ReadFile(otherRoot)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(files.CA, append(rootPEM, otherRootPEM...), 0o600))
	require.ErrorContains(t, reloader.Reload(false), intermediate, "a CA file that only gains a root must not clear the report of the intermediate's CRL")
	require.ErrorContains(t, revoked().serverErr, "Certificate revoked", "a CA file that only gains a root must keep the last CRL of an intermediate")

	// The CA file loses the first root: the intermediate's CRL is dropped.
	copyFile(t, files.CA, otherRoot)
	require.NoError(t, reloader.Reload(false))
	assert.Len(t, reloader.crls, 1, "the CRL of an intermediate must be dropped once the CA file loses a certificate it held")
}

// TestTLSReloaderReloadCRLKeepsTheLastCRLOnlyWhileFilesAreReloaded checks the
// CRL-only reload, which a SIGHUP makes for vtgate's MySQL server without
// --tls-reload-on-sighup. In a process that reloads its files on a timer, it
// keeps the last CRL of a CA still trusted when the CRL file holds another
// CA's CRL alone, as every other reload does. In a process that does not
// reload its files, it takes the CRL file as it is, as Vitess did before.
func TestTLSReloaderReloadCRLKeepsTheLastCRLOnlyWhileFilesAreReloaded(t *testing.T) {
	for _, reloaded := range []bool{true, false} {
		t.Run(fmt.Sprintf("reloaded=%v", reloaded), func(t *testing.T) {
			vttls.SetFilesReloadedForTest(t, reloaded)
			certs := tlstest.CreateClientServerCertPairs(t.TempDir())
			other := tlstest.CreateClientServerCertPairs(t.TempDir())
			files := liveTLSFiles(t)
			installTLSFiles(t, files, certs)

			var sink configSink
			reloader, err := NewTLSReloader(t.Name(), files, tls.VersionTLS12, sink.store)
			require.NoError(t, err)
			revoked := func() tlsHandshakeResult {
				config, err := vttls.ClientConfig(vttls.VerifyIdentity, certs.RevokedClientCert, certs.RevokedClientKey, certs.ServerCA, "", certs.ServerName)
				require.NoError(t, err)
				return tryTLSHandshake(t, sink.current(), config)
			}
			require.ErrorContains(t, revoked().serverErr, "Certificate revoked", "the CRL in force must revoke this client for this test to be meaningful")

			copyFile(t, files.CRL, other.ClientCRL)
			err = reloader.ReloadCRL()
			if !reloaded {
				require.NoError(t, err)
				require.NoError(t, revoked().serverErr, "a process that does not reload its files must take the CRL file as it is")
				return
			}
			require.ErrorContains(t, err, "whose last CRL therefore stays in force", "a CRL file that holds no CRL of a CA still trusted must be reported")
			require.ErrorContains(t, revoked().serverErr, "Certificate revoked", "a CRL-only reload must keep the last CRL of a CA still trusted")
		})
	}
}

// replaceWithNamedPipe replaces the file at path with a named pipe that no
// process writes to, as one whose one-shot writer has exited is.
func replaceWithNamedPipe(t *testing.T, path string) {
	t.Helper()
	require.NoError(t, os.Remove(path))
	require.NoError(t, syscall.Mkfifo(path, 0o600))
}

// returnsWithin runs reload, which may read the named pipe pipe, and returns
// its error, failing the test if it does not return within 30 seconds. It then
// releases the reads that reload waits on, one by one, so that a reload left
// waiting on the pipe does not hold up the tests after this one.
func returnsWithin(t *testing.T, pipe string, reload func() error) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- reload() }()
	select {
	case err := <-done:
		return err
	case <-time.After(30 * time.Second):
		t.Errorf("a reload must not wait on the named pipe %s", pipe)
	}
	for {
		// Opening a named pipe to write without waiting succeeds only while
		// a reader waits on it, and closing it ends that reader's read.
		if w, err := os.OpenFile(pipe, os.O_WRONLY|syscall.O_NONBLOCK, 0); err == nil {
			w.Close()
		}
		select {
		case err := <-done:
			return err
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// TestTLSReloaderRefusesANamedPipe checks that a reload of a process that
// reloads its files, of every file or of the CRL alone, refuses a file that is
// a named pipe rather than open it: opening one whose one-shot writer has
// exited waits for another writer, and would hold up that reload, every reload
// after it, and Stop, for good.
func TestTLSReloaderRefusesANamedPipe(t *testing.T) {
	vttls.SetFilesReloadedForTest(t, true)
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	files := liveTLSFiles(t)
	installTLSFiles(t, files, certs)
	var sink configSink
	reloader, err := NewTLSReloader(t.Name(), files, tls.VersionTLS12, sink.store)
	require.NoError(t, err)

	replaceWithNamedPipe(t, files.Key)
	err = returnsWithin(t, files.Key, func() error { return reloader.Reload(false) })
	require.ErrorContains(t, err, files.Key+" is a named pipe, not a regular file", "a reload must refuse a key file that is a named pipe, naming it")

	require.NoError(t, os.Remove(files.Key))
	copyFile(t, files.Key, certs.ServerKey)
	replaceWithNamedPipe(t, files.CRL)
	configs := sink.count()
	err = returnsWithin(t, files.CRL, reloader.ReloadCRL)
	require.ErrorContains(t, err, files.CRL+" is a named pipe, not a regular file", "a CRL-only reload must refuse a CRL file that is a named pipe, naming it")
	require.Equal(t, configs, sink.count(), "a CRL-only reload that refuses the CRL file must keep the config in use")
}

// TestTLSReloaderTakesANamedPipeAsBeforeWithoutTheFlags checks that the
// SIGHUP of a process that does not reload its files, which reloads the CRL
// alone, takes a CRL file that is a named pipe as Vitess did before reloads:
// it reads it once, and applies what a writer that serves it once gives. It
// also checks that Stop does not wait for such a reload that waits on the
// pipe, which nothing waited for before reloads.
func TestTLSReloaderTakesANamedPipeAsBeforeWithoutTheFlags(t *testing.T) {
	vttls.SetFilesReloadedForTest(t, false)
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	files := liveTLSFiles(t)
	installTLSFiles(t, files, certs)
	crl, err := os.ReadFile(certs.ClientCRL)
	require.NoError(t, err)
	var sink configSink
	reloader, err := NewTLSReloader(t.Name(), files, tls.VersionTLS12, sink.store)
	require.NoError(t, err)

	replaceWithNamedPipe(t, files.CRL)
	written := make(chan error, 1)
	go func() {
		w, err := os.OpenFile(files.CRL, os.O_WRONLY, 0)
		if err != nil {
			written <- err
			return
		}
		_, err = w.Write(crl)
		written <- errors.Join(err, w.Close())
	}()
	configs := sink.count()
	require.NoError(t, returnsWithin(t, files.CRL, reloader.ReloadCRL), "the CRL-only reload of a process that does not reload its files must take a CRL file that is a named pipe")
	require.NoError(t, <-written)
	require.Equal(t, configs+1, sink.count(), "the CRL-only reload must apply what the named pipe gave")

	// A SIGHUP whose reload waits on the pipe, which a writer holds open
	// without writing, does not hold up Stop.
	signals := make(chan os.Signal, 1)
	reloader.Start(t.Context(), signals, false, 0)
	signals <- syscall.SIGHUP
	var writer *os.File
	require.Eventually(t, func() bool {
		// Opening a named pipe to write without waiting succeeds once a
		// reader waits on it.
		writer, err = os.OpenFile(files.CRL, os.O_WRONLY|syscall.O_NONBLOCK, 0)
		return err == nil
	}, 30*time.Second, time.Millisecond, "the reload must come to read the named pipe")
	t.Cleanup(func() { writer.Close() })
	stopped := make(chan struct{})
	go func() {
		reloader.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(30 * time.Second):
		t.Error("Stop must not wait for a reload that waits on a named pipe")
		writer.Close()
		<-stopped
	}
}

// TestTLSReloaderCRLReloadRefusesACRLFileCutOffMidWrite checks that the
// reload of the CRL alone, in a process that reloads its files, refuses a CRL
// file that ends in an incomplete PEM block, as a reload of every file does,
// and keeps the config in use, rather than apply the CRLs written so far, and
// that the CRL-only SIGHUP of a process that does not takes the file as Vitess
// did before reloads.
func TestTLSReloaderCRLReloadRefusesACRLFileCutOffMidWrite(t *testing.T) {
	for _, reloaded := range []bool{true, false} {
		t.Run(fmt.Sprintf("reloaded=%v", reloaded), func(t *testing.T) {
			vttls.SetFilesReloadedForTest(t, reloaded)
			certs := tlstest.CreateClientServerCertPairs(t.TempDir())
			other := tlstest.CreateClientServerCertPairs(t.TempDir())
			files := liveTLSFiles(t)
			installTLSFiles(t, files, certs)
			// The CA file trusts both CAs, and the CRL file holds both CRLs.
			first, err := os.ReadFile(certs.ClientCA)
			require.NoError(t, err)
			second, err := os.ReadFile(other.ClientCA)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(files.CA, append(append([]byte(nil), first...), second...), 0o600))
			firstCRL, err := os.ReadFile(certs.ClientCRL)
			require.NoError(t, err)
			secondCRL, err := os.ReadFile(other.ClientCRL)
			require.NoError(t, err)
			whole := append(append([]byte(nil), firstCRL...), secondCRL...)
			require.NoError(t, os.WriteFile(files.CRL, whole, 0o600))
			var sink configSink
			reloader, err := NewTLSReloader(t.Name(), files, tls.VersionTLS12, sink.store)
			require.NoError(t, err)

			// The CRL file is read while it is rewritten, halfway through the
			// second CRL.
			require.NoError(t, os.WriteFile(files.CRL, whole[:len(firstCRL)+len(secondCRL)/2], 0o600))
			configs := sink.count()
			err = reloader.ReloadCRL()
			if reloaded {
				require.ErrorContains(t, err, "incomplete PEM block")
				require.Equal(t, configs, sink.count(), "a CRL-only reload that finds the CRL file cut off must keep the config in use")
				return
			}
			if err != nil {
				require.NotContains(t, err.Error(), "incomplete PEM block")
			}
			require.Equal(t, configs+1, sink.count(), "the CRL-only SIGHUP of a process that does not reload its files must take the CRL file as it is")
		})
	}
}

// TestTLSReloaderRefusesAFileCutOffMidWrite checks that a reload that finds a
// file that ends in an incomplete PEM block, as one read while it is written
// does, keeps the previous config. Loaded as it is, a CA file for two CAs cut
// in the second would refuse that CA's clients until the next reload.
func TestTLSReloaderRefusesAFileCutOffMidWrite(t *testing.T) {
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	other := tlstest.CreateClientServerCertPairs(t.TempDir())
	files := liveTLSFiles(t)
	installTLSFiles(t, files, certs)
	// The CA file trusts both CAs, and the CRL file holds both CRLs.
	first, err := os.ReadFile(certs.ClientCA)
	require.NoError(t, err)
	second, err := os.ReadFile(other.ClientCA)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(files.CA, append(append([]byte(nil), first...), second...), 0o600))
	firstCRL, err := os.ReadFile(certs.ClientCRL)
	require.NoError(t, err)
	secondCRL, err := os.ReadFile(other.ClientCRL)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(files.CRL, append(append([]byte(nil), firstCRL...), secondCRL...), 0o600))

	var sink configSink
	reloader, err := NewTLSReloader(t.Name(), files, tls.VersionTLS12, sink.store)
	require.NoError(t, err)
	otherClient := func() tlsHandshakeResult {
		config, err := vttls.ClientConfig(vttls.VerifyIdentity, other.ClientCert, other.ClientKey, certs.ServerCA, "", certs.ServerName)
		require.NoError(t, err)
		return tryTLSHandshake(t, sink.current(), config)
	}
	require.NoError(t, otherClient().serverErr, "the second CA's client must be accepted for this test to be meaningful")

	// The CA file is read while it is rewritten, halfway through the second CA.
	require.NoError(t, os.WriteFile(files.CA, append(append([]byte(nil), first...), second[:len(second)/2]...), 0o600))
	require.ErrorContains(t, reloader.Reload(false), "incomplete PEM block")
	assert.Equal(t, append(append([]byte(nil), first...), second...), reloader.ca.Contents, "a reload that finds a file cut off must keep the CA file it loaded before")
	require.NoError(t, otherClient().serverErr, "the previous config must stay in place, trusting the second CA")

	// Once the file is whole again, the reload takes it.
	require.NoError(t, os.WriteFile(files.CA, append(append([]byte(nil), first...), second...), 0o600))
	require.NoError(t, reloader.Reload(true))
	require.NoError(t, otherClient().serverErr)

	// A file that already ended so when the server started, which it loads as
	// it did before, is not one caught while it is written: the reloads that
	// find it unchanged must not fail on it.
	require.NoError(t, os.WriteFile(files.CA, append(append([]byte(nil), first...), second[:len(second)/2]...), 0o600))
	var startedSink configSink
	started, err := NewTLSReloader(t.Name()+"-started", files, tls.VersionTLS12, startedSink.store)
	require.NoError(t, err, "a server must still start with a file whose last PEM block is cut off")
	require.NoError(t, started.Reload(false))
	require.NoError(t, started.Reload(true), "a reload must not refuse a file that has not changed since it was loaded")
}

// TestTLSReloaderReloadCRLTakesWhatTheCRLFileHolds checks that a reload of the
// CRL alone replaces the CRL of a CA in force with the one the CRL file holds,
// rather than keeping the CRLs of every file it loaded before. An operator who
// revoked a client by mistake and put the earlier CRL file back must see the
// client accepted again, and a process that is given a new CRL every day must
// not hold on to all of them.
func TestTLSReloaderReloadCRLTakesWhatTheCRLFileHolds(t *testing.T) {
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	files := liveTLSFiles(t)
	installTLSFiles(t, files, certs)
	// An earlier CRL of the CA, which revokes none of its clients.
	earlier := path.Join(t.TempDir(), "earlier-crl.pem")
	writeCRLThatRevokesNothing(t, earlier, certs.ClientCA, 1)
	copyFile(t, files.CRL, earlier)

	var sink configSink
	reloader, err := NewTLSReloader(t.Name(), files, tls.VersionTLS12, sink.store)
	require.NoError(t, err)
	revoked := func() tlsHandshakeResult {
		config, err := vttls.ClientConfig(vttls.VerifyIdentity, certs.RevokedClientCert, certs.RevokedClientKey, certs.ServerCA, "", certs.ServerName)
		require.NoError(t, err)
		return tryTLSHandshake(t, sink.current(), config)
	}
	require.NoError(t, revoked().serverErr, "the client must be accepted before a CRL revokes it for this test to be meaningful")

	copyFile(t, files.CRL, certs.ClientCRL)
	require.NoError(t, reloader.ReloadCRL())
	require.ErrorContains(t, revoked().serverErr, "Certificate revoked", "the new CRL must revoke the client for this test to be meaningful")

	// The earlier CRL file is put back, as an operator undoing a mistaken
	// revocation would.
	copyFile(t, files.CRL, earlier)
	require.NoError(t, reloader.ReloadCRL())
	require.NoError(t, revoked().serverErr, "a reload of the CRL alone must apply what the file holds now, not the CRLs of the files before it")
	assert.Len(t, reloader.crls, 1, "the reloader must not keep the CRLs of earlier files")
}

// writeCRLThatRevokesNothing writes to file a CRL of the given number that the
// CA file ca signs and that lists no revocation.
func writeCRLThatRevokesNothing(t *testing.T, file, ca string, number int64) {
	t.Helper()
	keyPair, err := tls.LoadX509KeyPair(ca, strings.TrimSuffix(ca, "-cert.pem")+"-key.pem")
	require.NoError(t, err)
	der, err := x509.CreateRevocationList(rand.Reader, &x509.RevocationList{
		Number:     big.NewInt(number),
		ThisUpdate: time.Now().Add(-time.Hour),
		NextUpdate: time.Now().Add(24 * time.Hour),
	}, readCert(t, ca), keyPair.PrivateKey.(crypto.Signer))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(file, pem.EncodeToMemory(&pem.Block{Type: "X509 CRL", Bytes: der}), 0o600))
}

// TestTLSReloaderKeepsTheLastCRLOfATrustedCAWhenTheCRLFileLandsFirst checks
// that a reload that succeeds keeps the last CRL of a CA it still trusts when
// the CRL file holds none of it. A rotation to another CA that copies the CRL
// file first leaves the old certificate, key and CA in place, which make a
// config, and the new CA's CRL says nothing about the old CA: without the old
// CA's last CRL, a client the server refuses a moment before is admitted, and
// a failed reload after it has nothing left to keep.
func TestTLSReloaderKeepsTheLastCRLOfATrustedCAWhenTheCRLFileLandsFirst(t *testing.T) {
	// Only a process that reloads its TLS files keeps the last CRL of an issuer.
	vttls.SetFilesReloadedForTest(t, true)
	oldCerts := tlstest.CreateClientServerCertPairs(t.TempDir())
	newCerts := tlstest.CreateClientServerCertPairs(t.TempDir())
	files := liveTLSFiles(t)
	installTLSFiles(t, files, oldCerts)

	var sink configSink
	reloader, err := NewTLSReloader(t.Name(), files, tls.VersionTLS12, sink.store)
	require.NoError(t, err)
	client := func(certs tlstest.ClientServerKeyPairs, cert, key string) *tls.Config {
		config, err := vttls.ClientConfig(vttls.VerifyIdentity, cert, key, certs.ServerCA, "", certs.ServerName)
		require.NoError(t, err)
		return config
	}
	revoked := func() tlsHandshakeResult {
		return tryTLSHandshake(t, sink.current(), client(oldCerts, oldCerts.RevokedClientCert, oldCerts.RevokedClientKey))
	}
	require.ErrorContains(t, revoked().serverErr, "Certificate revoked", "the CRL in force must revoke this client for this test to be meaningful")
	tlsReloadSuccessTimestamp.Set(t.Name(), 0)

	// The new CA's CRL lands first. The old certificate, key and CA still make
	// a config, which keeps the old CA's last CRL, and the reload reports the
	// CRL file, on every reload until it is fixed.
	copyFile(t, files.CRL, newCerts.ClientCRL)
	errorsBefore := tlsReloadErrors.Counts()[t.Name()]
	require.ErrorContains(t, reloader.Reload(false), "whose last CRL therefore stays in force")
	require.ErrorContains(t, revoked().serverErr, "Certificate revoked",
		"the CRL of a CA that is not in use yet must not drop the last CRL of the CA still trusted")
	res := tryTLSHandshake(t, sink.current(), client(oldCerts, oldCerts.ClientCert, oldCerts.ClientKey))
	require.NoError(t, res.serverErr, "a client of the CA in force that no CRL revokes must still be accepted")
	require.ErrorContains(t, reloader.Reload(false), "whose last CRL therefore stays in force", "a reload that finds the files unchanged must report the CRL file again")
	assert.Equal(t, errorsBefore+2, tlsReloadErrors.Counts()[t.Name()])
	assert.Zero(t, tlsReloadSuccessTimestamp.Counts()[t.Name()], "a reload that kept the last CRL of a CA is not a successful one")

	// A failed reload after it still has the old CA's last CRL to keep.
	require.NoError(t, os.WriteFile(files.Key, nil, 0o600))
	require.Error(t, reloader.Reload(false))
	require.ErrorContains(t, revoked().serverErr, "Certificate revoked", "a failed reload must keep the last CRL of the CA still trusted")

	// The rotation finishes: the old CA is no longer trusted, and nothing of
	// its CRL is kept.
	installTLSFiles(t, files, newCerts)
	require.NoError(t, reloader.Reload(false))
	res = tryTLSHandshake(t, sink.current(), client(newCerts, newCerts.RevokedClientCert, newCerts.RevokedClientKey))
	require.ErrorContains(t, res.serverErr, "Certificate revoked", "the reloaded config must check clients against the CRL of its own CA")
	res = tryTLSHandshake(t, sink.current(), client(newCerts, newCerts.ClientCert, newCerts.ClientKey))
	require.NoError(t, res.serverErr)
	assert.Len(t, reloader.crls, 1, "the last CRL of a CA no longer trusted must be dropped")
}

// TestTLSReloaderKeepsRevocationsAlreadyInForceWhenTheCRLFileIsAnotherCAs checks
// that the CRL a failed reload falls back to keeps the revocations already in
// force. Halfway through a rotation to another CA the CRL file holds that CA's
// CRL, which says nothing about the CA the server still trusts, and on its own it
// revokes nobody: applying it in place of the CRL in force admitted a client the
// server refuses a moment before, and kept it admitted until a reload succeeded,
// which is the opposite of what the fallback is for.
func TestTLSReloaderKeepsRevocationsAlreadyInForceWhenTheCRLFileIsAnotherCAs(t *testing.T) {
	// Only a process that reloads its TLS files keeps the last CRL of an issuer.
	vttls.SetFilesReloadedForTest(t, true)
	oldCerts := tlstest.CreateClientServerCertPairs(t.TempDir())
	newCerts := tlstest.CreateClientServerCertPairs(t.TempDir())
	files := liveTLSFiles(t)
	installTLSFiles(t, files, oldCerts)

	var sink configSink
	reloader, err := NewTLSReloader(t.Name(), files, tls.VersionTLS12, sink.store)
	require.NoError(t, err)
	client := func(certs tlstest.ClientServerKeyPairs, cert, key string) *tls.Config {
		config, err := vttls.ClientConfig(vttls.VerifyIdentity, cert, key, certs.ServerCA, "", certs.ServerName)
		require.NoError(t, err)
		return config
	}
	revoked := func() tlsHandshakeResult {
		return tryTLSHandshake(t, sink.current(), client(oldCerts, oldCerts.RevokedClientCert, oldCerts.RevokedClientKey))
	}
	res := revoked()
	require.ErrorContains(t, res.serverErr, "Certificate revoked", "the CRL in force must revoke this client for this test to be meaningful")
	res = tryTLSHandshake(t, sink.current(), client(oldCerts, oldCerts.ClientCert, oldCerts.ClientKey))
	require.NoError(t, res.serverErr, "the server must trust this client's CA for this test to be meaningful")

	// The files rotate to another CA's set, with the key not written yet, as a
	// rotation that copied the CRL before it finished the key leaves them. No
	// reload of every file makes a config out of that, and the CRL file now holds
	// the new CA's CRL, which revokes nobody of the CA in force.
	installTLSFiles(t, files, newCerts)
	require.NoError(t, os.WriteFile(files.Key, nil, 0o600))

	errorsBefore := tlsReloadErrors.Counts()[t.Name()]
	require.Error(t, reloader.Reload(false), "a key file that is empty makes no config")
	assert.Equal(t, errorsBefore+1, tlsReloadErrors.Counts()[t.Name()])

	res = revoked()
	require.ErrorContains(t, res.serverErr, "Certificate revoked",
		"the CRL of a CA that is not in use yet revokes nobody of the CA in force, so it must not drop the revocations already in force")
	res = tryTLSHandshake(t, sink.current(), client(oldCerts, oldCerts.ClientCert, oldCerts.ClientKey))
	require.NoError(t, res.serverErr, "a client of the CA in force that no CRL revokes must still be accepted")
	require.Equal(t, readCert(t, oldCerts.ServerCert).Raw, sink.leaf(), "the server must keep serving the certificate it had")

	// A CRL file that holds nothing is reported rather than obeyed: an empty
	// file, as a rotation that truncated it leaves one, must not stand between a
	// server and the revocations it already enforces.
	require.NoError(t, os.WriteFile(files.CRL, nil, 0o600))
	require.Error(t, reloader.Reload(false), "a CRL file that holds no CRL is a file that cannot be used")
	res = revoked()
	require.ErrorContains(t, res.serverErr, "Certificate revoked",
		"a CRL file that holds nothing is reported, and leaves the revocations already in force alone")

	// The rotation finishes, and the config built from the new files checks
	// clients against the new CA and its CRL alone: what the old CA revoked is
	// nothing to the new one, and no revocation of a CA no longer trusted is kept
	// to refuse a client of the new one.
	installTLSFiles(t, files, newCerts)
	require.NoError(t, reloader.Reload(false))
	res = tryTLSHandshake(t, sink.current(), client(newCerts, newCerts.RevokedClientCert, newCerts.RevokedClientKey))
	require.ErrorContains(t, res.serverErr, "Certificate revoked", "the reloaded config must check clients against the CRL of its own CA")
	res = tryTLSHandshake(t, sink.current(), client(newCerts, newCerts.ClientCert, newCerts.ClientKey))
	require.NoError(t, res.serverErr)
}

// TestTLSReloaderFallbackKeepsWhatAnEarlierFailedReloadApplied checks that the
// CRLs a reload of every file that made no config applied are the ones the next
// failed reload keeps, and that a reload that succeeds keeps them too while the
// CRL file holds no CRL of the CA. A rotation can fail more than once in a row,
// and a CRL file that holds another CA's CRL on the second try must not admit
// the client the first try revoked.
func TestTLSReloaderFallbackKeepsWhatAnEarlierFailedReloadApplied(t *testing.T) {
	// Only a process that reloads its TLS files keeps the last CRL of an issuer.
	vttls.SetFilesReloadedForTest(t, true)
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	otherCerts := tlstest.CreateClientServerCertPairs(t.TempDir())
	files := liveTLSFiles(t)
	installTLSFiles(t, files, certs)
	// A CRL of another CA, which revokes none of the clients of certs.
	copyFile(t, files.CRL, otherCerts.ClientCRL)
	key, err := os.ReadFile(files.Key)
	require.NoError(t, err)

	var sink configSink
	reloader, err := NewTLSReloader(t.Name(), files, tls.VersionTLS12, sink.store)
	require.NoError(t, err)
	revoked := func() tlsHandshakeResult {
		config, err := vttls.ClientConfig(vttls.VerifyIdentity, certs.RevokedClientCert, certs.RevokedClientKey, certs.ServerCA, "", certs.ServerName)
		require.NoError(t, err)
		return tryTLSHandshake(t, sink.current(), config)
	}
	require.NoError(t, revoked().serverErr, "the client must be accepted before a CRL revokes it for this test to be meaningful")

	// The key is unusable, and the CRL file now revokes the client: this reload
	// makes no config, and applies the CRL.
	require.NoError(t, os.WriteFile(files.Key, nil, 0o600))
	copyFile(t, files.CRL, certs.ClientCRL)
	require.Error(t, reloader.Reload(false))
	require.ErrorContains(t, revoked().serverErr, "Certificate revoked", "the failed reload must apply the CRL the file holds")

	// The next failed reload finds another CA's CRL in the file, which revokes
	// nobody of certs: what the first one applied must stay in force.
	copyFile(t, files.CRL, otherCerts.ClientCRL)
	require.Error(t, reloader.Reload(false))
	require.ErrorContains(t, revoked().serverErr, "Certificate revoked", "a second failed reload must keep what the first one applied")

	// A reload that succeeds keeps them too, since the CRL file still holds no
	// CRL of the CA, and reports that.
	require.NoError(t, os.WriteFile(files.Key, key, 0o600))
	require.ErrorContains(t, reloader.Reload(false), "whose last CRL therefore stays in force")
	require.ErrorContains(t, revoked().serverErr, "Certificate revoked", "a reload that succeeds must keep the last CRL of the CA still trusted")

	// A CRL of the CA in the CRL file is taken as it is, even an earlier one.
	// The other CA's CRL, which the CRL file held before, is still kept and
	// reported: while the CA file stays the same, the reloader cannot tell it
	// from the CRL of an intermediate CA that only a client's chain holds.
	writeCRLThatRevokesNothing(t, files.CRL, certs.ClientCA, 1)
	err = reloader.Reload(false)
	require.ErrorContains(t, err, readCert(t, otherCerts.ClientCA).Subject.String())
	assert.NotContains(t, err.Error(), readCert(t, certs.ClientCA).Subject.String(), "the CRL file holds a CRL of the CA, so nothing of the CA's must be kept")
	require.NoError(t, revoked().serverErr, "a CRL file that holds a CRL of the CA must take effect")
}

// TestTLSReloaderReloadCRLRefusesACRLTheCADoesNotValidate checks that
// ReloadCRL validates the CRL under the CA the config was built from,
// rather than under no CA or the CA file on disk, and keeps the previous
// config when the CA does not validate it, as the MySQL server's CRL
// reload did before --tls-reload-on-sighup.
func TestTLSReloaderReloadCRLRefusesACRLTheCADoesNotValidate(t *testing.T) {
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	otherCerts := tlstest.CreateClientServerCertPairs(t.TempDir())
	files := liveTLSFiles(t)
	installTLSFiles(t, files, certs)

	var sink configSink
	reloader, err := NewTLSReloader(t.Name(), files, tls.VersionTLS12, sink.store)
	require.NoError(t, err)
	client := func(cert, key string) *tls.Config {
		config, err := vttls.ClientConfig(vttls.VerifyIdentity, cert, key, certs.ServerCA, "", certs.ServerName)
		require.NoError(t, err)
		return config
	}
	res := tryTLSHandshake(t, sink.current(), client(certs.RevokedClientCert, certs.RevokedClientKey))
	require.ErrorContains(t, res.serverErr, "Certificate revoked", "the server must start with the CRL for this test to be meaningful")

	// The other files rotate, so that the CA file on disk does not
	// issue the CRL, which passes over it rather than refusing it. The
	// CRL is the same, but for one bit of its signature.
	installTLSFiles(t, files, otherCerts)
	b, err := os.ReadFile(certs.ClientCRL)
	require.NoError(t, err)
	block, _ := pem.Decode(b)
	require.NotNil(t, block)
	block.Bytes[len(block.Bytes)-1] ^= 1
	require.NoError(t, os.WriteFile(files.CRL, pem.EncodeToMemory(block), 0o600))

	errorsBefore := tlsReloadErrors.Counts()[t.Name()]
	tlsReloadSuccessTimestamp.Set(t.Name(), 0)
	require.Error(t, reloader.ReloadCRL(), "the CA the config was built from must not validate the CRL")
	assert.Equal(t, errorsBefore+1, tlsReloadErrors.Counts()[t.Name()], "the failed reload must be counted")
	assert.Zero(t, tlsReloadSuccessTimestamp.Counts()[t.Name()], "a CRL reload that failed is not a success to report")
	require.Equal(t, 1, sink.count(), "the previous config must stay in place")
	res = tryTLSHandshake(t, sink.current(), client(certs.ClientCert, certs.ClientKey))
	require.NoError(t, res.serverErr, "the server must keep accepting a client the previous CRL does not revoke")
	res = tryTLSHandshake(t, sink.current(), client(certs.RevokedClientCert, certs.RevokedClientKey))
	require.ErrorContains(t, res.serverErr, "Certificate revoked", "the server must keep the previous CRL")
}

// TestTLSReloaderReloadsAfterACRLOnlyReload checks that once a signal
// reloaded the CRL alone, the next reload on the interval builds the
// config from the files again, even when they are back to what the last
// full load read, rather than skipping them as unchanged and keeping the
// CRL that the file no longer holds.
func TestTLSReloaderReloadsAfterACRLOnlyReload(t *testing.T) {
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	files := liveTLSFiles(t)
	installTLSFiles(t, files, certs)
	// An earlier CRL of the CA, which revokes none of its clients.
	earlier := path.Join(t.TempDir(), "earlier-crl.pem")
	writeCRLThatRevokesNothing(t, earlier, certs.ClientCA, 1)
	copyFile(t, files.CRL, earlier)

	var sink configSink
	reloader, err := NewTLSReloader(t.Name(), files, tls.VersionTLS12, sink.store)
	require.NoError(t, err)
	revokedClient, err := vttls.ClientConfig(vttls.VerifyIdentity, certs.RevokedClientCert, certs.RevokedClientKey, certs.ServerCA, "", certs.ServerName)
	require.NoError(t, err)

	copyFile(t, files.CRL, certs.ClientCRL)
	// Zero the gauge of the last successful reload, so that a success is visible:
	// a real one in the same second as this line would otherwise look the same.
	tlsReloadSuccessTimestamp.Set(t.Name(), 0)
	require.NoError(t, reloader.ReloadCRL())
	require.NotZero(t, tlsReloadSuccessTimestamp.Counts()[t.Name()],
		"a reload of the CRL alone is a successful load of the CRL file and reports itself as one")
	res := tryTLSHandshake(t, sink.current(), revokedClient)
	require.ErrorContains(t, res.serverErr, "Certificate revoked", "the CRL must have been reloaded for this test to be meaningful")

	// The CRL file goes back to what the last full load read.
	copyFile(t, files.CRL, earlier)
	require.NoError(t, reloader.Reload(false))
	res = tryTLSHandshake(t, sink.current(), revokedClient)
	require.NoError(t, res.serverErr, "the reload must apply the CRL that the file holds again")
}

// TestTLSReloaderReloadsTheCRLOfAReloadedConfig checks that a reload of
// the CRL alone that follows a reload of every file, as a SIGHUP follows
// one on --tls-reload-interval for vtgate's MySQL server without
// --tls-reload-on-sighup, applies the CRL to the config that reload
// built, and validates it under the CA that reload read, rather than
// under the certificate, key and CA the server started with.
func TestTLSReloaderReloadsTheCRLOfAReloadedConfig(t *testing.T) {
	oldCerts := tlstest.CreateClientServerCertPairs(t.TempDir())
	newCerts := tlstest.CreateClientServerCertPairs(t.TempDir())
	files := liveTLSFiles(t)
	installTLSFiles(t, files, oldCerts)

	var sink configSink
	reloader, err := NewTLSReloader(t.Name(), files, tls.VersionTLS12, sink.store)
	require.NoError(t, err)

	// Every file rotates and is reloaded, as on the interval, but for the
	// CRL, which stays the old CA's and revokes none of the new clients.
	installTLSFiles(t, files, newCerts)
	copyFile(t, files.CRL, oldCerts.ClientCRL)
	require.NoError(t, reloader.Reload(false))
	require.Equal(t, 2, sink.count())
	client := func(cert, key string) *tls.Config {
		config, err := vttls.ClientConfig(vttls.VerifyIdentity, cert, key, newCerts.ServerCA, "", newCerts.ServerName)
		require.NoError(t, err)
		return config
	}
	res := tryTLSHandshake(t, sink.current(), client(newCerts.RevokedClientCert, newCerts.RevokedClientKey))
	require.NoError(t, res.serverErr, "the client must be accepted before the CRL revokes it for this test to be meaningful")

	// The new CA's CRL, but for one bit of its signature, is refused: it
	// is the new CA that it is validated under, and the old CA, which
	// does not issue it, would pass over it.
	b, err := os.ReadFile(newCerts.ClientCRL)
	require.NoError(t, err)
	block, _ := pem.Decode(b)
	require.NotNil(t, block)
	block.Bytes[len(block.Bytes)-1] ^= 1
	require.NoError(t, os.WriteFile(files.CRL, pem.EncodeToMemory(block), 0o600))
	require.Error(t, reloader.ReloadCRL(), "the CA that the last reload read must not validate the CRL")
	require.Equal(t, 2, sink.count(), "the previous config must stay in place")

	// The new CA's CRL is applied to the config that the reload built.
	copyFile(t, files.CRL, newCerts.ClientCRL)
	require.NoError(t, reloader.ReloadCRL())
	require.Equal(t, 3, sink.count())
	assert.Equal(t, readCert(t, newCerts.ServerCert).Raw, sink.leaf(), "the server must keep the certificate that the last reload loaded")
	res = tryTLSHandshake(t, sink.current(), client(newCerts.ClientCert, newCerts.ClientKey))
	require.NoError(t, res.serverErr, "the server must keep the CA that the last reload loaded")
	res = tryTLSHandshake(t, sink.current(), client(newCerts.RevokedClientCert, newCerts.RevokedClientKey))
	require.ErrorContains(t, res.serverErr, "Certificate revoked", "the server must check clients against the reloaded CRL")
}

func TestTLSReloaderReloadsPeriodically(t *testing.T) {
	oldCerts := tlstest.CreateClientServerCertPairs(t.TempDir())
	newCerts := tlstest.CreateClientServerCertPairs(t.TempDir())
	files := liveTLSFiles(t)
	installTLSFiles(t, files, oldCerts)

	var sink configSink
	reloader, err := NewTLSReloader(t.Name(), files, tls.VersionTLS12, sink.store)
	require.NoError(t, err)
	reloader.Start(t.Context(), nil, true, 10*time.Millisecond)
	t.Cleanup(reloader.Stop)

	installTLSFiles(t, files, newCerts)
	newLeaf := readCert(t, newCerts.ServerCert).Raw
	assert.Eventually(t, func() bool {
		return sink.count() > 1 && string(sink.leaf()) == string(newLeaf)
	}, 30*time.Second, 10*time.Millisecond)
}

// TestTLSReloaderReportsChecksOfUnchangedFiles checks that the gauge of the
// last successful load of the files keeps up with the reloads that find
// them unchanged, as the reloads of the process's clients do: the gauge is
// there to tell a reload loop that stopped reading the files from one that
// has simply not been given anything new.
func TestTLSReloaderReportsChecksOfUnchangedFiles(t *testing.T) {
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	files := liveTLSFiles(t)
	installTLSFiles(t, files, certs)

	var sink configSink
	reloader, err := NewTLSReloader(t.Name(), files, tls.VersionTLS12, sink.store)
	require.NoError(t, err)
	before := tlsReloadSuccessTimestamp.Counts()[t.Name()]
	require.NotZero(t, before, "the load at startup must set the gauge")

	reloader.Start(t.Context(), nil, true, 10*time.Millisecond)
	t.Cleanup(reloader.Stop)

	// The gauge has a resolution of a second, so a check only stands out
	// from the one before it once a second has passed.
	assert.Eventually(t, func() bool {
		return tlsReloadSuccessTimestamp.Counts()[t.Name()] > before
	}, 30*time.Second, 10*time.Millisecond, "a reload that found the files unchanged must still set the gauge")
	assert.Equal(t, 1, sink.count(), "a reload that found the files unchanged must not hand over a new config")
}

func TestTLSReloaderSkipsUnchangedFilesUnlessForced(t *testing.T) {
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	files := liveTLSFiles(t)
	installTLSFiles(t, files, certs)

	var sink configSink
	reloader, err := NewTLSReloader(t.Name(), files, tls.VersionTLS12, sink.store)
	require.NoError(t, err)
	require.Equal(t, 1, sink.count())

	require.NoError(t, reloader.Reload(false))
	require.Equal(t, 1, sink.count(), "an unforced reload of unchanged files must not hand over a new config")

	require.NoError(t, reloader.Reload(true))
	require.Equal(t, 2, sink.count(), "a forced reload must hand over a new config")
}

// TestTLSReloaderReadsEachFileOnceAtStartup checks that the load at startup
// reads a server's files once, and once only, as Vitess read them before they
// could be reloaded. A deployment can hand a process a file that holds what it
// has only for the reading, a key from `--grpc-key <(vault kv get -field=key
// secret/tls)`, and the process has to start with it: read a second time, that
// file holds nothing, and two reads of it agree on nothing. Only a reload reads
// the files twice, to build its config out of one set of files.
func TestTLSReloaderReadsEachFileOnceAtStartup(t *testing.T) {
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	files := liveTLSFiles(t)
	installTLSFiles(t, files, certs)
	loaded, err := files.Read()
	require.NoError(t, err)

	var reads int
	original := readServerTLSFiles
	readServerTLSFiles = func(vttls.ServerTLSFiles, bool) (vttls.ServerFileContents, error) {
		reads++
		if reads > 1 {
			// The key has given what it held, as a key from a pipe has once it
			// has been read.
			drained := loaded
			drained.Key.Contents = nil
			return drained, nil
		}
		return loaded, nil
	}
	t.Cleanup(func() { readServerTLSFiles = original })

	var sink configSink
	reloader, err := NewTLSReloader(t.Name(), files, tls.VersionTLS12, sink.store)
	require.NoError(t, err, "a key that holds what it has only for the reading must still load the server")
	require.Equal(t, 1, reads, "the load at startup must read the files once")
	require.Equal(t, readCert(t, certs.ServerCert).Raw, sink.leaf())
	client, err := vttls.ClientConfig(vttls.VerifyIdentity, certs.ClientCert, certs.ClientKey, certs.ServerCA, "", certs.ServerName)
	require.NoError(t, err)
	res := tryTLSHandshake(t, sink.current(), client)
	require.NoError(t, res.clientErr)
	require.NoError(t, res.serverErr, "the certificate and the key the server loaded must belong together")

	// A reload cannot read that key again, whatever it does: it fails, counts
	// that failure, and leaves the certificate, key and CA of the load in use.
	// What a file that gives its contents once costs a process is the reloading
	// of them, not the starting of it. The CRL of the CRL file is still applied
	// to that config, as for any failed reload.
	errorsBefore := tlsReloadErrors.Counts()[t.Name()]
	require.Error(t, reloader.Reload(true))
	require.Equal(t, errorsBefore+1, tlsReloadErrors.Counts()[t.Name()])
	require.Equal(t, readCert(t, certs.ServerCert).Raw, sink.leaf(),
		"a failed reload must leave the certificate of the load in place")
	res = tryTLSHandshake(t, sink.current(), client)
	require.NoError(t, res.serverErr, "the certificate and the key the server loaded must still be the ones in use")
}

// TestTLSReloaderReadsTheFilesAgainWhenTheyChangeUnderIt checks that a CA
// file replaced while Reload reads the files is read again: the config it
// hands over, the CA it keeps for the CRL reloads, and the fingerprint it
// records are all of the file as it stands after the replacement, rather
// than of the half of one set of files and the half of another, which would
// have had later reloads take them for what was loaded.
func TestTLSReloaderReadsTheFilesAgainWhenTheyChangeUnderIt(t *testing.T) {
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	otherCerts := tlstest.CreateClientServerCertPairs(t.TempDir())
	files := liveTLSFiles(t)
	installTLSFiles(t, files, certs)

	var sink configSink
	reloader, err := NewTLSReloader(t.Name(), files, tls.VersionTLS12, sink.store)
	require.NoError(t, err)

	// The CA file changes only once the hook fires, simulating a
	// rotation landing exactly between Reload's first read of the files
	// and the read that checks it.
	var fired bool
	reloader.testHook = func() {
		if fired {
			return
		}
		fired = true
		copyFile(t, files.CA, otherCerts.ClientCA)
	}

	require.NoError(t, reloader.Reload(true))
	require.True(t, fired, "the hook must have run for this test to be meaningful")

	want, err := files.Read()
	require.NoError(t, err)
	require.Equal(t, digestContents(want), reloader.fingerprint, "the recorded fingerprint must be of the contents that were loaded")

	// The fingerprint is recorded with the config built from those
	// contents: a reload that recorded it and kept the previous config,
	// or the previous CA, would have later reloads keep them for good.
	require.Equal(t, 2, sink.count(), "the reload must hand over a config")
	assert.Equal(t, want.CA.Contents, reloader.ca.Contents, "the CA kept for the CRL reloads must be the one that was loaded")
	client, err := vttls.ClientConfig(vttls.VerifyIdentity, otherCerts.ClientCert, otherCerts.ClientKey, certs.ServerCA, "", certs.ServerName)
	require.NoError(t, err)
	res := tryTLSHandshake(t, sink.current(), client)
	require.NoError(t, res.serverErr, "the config handed over must trust the CA that was loaded")
}

// TestTLSReloaderNeverLoadsHalfRotatedFiles checks that a reload that meets the
// files midway through a rotation reads them again rather than building a
// config out of a certificate and a key that were never together, and that the
// config it hands over completes a handshake, which a certificate with another
// certificate's key would not. It is the half-rotated *read* that is refused
// here; a rotation that is still in progress when the next read comes is a set
// of files that make no config, and that reload fails with the previous config
// in place, as TestTLSReloaderKeepsConfigOnError checks.
func TestTLSReloaderNeverLoadsHalfRotatedFiles(t *testing.T) {
	oldCerts := tlstest.CreateClientServerCertPairs(t.TempDir())
	newCerts := tlstest.CreateClientServerCertPairs(t.TempDir())
	files := liveTLSFiles(t)
	installTLSFiles(t, files, oldCerts)

	var sink configSink
	reloader, err := NewTLSReloader(t.Name(), files, tls.VersionTLS12, sink.store)
	require.NoError(t, err)
	errorsBefore := tlsReloadErrors.Counts()[t.Name()]

	// The rotation is caught writing the certificate first, on the read
	// after the first, and the rest of the files on the next one, so that
	// the reload meets a certificate that has no key of its own yet.
	var reads int
	reloader.testHook = func() {
		reads++
		switch reads {
		case 1:
			copyFile(t, files.Cert, newCerts.ServerCert)
		case 2:
			installTLSFiles(t, files, newCerts)
		}
	}

	require.NoError(t, reloader.Reload(true), "a reload that meets the files midway through a rotation must read them again rather than fail")
	assert.GreaterOrEqual(t, reads, 3, "the reload must have read the files again after the half-rotated state")
	assert.Equal(t, errorsBefore, tlsReloadErrors.Counts()[t.Name()], "a rotation caught midway must not be counted as a failed reload")

	require.Equal(t, 2, sink.count(), "the reload must hand over the new config")
	require.Equal(t, readCert(t, newCerts.ServerCert).Raw, sink.leaf(), "the config handed over must be of the new files")
	client, err := vttls.ClientConfig(vttls.VerifyIdentity, newCerts.ClientCert, newCerts.ClientKey, newCerts.ServerCA, "", newCerts.ServerName)
	require.NoError(t, err)
	res := tryTLSHandshake(t, sink.current(), client)
	require.NoError(t, res.clientErr, "the certificate and the key of the config handed over must belong together")
	require.NoError(t, res.serverErr)
}

// TestTLSReloaderServesTheChainOfTheServerCAFile checks that the config
// a reloader hands over presents the certificates of the server CA file
// after the server's own, when it starts and after a reload: a client
// that trusts the root CA alone cannot verify the server without them.
func TestTLSReloaderServesTheChainOfTheServerCAFile(t *testing.T) {
	oldRoot, newRoot := t.TempDir(), t.TempDir()
	oldCerts := tlstest.CreateClientServerCertPairs(oldRoot)
	newCerts := tlstest.CreateClientServerCertPairs(newRoot)
	files := liveTLSFiles(t)
	installTLSFiles(t, files, oldCerts)

	var sink configSink
	reloader, err := NewTLSReloader(t.Name(), files, tls.VersionTLS12, sink.store)
	require.NoError(t, err)

	// requireChain checks that the server presents the intermediate CA
	// that issued its certificate, of certs, to a client that trusts the
	// root CA under root alone.
	requireChain := func(root string, certs tlstest.ClientServerKeyPairs) {
		t.Helper()
		client, err := vttls.ClientConfig(vttls.VerifyIdentity, certs.ClientCert, certs.ClientKey, path.Join(root, "ca-cert.pem"), "", certs.ServerName)
		require.NoError(t, err)
		res := tryTLSHandshake(t, sink.current(), client)
		require.NoError(t, res.clientErr, "the server must present the chain from its certificate to the root")
		require.NoError(t, res.serverErr)
		require.Len(t, res.state.PeerCertificates, 2)
		assert.Equal(t, readCert(t, certs.ServerCA).Raw, res.state.PeerCertificates[1].Raw)
	}
	requireChain(oldRoot, oldCerts)

	installTLSFiles(t, files, newCerts)
	require.NoError(t, reloader.Reload(false))
	requireChain(newRoot, newCerts)
}

// TestTLSReloaderNoticesAChangeToAnyOneFile checks that a reload which is not
// forced, which is what a --tls-reload-interval check is, notices that the
// files changed when only one of them changed. The digest a check compares is
// of all five files together: a file left out of it would have its rotations
// missed until a SIGHUP or a restart, however the interval is set. A file that
// changed with nothing else around it makes no config on its own, so a reload
// that noticed the change may report that; what none of them may do is report
// no change at all.
func TestTLSReloaderNoticesAChangeToAnyOneFile(t *testing.T) {
	for _, changed := range []struct {
		file    string
		install func(t *testing.T, files vttls.ServerTLSFiles, certs tlstest.ClientServerKeyPairs)
	}{
		{"certificate", func(t *testing.T, files vttls.ServerTLSFiles, certs tlstest.ClientServerKeyPairs) {
			copyFile(t, files.Cert, certs.ServerCert)
		}},
		{"key", func(t *testing.T, files vttls.ServerTLSFiles, certs tlstest.ClientServerKeyPairs) {
			copyFile(t, files.Key, certs.ServerKey)
		}},
		{"ca", func(t *testing.T, files vttls.ServerTLSFiles, certs tlstest.ClientServerKeyPairs) {
			copyFile(t, files.CA, certs.ClientCA)
		}},
		{"crl", func(t *testing.T, files vttls.ServerTLSFiles, certs tlstest.ClientServerKeyPairs) {
			copyFile(t, files.CRL, certs.ClientCRL)
		}},
		{"server-ca", func(t *testing.T, files vttls.ServerTLSFiles, certs tlstest.ClientServerKeyPairs) {
			copyFile(t, files.ServerCA, certs.ServerCA)
		}},
	} {
		t.Run(changed.file, func(t *testing.T) {
			oldCerts := tlstest.CreateClientServerCertPairs(t.TempDir())
			newCerts := tlstest.CreateClientServerCertPairs(t.TempDir())
			files := liveTLSFiles(t)
			installTLSFiles(t, files, oldCerts)

			var sink configSink
			reloader, err := NewTLSReloader(t.Name(), files, tls.VersionTLS12, sink.store)
			require.NoError(t, err)
			configs, errorsBefore := sink.count(), tlsReloadErrors.Counts()[t.Name()]

			changed.install(t, files, newCerts)

			_ = reloader.Reload(false)
			noticed := sink.count() > configs || tlsReloadErrors.Counts()[t.Name()] > errorsBefore
			assert.True(t, noticed, "a reload that is not forced must notice a change to the %s file alone", changed.file)
		})
	}
}

// TestTLSReloaderNoticesAChangeToTheServerCAFileAlone checks that an unforced
// reload notices a change to the server CA file alone, and hands over a config
// that presents it: that file is the chain the server presents with its own
// certificate, so a CA rotated in it has to reach the next connection without
// any other file changing.
func TestTLSReloaderNoticesAChangeToTheServerCAFileAlone(t *testing.T) {
	certs := tlstest.CreateClientServerCertPairs(t.TempDir())
	otherCerts := tlstest.CreateClientServerCertPairs(t.TempDir())
	files := liveTLSFiles(t)
	installTLSFiles(t, files, certs)

	var sink configSink
	reloader, err := NewTLSReloader(t.Name(), files, tls.VersionTLS12, sink.store)
	require.NoError(t, err)
	require.Equal(t, 1, sink.count())
	require.Equal(t, readCert(t, certs.ServerCA).Raw, sink.current().Certificates[0].Certificate[1],
		"the server must start by presenting the server CA file")

	copyFile(t, files.ServerCA, otherCerts.ServerCA)
	require.NoError(t, reloader.Reload(false))
	require.Equal(t, 2, sink.count(), "a reload must notice a change to the server CA file alone")
	require.Equal(t, readCert(t, certs.ServerCert).Raw, sink.leaf(), "the server keeps its own certificate")
	require.Equal(t, readCert(t, otherCerts.ServerCA).Raw, sink.current().Certificates[0].Certificate[1],
		"the config handed over must present the server CA that was loaded")
}

// TestTLSReloaderGivesUpOnFilesThatNeverStopChanging checks that a reload gives
// up rather than reading forever when the files never hold still: it reports
// that, counts the failure, and leaves the previous config in place for as long
// as they keep changing. Giving up is not sticky: once the files hold still,
// the next reload reads them and uses them.
func TestTLSReloaderGivesUpOnFilesThatNeverStopChanging(t *testing.T) {
	oldCerts := tlstest.CreateClientServerCertPairs(t.TempDir())
	newCerts := tlstest.CreateClientServerCertPairs(t.TempDir())
	files := liveTLSFiles(t)
	installTLSFiles(t, files, oldCerts)

	var sink configSink
	reloader, err := NewTLSReloader(t.Name(), files, tls.VersionTLS12, sink.store)
	require.NoError(t, err)
	errorsBefore := tlsReloadErrors.Counts()[t.Name()]
	handoversBefore := sink.count()

	// The certificate is replaced before every read after the first, so that no
	// two reads in a row hold the same contents.
	var reads int
	reloader.testHook = func() {
		reads++
		if reads%2 == 1 {
			copyFile(t, files.Cert, newCerts.ServerCert)
			return
		}
		copyFile(t, files.Cert, oldCerts.ServerCert)
	}

	err = reloader.Reload(true)
	require.ErrorContains(t, err, "kept changing")
	require.Positive(t, reads, "the reload must have read the files again and again")
	assert.Equal(t, errorsBefore+1, tlsReloadErrors.Counts()[t.Name()], "a reload that gave up counts as a failed reload")
	// The one config it hands over is the previous one with the CRL of the CRL
	// file, which a failed reload still applies; none of the contents it could
	// not agree on reaches the server.
	require.Equal(t, handoversBefore+1, sink.count(),
		"a reload that gave up hands over nothing but the previous config with its CRL")
	require.Equal(t, readCert(t, oldCerts.ServerCert).Raw, sink.leaf(),
		"a reload that gave up must leave the previous config in place")

	// Once the files hold still, the next reload reads them and uses them.
	reloader.testHook = nil
	installTLSFiles(t, files, newCerts)
	require.NoError(t, reloader.Reload(false))
	require.Equal(t, readCert(t, newCerts.ServerCert).Raw, sink.leaf())
}

func TestTLSReloaderKeepsConfigOnError(t *testing.T) {
	oldCerts := tlstest.CreateClientServerCertPairs(t.TempDir())
	newCerts := tlstest.CreateClientServerCertPairs(t.TempDir())
	files := liveTLSFiles(t)
	installTLSFiles(t, files, oldCerts)

	var sink configSink
	reloader, err := NewTLSReloader(t.Name(), files, tls.VersionTLS12, sink.store)
	require.NoError(t, err)
	errorsBefore := tlsReloadErrors.Counts()[t.Name()]
	handoversBefore := sink.count()

	// The certificate is replaced before its key, as a rotation that
	// writes the files one at a time does.
	copyFile(t, files.Cert, newCerts.ServerCert)
	err = reloader.Reload(false)
	require.ErrorContains(t, err, "the previous config stays in place")
	// What the failed reload hands over is the previous config with the CRL of
	// the CRL file, which it still applies; no half-rotated certificate reaches
	// the server. TestTLSReloaderAppliesTheCRLWhenAReloadOfEveryFileFails is
	// that CRL in full.
	require.Equal(t, handoversBefore+1, sink.count())
	require.Equal(t, readCert(t, oldCerts.ServerCert).Raw, sink.leaf())
	require.Equal(t, errorsBefore+1, tlsReloadErrors.Counts()[t.Name()])

	// Once the rotation completes, the next reload picks it up.
	installTLSFiles(t, files, newCerts)
	require.NoError(t, reloader.Reload(false))
	require.Equal(t, readCert(t, newCerts.ServerCert).Raw, sink.leaf())
}

// TestNewTLSReloaderFailsOnInvalidFiles checks that a load at startup that
// cannot build a config fails, and that its error, which the process fails
// to start with, does not count as a failed reload or claim that a previous
// config stays in place: there is none.
func TestNewTLSReloaderFailsOnInvalidFiles(t *testing.T) {
	files := liveTLSFiles(t)
	_, err := NewTLSReloader(t.Name(), files, tls.VersionTLS12, func(*tls.Config) {
		require.FailNow(t, "no config must be handed over")
	})
	require.ErrorContains(t, err, files.Cert)
	require.NotContains(t, err.Error(), "previous config")
	require.Zero(t, tlsReloadErrors.Counts()[t.Name()], "a load at startup is not a reload")
}

// TestTLSReloaderSessionResumption checks, through real handshakes
// against a server that loads its config the way the gRPC server
// does, that no session resumes across a reload that built a new
// config: the client makes a full handshake against the reloaded files,
// and is refused once the CA that issued its certificate is removed, a
// reloaded CRL revokes it, or the intermediate CA that issued it is
// removed from the CA file and revoked by the CRL of its root, which a
// resumed session would get past on its chain that ends at that
// intermediate. A reload that finds the files unchanged builds no
// config, and the session resumes.
func TestTLSReloaderSessionResumption(t *testing.T) {
	for _, version := range []uint16{tls.VersionTLS12, tls.VersionTLS13} {
		t.Run(tls.VersionName(version), func(t *testing.T) {
			certs := tlstest.CreateClientServerCertPairs(t.TempDir())
			otherCerts := tlstest.CreateClientServerCertPairs(t.TempDir())
			newServer := func(t *testing.T) (vttls.ServerTLSFiles, *TLSReloader, *tls.Config) {
				files := liveTLSFiles(t)
				installTLSFiles(t, files, certs)
				copyFile(t, files.CRL, otherCerts.ClientCRL)
				var current atomic.Pointer[tls.Config]
				reloader, err := NewTLSReloader(t.Name(), files, tls.VersionTLS12, func(config *tls.Config) {
					config.MaxVersion = version
					current.Store(config)
				})
				require.NoError(t, err)
				return files, reloader, &tls.Config{
					GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
						return current.Load(), nil
					},
				}
			}
			newClient := func(t *testing.T, cert, key string) *tls.Config {
				config, err := vttls.ClientConfig(vttls.VerifyIdentity, cert, key, certs.ServerCA, "", certs.ServerName)
				require.NoError(t, err)
				// The TLS 1.2 subtest pins the server to that version, so
				// the client must lower its own floor to reach it, as the
				// deprecated TLSv1.2 settings do.
				config.MinVersion = tls.VersionTLS12
				config.ClientSessionCache = tls.NewLRUClientSessionCache(1)
				return config
			}
			established := func(t *testing.T, server, client *tls.Config) {
				require.False(t, tlsHandshake(t, server, client).DidResume)
				require.True(t, tlsHandshake(t, server, client).DidResume, "the client must resume for this test to be meaningful")
			}

			t.Run("resumes after a reload that finds the files unchanged", func(t *testing.T) {
				_, reloader, server := newServer(t)
				client := newClient(t, certs.ClientCert, certs.ClientKey)
				established(t, server, client)

				require.NoError(t, reloader.Reload(false))
				require.True(t, tlsHandshake(t, server, client).DidResume)
			})

			t.Run("makes a full handshake after a reload that changed the files", func(t *testing.T) {
				files, reloader, server := newServer(t)
				client := newClient(t, certs.ClientCert, certs.ClientKey)
				established(t, server, client)

				copyFile(t, files.CRL, certs.ClientCRL)
				require.NoError(t, reloader.Reload(false))
				require.False(t, tlsHandshake(t, server, client).DidResume, "a session must not resume under a config that replaced the one it was established under")
			})

			t.Run("resumes after a reload of the CRL alone", func(t *testing.T) {
				files, reloader, server := newServer(t)
				// A reload of every file first, so that the config whose CRL
				// is reloaded seals its tickets with keys of its own.
				copyFile(t, files.CRL, certs.ClientCRL)
				require.NoError(t, reloader.Reload(false))
				client := newClient(t, certs.ClientCert, certs.ClientKey)
				established(t, server, client)

				copyFile(t, files.CRL, otherCerts.ClientCRL)
				require.NoError(t, reloader.ReloadCRL())
				require.True(t, tlsHandshake(t, server, client).DidResume, "a reload of the CRL alone keeps the CA file, and the sessions")
			})

			t.Run("a reloaded config retires its ticket keys as Go rotates them", func(t *testing.T) {
				// The server's clock, which Go rotates the ticket keys by.
				var offset atomic.Int64
				files := liveTLSFiles(t)
				installTLSFiles(t, files, certs)
				copyFile(t, files.CRL, otherCerts.ClientCRL)
				var current atomic.Pointer[tls.Config]
				reloader, err := NewTLSReloader(t.Name(), files, tls.VersionTLS12, func(config *tls.Config) {
					config.MaxVersion = version
					config.Time = func() time.Time { return time.Now().Add(time.Duration(offset.Load())) }
					current.Store(config)
				})
				require.NoError(t, err)
				server := &tls.Config{
					GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
						return current.Load(), nil
					},
				}
				copyFile(t, files.CRL, certs.ClientCRL)
				require.NoError(t, reloader.Reload(false))

				client := newClient(t, certs.ClientCert, certs.ClientKey)
				cache := &recordingSessionCache{ClientSessionCache: client.ClientSessionCache}
				client.ClientSessionCache = cache
				established(t, server, client)
				ticket, _, err := cache.last.Load().ResumptionState()
				require.NoError(t, err)
				reloaded := current.Load()
				session, err := reloaded.DecryptTicket(ticket, tls.ConnectionState{})
				require.NoError(t, err)
				require.NotNil(t, session, "the reloaded config must open the ticket it sealed")

				// Go retires a ticket key a week after it made it.
				offset.Store(int64(8 * 24 * time.Hour))
				session, err = reloaded.DecryptTicket(ticket, tls.ConnectionState{})
				require.NoError(t, err)
				require.Nil(t, session, "a reloaded config must retire the ticket keys it sealed tickets with, as Go rotates them")
			})

			t.Run("does not resume once its intermediate CA is removed and revoked", func(t *testing.T) {
				// The CA file holds a root and an intermediate CA that issued
				// the client's certificate, so the client's verified chains
				// end at either.
				root := t.TempDir()
				tlstest.CreateCA(root)
				tlstest.CreateIntermediateCA(root, tlstest.CA, "02", "intermediate", "Intermediate CA")
				tlstest.CreateSignedCert(root, "intermediate", "03", "client", "client.example.com")
				tlstest.CreateCRL(root, tlstest.CA)
				tlstest.CreateCRL(root, "intermediate")
				concat := func(dst string, srcs ...string) {
					var b []byte
					for _, src := range srcs {
						c, err := os.ReadFile(path.Join(root, src))
						require.NoError(t, err)
						b = append(b, c...)
					}
					require.NoError(t, os.WriteFile(dst, b, 0o600))
				}
				files, reloader, server := newServer(t)
				concat(files.CA, "ca-cert.pem", "intermediate-cert.pem")
				concat(files.CRL, "ca-crl.pem", "intermediate-crl.pem")
				require.NoError(t, reloader.Reload(false))
				// The client presents its chain, so that it still has a
				// certificate to present once the server asks for ones under
				// the root alone.
				chain := path.Join(t.TempDir(), "client-chain.pem")
				concat(chain, "client-cert.pem", "intermediate-cert.pem")
				client := newClient(t, chain, path.Join(root, "client-key.pem"))
				established(t, server, client)

				tlstest.RevokeCertAndRegenerateCRL(root, tlstest.CA, "intermediate")
				concat(files.CA, "ca-cert.pem")
				concat(files.CRL, "ca-crl.pem")
				require.NoError(t, reloader.Reload(false))
				res := tryTLSHandshake(t, server, client)
				require.ErrorContains(t, res.serverErr, "Certificate revoked", "a client whose intermediate CA was removed and revoked must not be accepted on a session of before")
			})

			t.Run("does not resume once the client's CA is removed", func(t *testing.T) {
				files, reloader, server := newServer(t)
				client := newClient(t, certs.ClientCert, certs.ClientKey)
				established(t, server, client)

				copyFile(t, files.CA, otherCerts.ClientCA)
				copyFile(t, files.CRL, otherCerts.ClientCRL)
				require.NoError(t, reloader.Reload(false))
				res := tryTLSHandshake(t, server, client)
				require.Error(t, res.serverErr, "a client whose CA was removed must not be accepted on a session of before")
				require.False(t, res.state.DidResume)
			})

			t.Run("does not resume once a reloaded CRL revokes the client", func(t *testing.T) {
				files, reloader, server := newServer(t)
				client := newClient(t, certs.RevokedClientCert, certs.RevokedClientKey)
				established(t, server, client)

				copyFile(t, files.CRL, certs.ClientCRL)
				require.NoError(t, reloader.Reload(false))
				res := tryTLSHandshake(t, server, client)
				require.ErrorContains(t, res.serverErr, "Certificate revoked")
			})
		})
	}
}

// recordingSessionCache is a client session cache that records the last
// session it was given.
type recordingSessionCache struct {
	tls.ClientSessionCache
	last atomic.Pointer[tls.ClientSessionState]
}

func (c *recordingSessionCache) Put(sessionKey string, cs *tls.ClientSessionState) {
	if cs != nil {
		c.last.Store(cs)
	}
	c.ClientSessionCache.Put(sessionKey, cs)
}

// tlsHandshake completes one TLS connection between a server using
// serverConfig and a client using clientConfig over a loopback
// listener, requires both sides to succeed, and returns the client's
// connection state.
func tlsHandshake(t *testing.T, serverConfig, clientConfig *tls.Config) tls.ConnectionState {
	t.Helper()
	res := tryTLSHandshake(t, serverConfig, clientConfig)
	require.NoError(t, res.clientErr)
	require.NoError(t, res.serverErr)
	return res.state
}

type tlsHandshakeResult struct {
	state                tls.ConnectionState
	clientErr, serverErr error
}

// tryTLSHandshake is tlsHandshake without requiring either side to
// succeed.
func tryTLSHandshake(t *testing.T, serverConfig, clientConfig *tls.Config) tlsHandshakeResult {
	t.Helper()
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
			serverErr <- fmt.Errorf("server handshake: %w", err)
			return
		}
		// A TLS 1.3 server hands out the session ticket after the
		// handshake, and the client only processes it while reading.
		_, err = conn.Write([]byte("ok"))
		serverErr <- err
	}()

	var res tlsHandshakeResult
	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: timeout}, "tcp", ln.Addr().String(), clientConfig)
	if err == nil {
		defer conn.Close()
		require.NoError(t, conn.SetDeadline(time.Now().Add(timeout)))
		// A TLS 1.3 client learns that the server rejected its
		// certificate only once it reads.
		_, res.clientErr = io.ReadAll(conn)
		res.state = conn.ConnectionState()
	} else {
		res.clientErr = err
	}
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
