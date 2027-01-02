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
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/vt/log"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttls"
)

var (
	tlsReloadSuccessTimestamp = stats.NewGaugesWithSingleLabel("TLSReloadSuccessTimestamp", "Unix time of the last successful load of the TLS files of a server, or of the process's clients, including a check that found them unchanged", "Server")
	tlsReloadErrors           = stats.NewCountersWithSingleLabel("TLSReloadErrors", "Number of failed reloads of the TLS files of a server, or of the process's clients", "Server")
	tlsCertNotAfter           = stats.NewGaugesWithSingleLabel("TLSCertNotAfter", "Unix time at which the certificate a server presents expires", "Server")
)

// TLSReloader keeps a server's TLS config in step with its files. It
// builds a new config whenever it is told to, on SIGHUP or on a
// timer, and hands it to a sink, which stores it where the server's
// handshakes load it from. A config is never changed once handed
// over. A reload that fails leaves the previous config in place, and
// still applies the CRL the CRL file holds; see failedReload.
type TLSReloader struct {
	name          string
	files         vttls.ServerTLSFiles
	minTLSVersion uint16
	sink          func(*tls.Config)

	mu sync.Mutex
	// fingerprint digests the contents the current config was built
	// from, or is zero once ReloadCRL changed the config.
	fingerprint [sha256.Size]byte
	// config is the current config, and ca the CA file it was built
	// from, which ReloadCRL validates the CRLs under.
	config *tls.Config
	ca     vttls.TLSFileContents
	// crls are the CRLs that the config in force checks client certificates
	// against. Every reload applies the CRL file with these, so that the last
	// CRL of an issuer still trusted stays in force until the CRL file holds a
	// CRL of that issuer again; see vttls.KeepLastCRLs.
	crls []*x509.RevocationList
	// missingCRLs is the error of the issuers whose last CRL the config in
	// force kept because the CRL file had none of them, or nil. Every reload
	// reports it until the files are fixed, even one that finds them unchanged.
	missingCRLs error
	// fileDigests are the SHA-256 digests of the certificate, key, CA, CRL
	// and server CA contents that the config in force was built from, the
	// CRL as ReloadCRL last applied it, so that a reload refuses only a file
	// that changed since for ending in an incomplete PEM block.
	fileDigests [5][sha256.Size]byte

	// testHook, when set, runs on every read a reload makes of the files
	// after the first, so a test can change the files in that window. It
	// never runs on the load at startup, which reads the files once. Nil
	// outside tests.
	testHook func()

	cancel context.CancelFunc
	done   chan struct{}
	// stopped is closed once Stop is called, or the context that Start was
	// given is done. It is nil until Start, and never closes then.
	stopped <-chan struct{}
}

// maxReadAttempts bounds how many times a reload reads the files, looking
// for two reads in a row that hold the same contents, before giving up and
// keeping the previous config.
const maxReadAttempts = 5

// readServerTLSFiles reads the files a server's TLS config is built from, as
// a reload reads them when reload is set: see vttls.ServerTLSFiles.ReadForReload.
// Tests replace it to hand out a file that holds something only once.
var readServerTLSFiles = func(files vttls.ServerTLSFiles, reload bool) (vttls.ServerFileContents, error) {
	if reload {
		return files.ReadForReload()
	}
	return files.Read()
}

// NewTLSReloader loads the TLS config of the server that name
// identifies in logs and metrics from files and hands it to sink.
// minTLSVersion is the minimal TLS version that config and every config a
// reload builds require; see vttls.TLSVersionToNumber for the versions a
// setting may ask for. A caller whose setting asks for the deprecated
// TLSv1.2 warns when that setting loads, with
// vttls.WarnDeprecatedTLSMinVersion: only the caller knows the name of
// the setting to name in that warning, and a caller that has no setting,
// such as a gRPC server, has nothing to warn about.
func NewTLSReloader(name string, files vttls.ServerTLSFiles, minTLSVersion uint16, sink func(*tls.Config)) (*TLSReloader, error) {
	r := &TLSReloader{
		name:          name,
		files:         files,
		minTLSVersion: minTLSVersion,
		sink:          sink,
	}
	if err := r.load(); err != nil {
		return nil, err
	}
	return r, nil
}

// Start reloads the config on every signal received on signals, and
// every interval if it is positive, when the files changed since the
// last load, until ctx is done or Stop is called. A signal reloads
// every file when signalReloadsAll is set, and the CRL alone, with
// ReloadCRL, otherwise. signals may be nil when the config reloads on
// a timer alone. It must be called at most once.
func (r *TLSReloader) Start(ctx context.Context, signals <-chan os.Signal, signalReloadsAll bool, interval time.Duration) {
	ctx, r.cancel = context.WithCancel(ctx)
	r.done = make(chan struct{})
	r.stopped = ctx.Done()

	go func() {
		defer close(r.done)
		var tick <-chan time.Time
		if interval > 0 {
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			tick = ticker.C
		}
		for {
			select {
			case <-ctx.Done():
				return
			case <-signals:
				if signalReloadsAll {
					_ = r.Reload(true)
				} else {
					_ = r.ReloadCRL()
				}
			case <-tick:
				_ = r.Reload(false)
			}
		}
	}()
}

// StartOnProcessSignals is Start with the process's SIGHUPs as the
// signals when onSIGHUP is set, and none otherwise. It starts nothing
// when there is neither a signal nor an interval to reload on.
func (r *TLSReloader) StartOnProcessSignals(onSIGHUP bool, interval time.Duration) {
	if !onSIGHUP {
		if interval > 0 {
			r.Start(context.Background(), nil, true, interval)
		}
		return
	}
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGHUP)
	r.Start(context.Background(), signals, true, interval)
	go func() {
		<-r.done
		signal.Stop(signals)
	}()
}

// Stop ends what Start started and waits for it to finish.
func (r *TLSReloader) Stop() {
	if r.cancel == nil {
		return
	}
	r.cancel()
	<-r.done
}

// load builds the first config from the files, reading each of them once and
// recording the digest of what it read, so that a later check still notices
// a file that changed in between. Unlike a reload, a failed load is only a
// failed load: there is no previous config to hand a new CRL over, and the
// caller starts the process with the error.
//
// The load at startup reads once because a file can hold something that is
// only there for the reading: a deployment that hands a process
// `--grpc-key <(vault kv get -field=key secret/tls)`, or the equivalent for
// any other of these files, gets a config out of it, as Vitess did before
// these files could be reloaded. Such a file holds nothing on the next read,
// and two reads of it agree on nothing. A reload cannot read it again
// whatever a reload does, and fails with the previous config in place.
func (r *TLSReloader) load() error {
	r.mu.Lock()
	defer r.mu.Unlock()

	contents, fingerprint, err := r.read(r.files, false)
	if err != nil {
		return r.failedLoad(err)
	}
	if err := r.build(contents, fingerprint); err != nil {
		return r.failedLoad(err)
	}
	return nil
}

// Reload builds a new config from the files and hands it to the sink.
// Unless force is set, it does nothing when the files are the same as
// the ones the current config was built from. A reload that produces no
// config still applies the CRLs the CRL file holds, so that a certificate,
// key or CA file that cannot be used does not hold back revocation; see
// failedReload.
func (r *TLSReloader) Reload(force bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	// The config is built from contents that two reads in a row agreed
	// on, so a certificate is never paired with another certificate's
	// key because the files were replaced while they were read.
	contents, fingerprint, err := r.readStable(r.files)
	if err != nil {
		return r.failedReload(err)
	}
	// A file caught while it is written holds the blocks written so far, and
	// would load as if they were all of it, dropping a CA certificate or a CRL
	// until the next reload: the previous config stays in place instead.
	if err := r.incompletePEM(contents); err != nil {
		return r.failedReload(err)
	}
	if !force && fingerprint == r.fingerprint {
		if r.missingCRLs != nil {
			return r.failedCRL(r.missingCRLs)
		}
		// Reading the files successfully is what the gauge reports, and a
		// check that found them unchanged is one: what an alert on the
		// gauge going stale is about is the reload no longer reading them,
		// not nobody having rotated them. The reloads of the process's
		// clients report the same way.
		tlsReloadSuccessTimestamp.Set(r.name, time.Now().Unix())
		return nil
	}

	if err := r.build(contents, fingerprint); err != nil {
		return r.failedReload(err)
	}
	if r.missingCRLs != nil {
		return r.failedCRL(r.missingCRLs)
	}
	return nil
}

// build hands the sink the config of contents, whose fingerprint is
// recorded with it. The contents are what the files hold, since a reload
// built them out of reads that agreed on them: a config that cannot be built
// from them is a set of files no reload can use, and the previous config
// stays in place until the files change again. Its error is the raw one, for
// the caller to report as a failed load or a failed reload.
func (r *TLSReloader) build(contents vttls.ServerFileContents, fingerprint [sha256.Size]byte) error {
	config, err := vttls.ServerConfigFromContents(contents)
	if err != nil {
		return err
	}
	// The CRLs the config checks are in its checker, which nothing outside vttls
	// can reach, so read them off the contents again: one more parse of a CRL
	// file that was just parsed, and only when a config is built. The reloader
	// keeps them because the next reload applies its CRL file with them.
	fresh, err := vttls.ParseCRLs(contents.CRL)
	if err != nil {
		return err
	}
	// The last CRL of an issuer still trusted stays in force when the CRL file
	// holds none of it: the CRL file can land before the rest of a rotation to
	// another CA, and a config that the old certificate, key and CA still make
	// would otherwise admit the clients the old CA's CRL revokes.
	crls, missing := vttls.KeepLastCRLs(r.crls, fresh, r.ca, contents.CA)
	if missing != nil {
		if config, err = vttls.ServerConfigWithCRL(config, contents.CA, crls, fresh); err != nil {
			return err
		}
	}
	// vttls.ServerConfigFromContents requires TLS 1.3, and only a setting
	// that asks for the deprecated TLSv1.2 lowers that floor: the floor is
	// applied here rather than passed on, so that every config a reload
	// builds keeps what the process started with.
	config.MinVersion = r.minTLSVersion
	// A config that replaces another one resumes no session of those before
	// it, see ownSessionTickets. The first one seals its tickets as it did
	// before reloads.
	if r.config != nil {
		ownSessionTickets(config)
	}
	r.publish(config, contents.CA, crls, fingerprint, missing)
	r.fileDigests = fileDigests(contents)
	return nil
}

// publish hands config to the sink and records the CA it was built from,
// which ReloadCRL validates the CRLs under, the CRLs it checks against, which
// the next reload applies with the CRLs of the CRL file, the fingerprint of the
// contents it was built from, and missing, the error of the issuers whose last CRL
// it kept. A config that kept the CRL of a CA is not a successful load: the
// CRL file is still to be fixed, and the time of the last successful load does
// not move.
func (r *TLSReloader) publish(config *tls.Config, ca vttls.TLSFileContents, crls []*x509.RevocationList, fingerprint [sha256.Size]byte, missing error) {
	r.sink(config)
	r.fingerprint = fingerprint
	r.config, r.ca, r.crls, r.missingCRLs = config, ca, crls, missing

	if missing == nil {
		tlsReloadSuccessTimestamp.Set(r.name, time.Now().Unix())
	}
	if leaf := leafCertificate(config); leaf != nil {
		tlsCertNotAfter.Set(r.name, leaf.NotAfter.Unix())
		log.Info("Loaded a server's TLS config",
			slog.String("server", r.name),
			slog.String("subject", leaf.Subject.String()),
			slog.String("serial", leaf.SerialNumber.String()),
			slog.Time("not_after", leaf.NotAfter))
	}
}

// ReloadCRL hands the sink the current config with the CRLs that the CRL file
// holds now, validated under the CA file the config was built from. The
// certificate, key and CA stay as they were loaded, and it does nothing for a
// server without a CRL file. The last CRL of an issuer still trusted stays in
// force when the CRL file holds none of it, which is reported as an error; see
// vttls.KeepLastCRLs. Only this reports the reload of the
// CRL as a success, by moving the gauge: a reload of every file that made no
// config is a failed reload whatever its CRL reload does.
func (r *TLSReloader) ReloadCRL() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.files.CRL == "" {
		// Nothing to reload, and nothing to report as a success.
		return nil
	}
	if err := r.reloadCRL(); err != nil {
		if err == r.missingCRLs {
			return r.failedCRL(err)
		}
		return r.failed(err)
	}
	// Reading the CRL file and applying what it holds is what the gauge of a
	// successful load reports. It moves here rather than in reloadCRL because this
	// is the reload whose whole job is the CRL: for a reload of every file that
	// made no config, reloadCRL only applied the CRL file, and an
	// alert on the gauge going stale is about exactly the reload that stopped
	// working.
	tlsReloadSuccessTimestamp.Set(r.name, time.Now().Unix())
	return nil
}

// reloadCRL hands the sink the current config with the CRLs the CRL file holds
// now, together with the last CRL of each issuer still trusted that the file
// holds none of, see vttls.KeepLastCRLs. A CRL file that does hold a CRL of an
// issuer is taken as it is, so a CRL file put back to an earlier one takes
// effect, and what is kept does not grow with every CRL. It does nothing
// for a server without a CRL file, and reports its error unwrapped and
// uncounted, for the caller to report as a failed CRL reload, or, for a reload
// of every file that has already reported itself, as a line in the log. When it
// applied the CRLs but kept the last CRL of a CA, the error it returns is
// r.missingCRLs. It reports no success either: the caller knows whether the
// reload it belongs to succeeded, see ReloadCRL. The caller holds r.mu.
func (r *TLSReloader) reloadCRL() error {
	if r.files.CRL == "" {
		return nil
	}
	// Only the CRL file is read, and, as for a full reload, until two
	// reads in a row hold the same contents, so that a CRL replaced while
	// it is read is read again rather than failing the reload.
	crl, err := r.readCRL()
	if err != nil {
		return err
	}
	// As for a reload of every file, a CRL file caught while it is written is
	// refused, so that a CRL it has not written yet is not dropped. Only a
	// process that reloads its files refuses it: the CRL-only SIGHUP of one
	// that does not takes the CRL file as Vitess did before reloads.
	if vttls.FilesReloaded() {
		if err := r.incompletePEM(vttls.ServerFileContents{CRL: crl}); err != nil {
			return err
		}
	}
	// The CRL file has to give parsable CRLs on its own, before anything in
	// force is kept with it: an empty or broken file is a CRL file an operator
	// has to hear about, not one quietly left out of what the config checks
	// against.
	crls, err := vttls.ParseCRLs(crl)
	if err != nil {
		return err
	}
	inForce, missing := vttls.KeepLastCRLs(r.crls, crls, r.ca, r.ca)
	config, err := vttls.ServerConfigWithCRL(r.config, r.ca, inForce, crls)
	if err != nil {
		return err
	}
	r.sink(config)
	r.config = config
	r.crls = inForce
	r.missingCRLs = missing
	r.fileDigests[3] = sha256.Sum256(crl.Contents)
	// The fingerprint no longer describes the config, whose CRL may
	// differ from the one the last full load read: have the next reload
	// build it from the files again, whatever they hold.
	r.fingerprint = [sha256.Size]byte{}
	log.Info("Reloaded a server's CRL", slog.String("server", r.name), slog.String("crl", r.files.CRL))
	return missing
}

// ownSessionTickets has config, which a reload of every file built to replace
// the one in force, seal and open its session tickets with ticket keys of its
// own, which Go rotates daily and retires after a week, as it does for any
// config, so that no session established under the config it replaces
// resumes under it: the client makes a full handshake, against what the
// reload loaded. Go checks a resumed session only for a verified chain that
// still ends at a CA of the config, and the CRL check accepts a client on any
// one of its chains, so a session whose chains include one that ends at an
// intermediate CA that the reload removed from the CA file, and that the CRL
// of its root now revokes, would otherwise resume on that chain, which has
// nothing left to check its certificates against. A config handed to a server
// through GetConfigForClient would otherwise seal its tickets with the keys of
// the server's own config, which no reload changes, and keys set with
// SetSessionTicketKeys would no longer rotate. A reload of the CRL alone keeps
// the CA file, whose certificates that a CRL revokes end no chain, and clones
// the config with these, so the sessions resume, held against the reloaded
// CRL.
func ownSessionTickets(config *tls.Config) {
	config.WrapSession = config.EncryptTicket
	config.UnwrapSession = config.DecryptTicket
}

// failedCRL reports err, the error of the issuers whose last CRL the config in
// force kept because the CRL file holds none of them, as a failed reload. The
// config in force was built from the files, so unlike failed it does not say
// that the previous config stays in place.
func (r *TLSReloader) failedCRL(err error) error {
	tlsReloadErrors.Add(r.name, 1)
	err = vterrors.Wrapf(err, "the %s server's CRL file %s", r.name, r.files.CRL)
	log.Error("A server's CRL file holds no CRL of an issuer it still trusts; that issuer's last CRL stays in force", slog.String("server", r.name), slog.Any("error", err))
	return err
}

// failedLoad returns err, the error of the load at startup, with the files it
// was loading. Unlike failed, it neither counts a failed reload nor says that
// the previous config stays in place: there is none, and the caller fails.
func (r *TLSReloader) failedLoad(err error) error {
	return vterrors.Wrapf(err, "cannot load the %s server's TLS config from cert %s, key %s, ca %s, crl %s, server-ca %s", r.name, r.files.Cert, r.files.Key, r.files.CA, r.files.CRL, r.files.ServerCA)
}

func (r *TLSReloader) failed(err error) error {
	tlsReloadErrors.Add(r.name, 1)
	err = vterrors.Wrapf(err, "cannot load the %s server's TLS config from cert %s, key %s, ca %s, crl %s, server-ca %s; the previous config stays in place", r.name, r.files.Cert, r.files.Key, r.files.CA, r.files.CRL, r.files.ServerCA)
	log.Error("Cannot load a server's TLS config; the previous config stays in place", slog.String("server", r.name), slog.Any("error", err))
	return err
}

// failedReload reports err as a reload of every file that produced no config,
// and then applies the CRLs the CRL file holds to the config in use. An
// unusable certificate, key or CA file must not hold back revocation: without
// this, a rotation that leaves one of them unusable stops a new CRL from being
// applied until the files are fixed or the process restarts, which is less
// than Vitess did before these files could be reloaded, where a SIGHUP
// reloaded the CRL alone whatever else was wrong. The CRL is validated under
// the CA already in use, as a reload of the CRL alone validates it, and keeps
// the last CRL of each issuer of the config in use that the CRL file holds
// none of.
//
// What it returns is the reload's own error, counted once as a failed reload,
// whatever the CRL reload does: a config that could not be built is what the
// operator needs to hear about, and a CRL that cannot be applied is its own
// line in the log. The caller holds r.mu.
func (r *TLSReloader) failedReload(err error) error {
	err = r.failed(err)
	switch crlErr := r.reloadCRL(); crlErr {
	case nil:
	case r.missingCRLs:
		log.Error("A server's CRL file holds no CRL of an issuer it still trusts; that issuer's last CRL stays in force",
			slog.String("server", r.name), slog.String("crl", r.files.CRL), slog.Any("error", crlErr))
	default:
		log.Error("Cannot reload a server's CRL after its TLS config failed to load",
			slog.String("server", r.name), slog.String("crl", r.files.CRL), slog.Any("error", crlErr))
	}
	return err
}

// incompletePEM returns the error of the first file of contents that ends in
// an incomplete PEM block, see vttls.IncompletePEM, of the files read that
// changed since the config in force was built from them: a file that was
// already so then is not one caught while it is written, and refusing it would
// fail every reload until a restart.
func (r *TLSReloader) incompletePEM(contents vttls.ServerFileContents) error {
	digests := fileDigests(contents)
	for i, f := range serverFiles(contents) {
		if digests[i] == r.fileDigests[i] {
			continue
		}
		if err := vttls.IncompletePEM(f); err != nil {
			return err
		}
	}
	return nil
}

// serverFiles returns the certificate, key, CA, CRL and server CA contents of
// contents, in that order.
func serverFiles(contents vttls.ServerFileContents) [5]vttls.TLSFileContents {
	return [5]vttls.TLSFileContents{contents.Cert, contents.Key, contents.CA, contents.CRL, contents.ServerCA}
}

// fileDigests returns the SHA-256 digests of the files of contents, in the
// order of serverFiles.
func fileDigests(contents vttls.ServerFileContents) (digests [5][sha256.Size]byte) {
	for i, f := range serverFiles(contents) {
		digests[i] = sha256.Sum256(f.Contents)
	}
	return digests
}

// readCRL reads the CRL file alone. A process that does not reload its files
// takes a CRL file that is not a regular file, such as a named pipe, as Vitess
// did before reloads, on the SIGHUP that reloads the CRL alone: it reads it
// once, waiting for a writer of a named pipe for as long as that takes, see
// readCRLOnce. A process that reloads its files refuses it, see readStable.
func (r *TLSReloader) readCRL() (vttls.TLSFileContents, error) {
	onlyCRL := vttls.ServerTLSFiles{CRL: r.files.CRL}
	if !vttls.FilesReloaded() {
		if info, err := os.Stat(r.files.CRL); err == nil && !info.Mode().IsRegular() {
			return r.readCRLOnce(onlyCRL)
		}
	}
	contents, _, err := r.readStable(onlyCRL)
	if err != nil {
		return vttls.TLSFileContents{}, err
	}
	return contents.CRL, nil
}

// readCRLOnce reads the CRL file of files once, as the load at startup reads
// it, in a goroutine of its own, so that Stop does not wait for a read that
// waits for the writer of a named pipe: such a read is left to end whenever a
// writer comes, as the SIGHUP of Vitess before reloads left it, and the
// reload that made it fails.
func (r *TLSReloader) readCRLOnce(files vttls.ServerTLSFiles) (vttls.TLSFileContents, error) {
	type result struct {
		contents vttls.ServerFileContents
		err      error
	}
	read := make(chan result, 1)
	go func() {
		contents, err := readServerTLSFiles(files, false)
		read <- result{contents, err}
	}()
	select {
	case res := <-read:
		return res.contents.CRL, res.err
	case <-r.stopped:
		return vttls.TLSFileContents{}, vterrors.Errorf(vtrpcpb.Code_CANCELED, "the reloads of the %s server's TLS files were stopped while its CRL file %s was read", r.name, r.files.CRL)
	}
}

// readStable reads files until two reads in a row hold the same contents,
// so that the contents it returns are of one set of files rather than of
// two that were each half-replaced, and a certificate is never paired with
// another certificate's key. Only a reload reads this way, never the load at
// startup, see load. It gives up after maxReadAttempts reads. A file that is
// not a regular file is refused without being waited on, see
// vttls.ServerTLSFiles.ReadForReload: a named pipe whose writer has exited
// would block the reload, and Stop with it, for good.
func (r *TLSReloader) readStable(files vttls.ServerTLSFiles) (vttls.ServerFileContents, [sha256.Size]byte, error) {
	// Only the digest of the read before the current one is kept: what two
	// reads agreed on is what the later of them holds.
	_, fingerprint, err := r.read(files, true)
	if err != nil {
		return vttls.ServerFileContents{}, [sha256.Size]byte{}, err
	}
	for attempt := 2; attempt <= maxReadAttempts; attempt++ {
		if r.testHook != nil {
			r.testHook()
		}
		contents, contentsFingerprint, err := r.read(files, true)
		if err != nil {
			return vttls.ServerFileContents{}, [sha256.Size]byte{}, err
		}
		if contentsFingerprint == fingerprint {
			return contents, contentsFingerprint, nil
		}
		fingerprint = contentsFingerprint
	}
	return vttls.ServerFileContents{}, [sha256.Size]byte{}, vterrors.Errorf(vtrpcpb.Code_UNAVAILABLE, "the files kept changing across %d attempts to read them consistently", maxReadAttempts)
}

// read reads files and digests what they hold, as a reload reads them when
// reload is set.
func (r *TLSReloader) read(files vttls.ServerTLSFiles, reload bool) (vttls.ServerFileContents, [sha256.Size]byte, error) {
	contents, err := readServerTLSFiles(files, reload)
	if err != nil {
		return vttls.ServerFileContents{}, [sha256.Size]byte{}, err
	}
	return contents, digestContents(contents), nil
}

// digestContents digests the contents of a set of files.
func digestContents(contents vttls.ServerFileContents) (digest [sha256.Size]byte) {
	h := sha256.New()
	for _, body := range [][]byte{contents.Cert.Contents, contents.Key.Contents, contents.CA.Contents, contents.CRL.Contents, contents.ServerCA.Contents} {
		// Length-prefixed, so that no two sets of files digest alike.
		_ = binary.Write(h, binary.BigEndian, uint64(len(body)))
		h.Write(body)
	}
	copy(digest[:], h.Sum(nil))
	return digest
}

// leafCertificate returns the certificate that config presents.
func leafCertificate(config *tls.Config) *x509.Certificate {
	if len(config.Certificates) == 0 {
		return nil
	}
	cert := config.Certificates[0]
	if cert.Leaf != nil {
		return cert.Leaf
	}
	if len(cert.Certificate) == 0 {
		return nil
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return nil
	}
	return leaf
}
