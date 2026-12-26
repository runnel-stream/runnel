// Package tlsutil builds the TLS configurations of Runnel's connections to
// the coordinator: the coordinator's, from a certificate and key it reloads
// when they change, and its clients', from a CA bundle read anew for every
// connection.
package tlsutil

import (
	"crypto/tls"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/pki"
)

// stamp identifies one version of a file.
type stamp struct {
	mtime time.Time
	size  int64
}

// reloader serves the pair in dir, reading it again when either file
// changes.
type reloader struct {
	cert, key string
	logf      func(string, ...any)

	mu     sync.Mutex
	stamps [2]stamp // of the pair served
	pair   *tls.Certificate
	// failed are the stamps of the last pair that failed to load and was
	// logged; a stat failure has zero stamps.
	failed       [2]stamp
	failedLogged bool
}

func (r *reloader) stat() ([2]stamp, error) {
	var s [2]stamp
	for i, f := range []string{r.cert, r.key} {
		fi, err := os.Stat(f)
		if err != nil {
			return s, err
		}
		s[i] = stamp{fi.ModTime(), fi.Size()}
	}
	return s, nil
}

// load reads the pair if it changed since the pair served. A pair that does
// not load is not remembered, so it is tried again on the next call; while
// a last good pair is served, the failure is logged once per version of
// the files (their stamps), never on every handshake.
func (r *reloader) load() (*tls.Certificate, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s, err := r.stat()
	if err == nil && r.pair != nil && s == r.stamps {
		return r.pair, nil
	}
	if err == nil {
		var c tls.Certificate
		if c, err = tls.LoadX509KeyPair(r.cert, r.key); err == nil {
			r.pair, r.stamps = &c, s
			return r.pair, nil
		}
	}
	if r.pair != nil {
		if !r.failedLogged || s != r.failed {
			r.failed, r.failedLogged = s, true
			// The error names the files and what is wrong with them,
			// never their content.
			r.logf("tls: a new certificate pair in %s does not load, serving the last good one: %q",
				filepath.Dir(r.cert), err.Error())
		}
		return r.pair, nil // the last good pair
	}
	return nil, err
}

// ServerConfig returns the coordinator's configuration: dir holds
// names.TLSCertKey and names.TLSKeyKey, as a kubernetes.io/tls Secret mounts
// them. The pair is read
// again when either file's modification time (or size) changes; a pair that
// fails to load keeps the last good one and is logged through logf, once
// per version of the files. The first load must succeed.
func ServerConfig(dir string, logf func(string, ...any)) (*tls.Config, error) {
	r := &reloader{cert: filepath.Join(dir, names.TLSCertKey), key: filepath.Join(dir, names.TLSKeyKey), logf: logf}
	if _, err := r.load(); err != nil {
		return nil, fmt.Errorf("tls: %w", err)
	}
	return &tls.Config{
		MinVersion:     tls.VersionTLS13,
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) { return r.load() },
	}, nil
}

// ClientConfig returns a function whose every call returns a configuration
// that trusts the bundle in caFile as it is at that call and verifies the
// server under serverName, whatever address is dialled.
func ClientConfig(caFile, serverName string) func() (*tls.Config, error) {
	return func() (*tls.Config, error) {
		b, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("tls: CA bundle: %w", err)
		}
		pool, err := pki.Pool(b)
		if err != nil {
			return nil, fmt.Errorf("tls: CA bundle %s: %w", caFile, err)
		}
		if serverName == "" {
			return nil, errors.New("tls: no server name")
		}
		return &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: pool, ServerName: serverName}, nil
	}
}
