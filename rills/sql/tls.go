package main

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// readCA reads the credential's key ca, one or more PEM certificates; nil
// when the credential has none. Errors name the file, never its content.
func readCA(dir, name string) (*x509.CertPool, error) {
	b, err := os.ReadFile(filepath.Join(dir, name, "ca"))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		var pe *fs.PathError
		if errors.As(err, &pe) {
			err = pe.Err
		}
		return nil, fmt.Errorf("credential file %s/ca: %v", name, err)
	}
	pool, ok := parseCA(b)
	if !ok {
		return nil, fmt.Errorf("credential file %s/ca: the key ca is not one or more certificates in PEM (-----BEGIN CERTIFICATE-----), and nothing else", name)
	}
	return pool, nil
}

// parseCA is stricter than AppendCertsFromPEM, which skips what it cannot
// read: a CA left out would show up only as a server that is not trusted.
func parseCA(b []byte) (*x509.CertPool, bool) {
	pool := x509.NewCertPool()
	n, begins := 0, strings.Count(string(b), "-----BEGIN")
	for {
		block, rest := pem.Decode(b)
		if block == nil {
			break
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if block.Type != "CERTIFICATE" || err != nil {
			return nil, false
		}
		pool.AddCert(cert)
		n++
		b = rest
	}
	// pem.Decode passes over blocks that are damaged.
	return pool, n > 0 && n == begins
}

// tlsConfig is the TLS of a connection to host in mode require or
// verify-full; nil in mode disable.
func (c *config) tlsConfig(mode, host string, sec secrets) *tls.Config {
	if mode == tlsDisable {
		return nil
	}
	tc := &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12}
	if c.TLSServerName != "" {
		tc.ServerName = c.TLSServerName
	}
	if mode == tlsRequire {
		tc.InsecureSkipVerify = true // asked for by name; the docs say what it means
		return tc
	}
	tc.RootCAs = sec.ca // nil: the system's
	return tc
}

// tlsPrefer is a connection string's mode that falls back to plain text.
const tlsPrefer = "prefer"

// tlsMode is the mode of a connection whose connection string asks for dsn
// ("" when it does not say): the config's, or a stronger one of the
// connection string. A weaker one is refused, not passed over: one of the
// two is a mistake.
func (c *config) tlsMode(dsn string) (string, error) {
	rank := map[string]int{tlsDisable: 0, tlsRequire: 1, tlsVerifyFull: 2}
	switch {
	case dsn == "":
		return c.TLS, nil
	case dsn == tlsPrefer:
		return "", fmt.Errorf("credential file %s/dsn asks for TLS only if the server has it, which is not supported: use disable, require or verify-full, or leave it out for the config's tls", c.Credential)
	case rank[dsn] < rank[c.TLS]:
		return "", fmt.Errorf("credential file %s/dsn asks for weaker TLS (%s) than the config's tls, %s: take it out of the dsn, or set tls: %s in the config", c.Credential, dsn, c.TLS, dsn)
	}
	return dsn, nil
}

// connectError is the error of a connection to addr. That of a certificate
// says what to do and nothing of what is in the certificate.
func (c *config) connectError(addr string, err error) error {
	var ve *tls.CertificateVerificationError
	if !errors.As(err, &ve) {
		return fmt.Errorf("connecting to %s: %w", addr, plainError(err, nil))
	}
	why := "it could not be verified"
	var host x509.HostnameError
	var unknown x509.UnknownAuthorityError
	var invalid x509.CertificateInvalidError
	switch {
	case errors.As(err, &host):
		why = "it is not for the name the node connects to (if the host is an address or a proxy, set tlsServerName to a name in the certificate that the credential's key hosts has too)"
	case errors.As(err, &unknown):
		why = "its certificate authority is not known"
	case errors.As(err, &invalid) && invalid.Reason == x509.Expired:
		why = "it has expired or is not valid yet"
	}
	return fmt.Errorf("connecting to %s: the server's certificate was not trusted: %s. Put the certificate authority of the server (PEM) in the key ca of the credential %s, or, if the credential has no ca and its key allowUnverifiedTLS is true, set tls: require, which encrypts without checking who the server is",
		addr, why, c.Credential)
}
