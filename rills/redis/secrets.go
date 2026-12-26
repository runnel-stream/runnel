package main

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"runnel.stream/runnel/rills/internal/rill"
)

// credentialsDir is where the shim puts static credentials:
// <dir>/<name>/<key>.
const credentialsDir = "/runnel/credentials"

// secrets are what the credential holds for the connection.
type secrets struct {
	username, password string            // password "": no login
	ca                 *x509.CertPool    // nil: the system's
	cert               []tls.Certificate // of the client; none or one
}

// readSecrets reads the credential, giving every secret to scrub before it
// is used. Errors name the file, never its content.
func (c *config) readSecrets(dir string, scrub *scrubber, log func(string, ...any)) (secrets, error) {
	var sec secrets
	if c.Credential == "" {
		return sec, nil
	}
	files := map[string]string{}
	for _, key := range []string{"username", "password", "ca", "clientCert", "clientKey", "hosts", "allowPlaintext"} {
		b, err := os.ReadFile(filepath.Join(dir, c.Credential, key))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			var pe *fs.PathError
			if errors.As(err, &pe) {
				err = pe.Err
			}
			return sec, fmt.Errorf("credential file %s/%s: %v", c.Credential, key, err)
		}
		files[key] = string(b)
		if key == "username" || key == "password" || key == "clientKey" {
			scrub.add(string(b))
			scrub.add(strings.TrimRight(string(b), "\r\n"))
		}
	}
	for _, l := range strings.Split(files["clientKey"], "\n") {
		if l = strings.TrimSpace(l); len(l) >= 8 && !strings.HasPrefix(l, "-----") {
			scrub.add(l)
		}
	}
	if len(files) == 0 {
		return sec, fmt.Errorf("the credential %s has none of the keys username, password, ca, clientCert, clientKey, hosts and allowPlaintext (does the node have the static credential %q?)",
			c.Credential, c.Credential)
	}
	_, hasUser := files["username"]
	_, hasPassword := files["password"]
	key, hasKey := files["clientKey"]
	cert, hasCert := files["clientCert"]
	if hosts, ok := files["hosts"]; ok {
		if strings.TrimSpace(hosts) != "*" {
			if err := c.checkHosts(hosts); err != nil {
				return sec, err
			}
		} else if hasPassword || hasKey {
			log("WARNING: the key hosts of the credential %s is *: whoever edits the Pipeline can have its login sent to any server", c.Credential)
		}
	} else if hasPassword || hasKey {
		return sec, fmt.Errorf("the credential %s has a password or a client key and no key hosts, which says where it may be sent: no connection was made. Add the key hosts to the credential, with the host:port of each server it is for (or * for any server)", c.Credential)
	}
	if hasUser && !hasPassword {
		return sec, fmt.Errorf("the credential %s has a username and no password", c.Credential)
	}
	ca, hasCA := files["ca"]
	if !c.TLS && (hasCA || hasCert || hasKey) {
		return sec, fmt.Errorf("the credential %s has certificates, so it is for connections with TLS, and tls is off: no connection was made. Set tls: true", c.Credential)
	}
	if hasPassword {
		for _, k := range []string{"username", "password"} {
			v, ok := files[k]
			if !ok {
				continue // the default user
			}
			if v = strings.TrimRight(v, "\r\n"); v == "" || strings.ContainsAny(v, "\r\n\x00") {
				return sec, fmt.Errorf("credential file %s/%s is empty or holds more than one line", c.Credential, k)
			}
			files[k] = v
		}
		if !c.TLS {
			// The author of the Pipeline and the owner of the password must
			// both want it.
			const reads = "a login without tls sends the password over a connection anyone in the network path can read"
			if !c.AllowPlaintextAuth {
				return sec, fmt.Errorf("config: %s: set tls: true; or, if it is meant, allowPlaintextAuth: true, for which the credential needs the key allowPlaintext with the text true", reads)
			}
			if strings.TrimSpace(files["allowPlaintext"]) != "true" {
				return sec, fmt.Errorf("%s, and the credential %s does not allow that: set tls: true, or give the credential the key allowPlaintext with the text true", reads, c.Credential)
			}
		}
		sec.username, sec.password = files["username"], files["password"]
	}
	if !c.TLS {
		return sec, nil
	}
	if hasCA {
		var ok bool
		if sec.ca, ok = parseCA([]byte(ca)); !ok {
			return sec, fmt.Errorf("credential file %s/ca is not one or more certificates in PEM form", c.Credential)
		}
	}
	if hasCert != hasKey {
		return sec, fmt.Errorf("the credential %s has only one of the keys clientCert and clientKey: a client certificate needs both", c.Credential)
	}
	if hasCert {
		pair, err := tls.X509KeyPair([]byte(cert), []byte(key))
		if err != nil {
			return sec, fmt.Errorf("credential files %s/clientCert and %s/clientKey are not a certificate and its unencrypted private key in PEM form", c.Credential, c.Credential)
		}
		sec.cert = []tls.Certificate{pair}
	}
	return sec, nil
}

// checkHosts makes sure that the config's host is in the credential's list.
// The list is the operator's: without it whoever writes a Pipeline could
// have the login sent to a server of their own.
func (c *config) checkHosts(text string) error {
	want, _ := hostAddr(c.Host)
	n, found := 0, false
	for _, h := range strings.FieldsFunc(text, func(r rune) bool { return r == ',' || r == '\n' || r == '\r' }) {
		if h = strings.TrimSpace(h); h == "" {
			continue
		}
		addr, ok := hostAddr(h)
		if !ok {
			return fmt.Errorf("credential file %s/hosts is not a list of host:port with commas or line ends between them, nor * alone", c.Credential)
		}
		n++
		found = found || addr == want
	}
	if n == 0 {
		return fmt.Errorf("credential file %s/hosts is empty: name the servers it is for", c.Credential)
	}
	if !found {
		return fmt.Errorf("config: host is not one of those the credential %s is for (its key hosts): no connection was made", c.Credential)
	}
	return nil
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
	return pool, n > 0 && n == begins
}

// tlsConfig checks the server's certificate and its name; there is no way
// to turn that off.
func (s *secrets) tlsConfig(host string) *tls.Config {
	return &tls.Config{MinVersion: tls.VersionTLS12, ServerName: host, RootCAs: s.ca, Certificates: s.cert}
}

// scrubber takes secrets out of a text before it is logged.
type scrubber struct{ secrets []string }

// add makes the scrubber take out s, also as an URL or a quoted string
// writes it.
func (s *scrubber) add(secret string) {
	if secret == "" {
		return
	}
	quoted := strconv.Quote(secret)
	j, _ := rill.Marshal(secret)
	for _, v := range []string{secret, url.QueryEscape(secret), url.PathEscape(secret),
		quoted[1 : len(quoted)-1], string(j[1 : len(j)-1])} {
		if !slices.Contains(s.secrets, v) {
			s.secrets = append(s.secrets, v)
		}
	}
	// Longest first: a secret inside another must not break that one up.
	slices.SortFunc(s.secrets, func(a, b string) int { return len(b) - len(a) })
}

func (s *scrubber) scrub(text string) string {
	for _, v := range s.secrets {
		text = strings.ReplaceAll(text, v, "***")
	}
	return text
}
