package main

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/netip"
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

// secrets are the login and what the operator allows for it.
type secrets struct {
	user     string
	password string
	ca       *x509.CertPool // nil: the system's
	hosts    *hostList      // nil: there is no credential
	// The operator's yes to a login without TLS, and to one with TLS to a
	// server that is not checked.
	allowPlaintext, allowUnverifiedTLS bool
}

// readSecrets reads the credential, giving its password to scrub before it is
// used. Errors name the file, never its content.
func (c *config) readSecrets(dir string, scrub *scrubber, log func(string, ...any)) (secrets, error) {
	sec := secrets{user: c.User}
	if c.Credential == "" {
		return sec, nil
	}
	files := map[string]string{}
	for _, key := range []string{"password", "username", "hosts", "ca", "allowPlaintext", "allowUnverifiedTLS"} {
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
	}
	if _, ok := files["password"]; !ok {
		return sec, fmt.Errorf("the credential %s has no key password (does the node have the static credential %q?)", c.Credential, c.Credential)
	}
	for _, key := range []string{"password", "username"} {
		v, ok := files[key]
		if !ok {
			continue
		}
		v = strings.TrimRight(v, "\r\n")
		if v == "" || strings.ContainsAny(v, "\r\n") {
			return sec, fmt.Errorf("credential file %s/%s is empty or holds more than one line", c.Credential, key)
		}
		if !isHeader(v) {
			return sec, fmt.Errorf("credential file %s/%s has a control character, or a space at an end, which cannot be sent in a header", c.Credential, key)
		}
		files[key] = v
	}
	sec.password = files["password"]
	if len(sec.password) < minSecret {
		log("WARNING: the password of the credential %s has fewer than %d characters: it is not taken out of the server's texts in this log", c.Credential, minSecret)
	}
	scrub.add(sec.password)
	if name, ok := files["username"]; ok {
		if c.User != "" && c.User != name {
			return sec, fmt.Errorf("config: user is not the username of the credential %s: leave user out", c.Credential)
		}
		sec.user = name
	}
	if sec.user == "" {
		sec.user = defaultUser
	}
	text, ok := files["hosts"]
	if !ok {
		return sec, fmt.Errorf("the credential %s has a password and no key hosts, so nothing was sent: add the key hosts to it with the servers the login is for, such as clickhouse.example.com:%d, or * for any server", c.Credential, c.Port)
	}
	var err error
	if sec.hosts, err = c.parseHosts(text); err != nil {
		return sec, err
	}
	if err := c.checkHosts(sec.hosts); err != nil {
		return sec, err
	}
	if sec.hosts.any {
		log("WARNING: the key hosts of the credential %s has *: whoever edits the Pipeline can have its login sent to any server", c.Credential)
	}
	sec.allowPlaintext = strings.TrimSpace(files["allowPlaintext"]) == "true"
	sec.allowUnverifiedTLS = strings.TrimSpace(files["allowUnverifiedTLS"]) == "true"
	if text, ok := files["ca"]; ok {
		if sec.ca, ok = parseCA([]byte(text)); !ok {
			return sec, fmt.Errorf("credential file %s/ca is not one or more certificates in PEM form, and nothing else", c.Credential)
		}
	}
	return sec, c.checkWeakTLS(sec)
}

// checkWeakTLS refuses a login that the config, and not the credential, sends
// without TLS, or to a server that is not checked.
func (c *config) checkWeakTLS(sec secrets) error {
	switch {
	case c.TLS == tlsDisable && sec.ca != nil:
		return fmt.Errorf("config: tls disable does not check who the server is, and the credential %s has the key ca to check it with, so nothing was sent: use tls verify-full", c.Credential)
	case c.TLS == tlsDisable && !sec.allowPlaintext:
		return fmt.Errorf("config: tls disable sends the login over a connection anyone in the network path can read, and the credential %s does not allow that, so nothing was sent: use tls verify-full, or give the credential the key allowPlaintext with the text true", c.Credential)
	case c.TLS == tlsRequire && sec.ca != nil:
		return fmt.Errorf("config: tls require does not check who the server is, and the credential %s has the key ca to check it with, so nothing was sent: use tls verify-full", c.Credential)
	case c.TLS == tlsRequire && !sec.allowUnverifiedTLS && !sec.allowPlaintext:
		return fmt.Errorf("config: tls require does not check who the server is, so whoever is in the network path can take the login, and the credential %s does not allow that, so nothing was sent: use tls verify-full, or give the credential the key allowUnverifiedTLS with the text true", c.Credential)
	}
	return nil
}

// hostList is the credential's key hosts: the servers its login is for. The
// list is the operator's: without it whoever writes a Pipeline could have the
// password sent to a server of their own.
type hostList struct {
	any     bool // *
	entries []hostEntry
}

// hostEntry is one server; port 0 is any.
type hostEntry struct {
	host string
	port int
}

func (c *config) parseHosts(text string) (*hostList, error) {
	l := &hostList{}
	for _, e := range strings.FieldsFunc(text, func(r rune) bool { return r == ',' || r == '\n' || r == '\r' }) {
		if e = strings.TrimSpace(e); e == "" {
			continue
		}
		if e == "*" {
			l.any = true
			continue
		}
		h, ok := parseHostEntry(e)
		if !ok {
			return nil, fmt.Errorf("credential file %s/hosts is not a list of host or host:port, with commas or line ends between them", c.Credential)
		}
		l.entries = append(l.entries, h)
	}
	if !l.any && len(l.entries) == 0 {
		return nil, fmt.Errorf("credential file %s/hosts is empty: name the servers it is for", c.Credential)
	}
	return l, nil
}

func parseHostEntry(e string) (hostEntry, bool) {
	if isHost(e) {
		return hostEntry{host: e}, true
	}
	host, p, err := net.SplitHostPort(e)
	if err != nil || !isHost(host) {
		return hostEntry{}, false
	}
	n, err := strconv.ParseUint(p, 10, 16)
	return hostEntry{host, int(n)}, err == nil && n > 0
}

// checkHosts makes sure that the config's server, and the name it is checked
// for, are in the list. A nil list is that of a node without a login.
func (c *config) checkHosts(l *hostList) error {
	if l == nil || l.any {
		return nil
	}
	has := func(host string, port int) bool {
		return slices.ContainsFunc(l.entries, func(e hostEntry) bool {
			return sameHost(e.host) == sameHost(host) && (port == 0 || e.port == 0 || e.port == port)
		})
	}
	if !has(c.Host, c.Port) {
		return fmt.Errorf("config: the server %s is not one of those the credential %s is for (its key hosts): no connection was made", c.addr(), c.Credential)
	}
	if n := c.TLSServerName; n != "" && sameHost(n) != sameHost(c.Host) && !has(n, 0) {
		return fmt.Errorf("config: tlsServerName is neither the config's host nor one of the servers the credential %s is for (its key hosts): no connection was made", c.Credential)
	}
	return nil
}

// sameHost is host in one way of writing, to compare it.
func sameHost(host string) string {
	if ip, err := netip.ParseAddr(host); err == nil {
		return ip.Unmap().String()
	}
	return strings.ToLower(strings.TrimSuffix(host, "."))
}

// tlsConfig is the TLS of a connection; not used with tls disable.
func (c *config) tlsConfig(sec secrets) *tls.Config {
	tc := &tls.Config{ServerName: c.Host, MinVersion: tls.VersionTLS12}
	if c.TLSServerName != "" {
		tc.ServerName = c.TLSServerName
	}
	if c.TLS == tlsRequire {
		tc.InsecureSkipVerify = true // asked for by name; the docs say what it means
		return tc
	}
	tc.RootCAs = sec.ca // nil: the system's
	return tc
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

// minSecret is the fewest characters of a secret that is scrubbed. Taking out
// a shorter one, such as 4, would garble the log and show what it is.
const minSecret = 6

// scrubber takes secrets out of a text before it is logged.
type scrubber struct{ secrets []string }

// add makes the scrubber take out secret, also as an URL or a quoted string
// writes it.
func (s *scrubber) add(secret string) {
	if len(secret) < minSecret {
		return
	}
	quoted := strconv.Quote(secret)
	j, _ := rill.Marshal(secret)
	for _, v := range []string{secret, url.QueryEscape(secret), url.PathEscape(secret), quoted[1 : len(quoted)-1], string(j[1 : len(j)-1])} {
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
