package main

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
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
	"unicode/utf8"

	"runnel.stream/runnel/rills/internal/rill"
)

// credentialsDir is where the shim puts static credentials:
// <dir>/<name>/<key>.
const credentialsDir = "/runnel/credentials"

// secrets are what the credential holds for the connection.
type secrets struct {
	username, password string            // "": no login with them
	certLogin          bool              // the certificate is the login
	ca                 *x509.CertPool    // nil: the system's
	cert               []tls.Certificate // of the client; none or one
	// allowed are the servers that may be connected to, host:port; nil: any.
	allowed map[string]bool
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
	}
	if len(files) == 0 {
		return sec, fmt.Errorf("the credential %s has none of the keys username, password, ca, clientCert, clientKey and hosts (does the node have the static credential %q?)",
			c.Credential, c.Credential)
	}
	if p := strings.TrimRight(files["password"], "\r\n"); utf8.RuneCountInString(p) >= minScrubbed {
		scrub.add(p)
	} else if p != "" {
		log("WARNING: the password of the credential %s has fewer than %d characters: it is too short to be taken out of the log, should a message hold it", c.Credential, minScrubbed)
	}
	scrub.add(files["clientKey"])
	for _, l := range strings.Split(files["clientKey"], "\n") {
		if l = strings.TrimSpace(l); len(l) >= 8 && !strings.HasPrefix(l, "-----") {
			scrub.add(l)
		}
	}

	_, hasUser := files["username"]
	_, hasPassword := files["password"]
	cert, hasCert := files["clientCert"]
	key, hasKey := files["clientKey"]
	secret := hasPassword || hasKey
	if pins, ok := files["hosts"]; !ok {
		if secret {
			return sec, fmt.Errorf("the credential %s has a password or a key but no key hosts, which says where it may be sent: no connection was made. Add the key to the credential, with the host:port of each server it is for (with srv the SRV name, without a port), or * for any server", c.Credential)
		}
	} else if strings.TrimSpace(pins) == "*" {
		if secret {
			log("WARNING: the key hosts of the credential %s is *: its login goes to whatever server the config names", c.Credential)
		}
	} else {
		allowed, err := c.checkPins(pins)
		if err != nil {
			return sec, err
		}
		if secret {
			sec.allowed = allowed
		}
	}
	ca, hasCA := files["ca"]
	if !c.TLS && (hasCA || hasCert || hasKey) {
		return sec, fmt.Errorf("the credential %s has certificates, so its servers speak TLS, and tls is off: no connection was made. Set tls: true", c.Credential)
	}

	if hasUser != hasPassword {
		return sec, fmt.Errorf("the credential %s has only one of the keys username and password: a login needs both", c.Credential)
	}
	if hasUser {
		if c.AuthSource == externalSource {
			return sec, errors.New("config: authSource $external is for a login by certificate (clientCert, clientKey), and the credential has a password")
		}
		for _, key := range []string{"username", "password"} {
			v := strings.TrimRight(files[key], "\r\n")
			if v == "" || strings.ContainsAny(v, "\r\n\x00") {
				return sec, fmt.Errorf("credential file %s/%s is empty or holds more than one line", c.Credential, key)
			}
			files[key] = v
		}
		// Two people have to want this: the author of the Pipeline and the
		// owner of the login.
		if !c.TLS && (!c.AllowPlaintextAuth || strings.TrimSpace(files["allowPlaintext"]) != "true") {
			return sec, fmt.Errorf("a login without tls goes over a connection anyone in the network path can read and change: set tls: true. If a login without it is meant, the config needs allowPlaintextAuth: true and the credential %s the key allowPlaintext with the content true", c.Credential)
		}
		sec.username, sec.password = files["username"], files["password"]
	}

	if hasCert != hasKey {
		return sec, fmt.Errorf("the credential %s has only one of the keys clientCert and clientKey: a client certificate needs both", c.Credential)
	}
	if c.AuthSource == externalSource {
		if !hasCert || !c.TLS {
			return sec, errors.New("config: authSource $external is a login by certificate: it needs tls and a credential with the keys clientCert and clientKey")
		}
		sec.certLogin = true
	}
	if hasCA {
		var ok bool
		if sec.ca, ok = parseCA([]byte(ca)); !ok {
			return sec, fmt.Errorf("credential file %s/ca is not one or more certificates in PEM form", c.Credential)
		}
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

// minScrubbed is the least characters of a password that is taken out of the
// log: a shorter one is in many words.
const minScrubbed = 6

// checkPins makes sure that every host of the config is in the credential's
// list, and gives the list. The list is the operator's: without it whoever writes a Pipeline
// could have the login sent to a server of their own. An SRV name is in the
// list without a port, a server with one, and neither stands for the other.
func (c *config) checkPins(text string) (map[string]bool, error) {
	allowed := map[string]bool{}
	for _, h := range strings.FieldsFunc(text, func(r rune) bool { return r == ',' || r == '\n' || r == '\r' }) {
		if h = strings.TrimSpace(h); h == "" {
			continue
		}
		addr, ok := hostAddr(h)
		if !ok && srvRE.MatchString(h) {
			addr, ok = strings.ToLower(h), true
		}
		if !ok {
			return nil, fmt.Errorf("credential file %s/hosts is not a list of host:port or SRV names, with commas or line ends between them, or * alone", c.Credential)
		}
		allowed[addr] = true
	}
	if len(allowed) == 0 {
		return nil, fmt.Errorf("credential file %s/hosts is empty: name the servers it is for", c.Credential)
	}
	for i, h := range c.Hosts {
		if !allowed[h] {
			return nil, fmt.Errorf("config: hosts[%d] is not one of those the credential %s is for (its key hosts): no connection was made", i, c.Credential)
		}
	}
	return allowed, nil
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

// tlsConfig checks the servers' certificates and names; there is no way to
// turn that off. The driver fills in the name of each server.
func (s *secrets) tlsConfig() *tls.Config {
	return &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: s.ca, Certificates: s.cert}
}

// scrubber takes secrets out of a text before it is logged.
type scrubber struct{ secrets []string }

// add makes the scrubber take out secret, also as an URL, a quoted string or
// base64 writes it.
func (s *scrubber) add(secret string) {
	if secret == "" {
		return
	}
	quoted := strconv.Quote(secret)
	j, _ := rill.Marshal(secret)
	for _, v := range []string{secret, url.QueryEscape(secret), url.PathEscape(secret),
		quoted[1 : len(quoted)-1], string(j[1 : len(j)-1]), base64.StdEncoding.EncodeToString([]byte(secret))} {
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
