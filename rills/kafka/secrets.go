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

	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	"runnel.stream/runnel/rills/internal/rill"
)

// credentialsDir is where the shim puts static credentials:
// <dir>/<name>/<key>.
const credentialsDir = "/runnel/credentials"

// secrets are what the credential holds for the connection.
type secrets struct {
	username, password string
	ca                 *x509.CertPool    // nil: the system's
	cert               []tls.Certificate // of the client; none or one
	// allowed are the brokers the login or the certificate is for, as
	// brokerAddr writes them; nil: any.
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
	for _, key := range []string{"username", "password", "ca", "clientCert", "clientKey", "brokers", "allowPlaintext"} {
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
	pins, pinned := files["brokers"]
	anyBroker := strings.TrimSpace(pins) == "*"
	var allowed map[string]bool
	if pinned && !anyBroker {
		var err error
		if allowed, err = c.checkPins(pins); err != nil {
			return sec, err
		}
	}
	if c.SASL != saslNone {
		for _, key := range []string{"username", "password"} {
			v, ok := files[key]
			if !ok {
				return sec, fmt.Errorf("the credential %s has no key %s, which sasl %s needs (does the node have the static credential %q?)",
					c.Credential, key, c.SASL, c.Credential)
			}
			if v = strings.TrimRight(v, "\r\n"); v == "" || strings.ContainsAny(v, "\r\n") {
				return sec, fmt.Errorf("credential file %s/%s is empty or holds more than one line", c.Credential, key)
			}
			files[key] = v
		}
		if !pinned {
			return sec, fmt.Errorf("the credential %s has a login but no key brokers, which says where it may be sent: nothing was sent to any broker. Add the key to the credential, with the host:port of each broker it is for (or * for any broker)", c.Credential)
		}
		if anyBroker {
			log("WARNING: the key brokers of the credential %s is *: its login goes to whatever broker the config names", c.Credential)
		}
		// The author of the Pipeline asked for it in the config; the
		// operator, who made the credential, must allow it too.
		if !c.TLS && strings.TrimSpace(files["allowPlaintext"]) != "true" {
			return sec, fmt.Errorf("sasl %s without tls sends the login over a connection anyone in the network path can read, and the credential %s does not allow that: nothing was sent to any broker. Set tls: true, or give the credential the key allowPlaintext with the text true", c.SASL, c.Credential)
		}
		sec.username, sec.password, sec.allowed = files["username"], files["password"], allowed
	} else if _, ok := files["username"]; ok {
		log("the credential %s has a username, which is not used: sasl is none", c.Credential)
	}
	ca, hasCA := files["ca"]
	cert, hasCert := files["clientCert"]
	key, hasKey := files["clientKey"]
	if !c.TLS {
		if hasCA || hasCert || hasKey {
			log("WARNING: the credential %s has certificates, which are not used: tls is off", c.Credential)
		}
		return sec, nil
	}
	if c.SASL == saslNone && !hasCA && !hasCert && !hasKey && !pinned {
		return sec, fmt.Errorf("the credential %s has none of the keys ca, clientCert and clientKey, and sasl is none (does the node have the static credential %q?)",
			c.Credential, c.Credential)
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
		if !pinned {
			return sec, fmt.Errorf("the credential %s has a client certificate but no key brokers, which says where it may be used: nothing was sent to any broker. Add the key to the credential, with the host:port of each broker it is for (or * for any broker)", c.Credential)
		}
		if anyBroker && c.SASL == saslNone { // with sasl it was said above
			log("WARNING: the key brokers of the credential %s is *: its client certificate is used with whatever broker the config names", c.Credential)
		}
		sec.cert, sec.allowed = []tls.Certificate{pair}, allowed
	}
	return sec, nil
}

// checkPins makes sure that every broker of the config is in the
// credential's list, and gives the list. The list is the operator's: without
// it whoever writes a Pipeline could have the login sent to a host of their
// own.
func (c *config) checkPins(text string) (map[string]bool, error) {
	allowed := map[string]bool{}
	for _, b := range strings.FieldsFunc(text, func(r rune) bool { return r == ',' || r == '\n' || r == '\r' }) {
		if b = strings.TrimSpace(b); b == "" {
			continue
		}
		addr, ok := brokerAddr(b)
		if !ok {
			return nil, fmt.Errorf("credential file %s/brokers is not a list of host:port, with commas or line ends between them", c.Credential)
		}
		allowed[addr] = true
	}
	if len(allowed) == 0 {
		return nil, fmt.Errorf("credential file %s/brokers is empty: name the brokers it is for", c.Credential)
	}
	for i, b := range c.Brokers {
		if addr, _ := brokerAddr(b); !allowed[addr] {
			return nil, fmt.Errorf("config: brokers[%d] is not one of those the credential %s is for (its key brokers): nothing was sent to any broker", i, c.Credential)
		}
	}
	return allowed, nil
}

// parseCA is stricter than AppendCertsFromPEM, which skips what it cannot
// read: a CA left out would show up only as a broker that is not trusted.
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

// tlsConfig checks the brokers' certificates and names; there is no way to
// turn that off. The client fills in the name of each broker.
func (s *secrets) tlsConfig() *tls.Config {
	return &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: s.ca, Certificates: s.cert}
}

// mechanism is the login; nil without one.
func (s *secrets) mechanism(kind string) sasl.Mechanism {
	switch kind {
	case saslPlain:
		return plain.Auth{User: s.username, Pass: s.password}.AsMechanism()
	case saslScram256:
		return scram.Auth{User: s.username, Pass: s.password}.AsSha256Mechanism()
	case saslScram512:
		return scram.Auth{User: s.username, Pass: s.password}.AsSha512Mechanism()
	}
	return nil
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
