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

	"runnel.stream/runnel/rills/internal/rill"
)

// credentialsDir is where the shim puts static credentials:
// <dir>/<name>/<key>.
const credentialsDir = "/runnel/credentials"

// secrets are what the credential holds for the connection.
type secrets struct {
	authorization string         // the header; "": no login
	ca            *x509.CertPool // nil: the system's
}

// readSecrets reads the credential, giving its secrets to scrub before they
// are used. Errors name the file, never its content.
func (c *config) readSecrets(dir string, scrub *scrubber, log func(string, ...any)) (secrets, error) {
	var sec secrets
	if c.Credential == "" {
		return sec, nil
	}
	files := map[string]string{}
	for _, key := range []string{"username", "password", "apiKey", "ca", "hosts", "allowPlaintext"} {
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
		return sec, fmt.Errorf("the credential %s has none of the keys username, password, apiKey, ca, hosts and allowPlaintext (does the node have the static credential %q?)",
			c.Credential, c.Credential)
	}
	_, hasUser := files["username"]
	_, hasPassword := files["password"]
	_, hasKey := files["apiKey"]
	if hosts, ok := files["hosts"]; ok {
		anyHost, err := c.checkHosts(hosts)
		if err != nil {
			return sec, err
		}
		if anyHost && (hasPassword || hasKey) {
			log("WARNING: the key hosts of the credential %s has *: whoever edits the Pipeline can have its login sent to any server", c.Credential)
		}
	} else if hasPassword || hasKey {
		return sec, fmt.Errorf("the credential %s has a password or an API key and no key hosts, so nothing was sent: add the key hosts to it with the servers the login is for, such as search.example.com:9200, or * for any server", c.Credential)
	}
	if hasKey && (hasUser || hasPassword) {
		return sec, fmt.Errorf("the credential %s has the key apiKey and a username or password: a login is one or the other", c.Credential)
	}
	if hasUser != hasPassword {
		return sec, fmt.Errorf("the credential %s has only one of the keys username and password: a login needs both", c.Credential)
	}
	for _, key := range []string{"username", "password", "apiKey"} {
		v, ok := files[key]
		if !ok {
			continue
		}
		v = strings.TrimRight(v, "\r\n")
		if v == "" || strings.ContainsAny(v, "\r\n\x00") {
			return sec, fmt.Errorf("credential file %s/%s is empty or holds more than one line", c.Credential, key)
		}
		files[key] = v
		// The username is no secret, and a common word such as elastic.
		if key == "username" {
			continue
		}
		if len(v) < minSecret {
			log("WARNING: the %s of the credential %s has fewer than %d characters: it is not taken out of the server's texts in this log", key, c.Credential, minSecret)
		}
		scrub.add(v)
	}
	switch {
	case hasUser:
		if strings.Contains(files["username"], ":") {
			return sec, fmt.Errorf("credential file %s/username holds a colon, which no such login can have", c.Credential)
		}
		both := base64.StdEncoding.EncodeToString([]byte(files["username"] + ":" + files["password"]))
		scrub.add(both)
		sec.authorization = "Basic " + both
	case hasKey:
		key := files["apiKey"]
		if strings.ContainsFunc(key, func(r rune) bool { return r <= ' ' || r > '~' || r == ':' }) {
			return sec, fmt.Errorf("credential file %s/apiKey is not an encoded API key: it must be what the server gives as encoded, the base64 of id:api_key", c.Credential)
		}
		if b, err := base64.StdEncoding.DecodeString(key); err == nil {
			// An error could name the key in its other form.
			scrub.add(string(b))
			if _, secret, ok := strings.Cut(string(b), ":"); ok {
				scrub.add(secret)
			}
		}
		sec.authorization = "ApiKey " + key
	}
	// Both must agree: with the config alone whoever edits the Pipeline could
	// take TLS away from the operator's login.
	if sec.authorization != "" && !c.tls && !(c.AllowPlaintextAuth && strings.TrimSpace(files["allowPlaintext"]) == "true") {
		return sec, fmt.Errorf("config: url is http://, which sends the login over a connection anyone in the network path can read: use https://, or if that is meant set allowPlaintextAuth: true in the config and the key allowPlaintext to true in the credential %s", c.Credential)
	}
	if ca, ok := files["ca"]; ok {
		if !c.tls {
			return sec, fmt.Errorf("config: url is http://, and the credential %s has the key ca, which is for https://", c.Credential)
		}
		if sec.ca, ok = parseCA([]byte(ca)); !ok {
			return sec, fmt.Errorf("credential file %s/ca is not one or more certificates in PEM form", c.Credential)
		}
	}
	return sec, nil
}

// checkHosts makes sure that the server of the config's url is in the
// credential's list, whose entries are host:port, or *, which allows every
// server and is reported. The list is the operator's: without it whoever
// writes a Pipeline could have the login sent to a server of their own.
func (c *config) checkHosts(text string) (anyHost bool, err error) {
	n, found := 0, false
	for _, e := range strings.FieldsFunc(text, func(r rune) bool { return r == ',' || r == '\n' || r == '\r' }) {
		if e = strings.TrimSpace(e); e == "" {
			continue
		}
		n++
		if e == "*" {
			anyHost = true
			continue
		}
		addr, ok := hostPort(e)
		if !ok {
			return false, fmt.Errorf("credential file %s/hosts is not a list of host:port, with commas or line ends between them", c.Credential)
		}
		found = found || addr == c.hostPort
	}
	if n == 0 {
		return false, fmt.Errorf("credential file %s/hosts is empty: name the servers it is for", c.Credential)
	}
	if !found && !anyHost {
		return false, fmt.Errorf("config: the server in url, %s, is not one of those the credential %s is for (its key hosts): no connection was made", c.hostPort, c.Credential)
	}
	return anyHost, nil
}

// tlsConfig checks the server's certificate and name; there is no way to
// turn that off.
func (s *secrets) tlsConfig() *tls.Config {
	return &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: s.ca}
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
