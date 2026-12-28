package main

import (
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// credentialsDir is where the shim puts static credentials:
// <dir>/<name>/<key>.
const credentialsDir = "/runnel/credentials"

// secrets are what the credential holds for the connection.
type secrets struct {
	username, password string         // "": no login
	ca                 *x509.CertPool // nil: the system's
}

// readSecrets reads the credential, giving the login to scrub before it is
// used. Errors name the file, never its content.
func (c *config) readSecrets(dir string, scrub *scrubber, log func(string, ...any)) (secrets, error) {
	var sec secrets
	if c.Credential == "" {
		return sec, nil
	}
	files := map[string]string{}
	for _, key := range []string{"username", "password", "ca", "hosts", "allowPlaintext"} {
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
		return sec, fmt.Errorf("the credential %s has none of the keys username, password, ca, hosts and allowPlaintext (does the node have the static credential %q?)",
			c.Credential, c.Credential)
	}
	_, hasUser := files["username"]
	_, hasPassword := files["password"]
	if hosts, ok := files["hosts"]; ok {
		anyHost, err := c.checkHosts(hosts)
		if err != nil {
			return sec, err
		}
		if anyHost && hasPassword {
			log("WARNING: the key hosts of the credential %s has *: whoever edits the Pipeline can have its login sent to any server", c.Credential)
		}
	} else if hasPassword {
		return sec, fmt.Errorf("the credential %s has a password and no key hosts, so nothing was sent: add the key hosts to it with the servers the login is for, such as smtp.example.com, or * for any server", c.Credential)
	}
	if hasUser != hasPassword {
		return sec, fmt.Errorf("the credential %s has only one of the keys username and password: a login needs both", c.Credential)
	}
	if hasUser {
		for _, key := range []string{"username", "password"} {
			v := strings.TrimRight(files[key], "\r\n")
			if v == "" || strings.ContainsAny(v, "\r\n\x00") {
				return sec, fmt.Errorf("credential file %s/%s is empty or holds more than one line", c.Credential, key)
			}
			files[key] = v
			scrub.add(v)
			scrub.add(base64.StdEncoding.EncodeToString([]byte(v)))
		}
		sec.username, sec.password = files["username"], files["password"]
		scrub.add(base64.StdEncoding.EncodeToString(plainResponse(sec)))
		if c.Security == securityNone {
			const reads = "security none sends the login over a connection anyone in the network path can read"
			if !c.AllowPlaintextAuth {
				return sec, errors.New("config: " + reads + ": use starttls or tls; or, if it is meant, set allowPlaintextAuth: true, for which the credential needs the key allowPlaintext with the text true")
			}
			// The operator, who made the credential, must allow it too.
			if strings.TrimSpace(files["allowPlaintext"]) != "true" {
				return sec, fmt.Errorf("%s, and the credential %s does not allow that, so nothing was sent: use starttls or tls, or give the credential the key allowPlaintext with the text true", reads, c.Credential)
			}
		}
	}
	if ca, ok := files["ca"]; ok {
		if c.Security == securityNone {
			log("WARNING: the credential %s has the key ca, which is not used: security is none", c.Credential)
			return sec, nil
		}
		if sec.ca, ok = parseCA([]byte(ca)); !ok {
			return sec, fmt.Errorf("credential file %s/ca is not one or more certificates in PEM form", c.Credential)
		}
	}
	return sec, nil
}

// checkHosts makes sure that the config's host is in the credential's list,
// whose entries are host (any port) or host:port, or *, which allows every
// server and is reported. The list is the
// operator's: without it whoever writes a Pipeline could have the login sent
// to a server of their own.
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
		host, port := e, ""
		if !isHost(e) {
			var err error
			host, port, err = net.SplitHostPort(e)
			p, perr := strconv.ParseUint(port, 10, 16)
			if err != nil || perr != nil || p == 0 || !isHost(host) {
				return false, fmt.Errorf("credential file %s/hosts is not a list of host or host:port, with commas or line ends between them", c.Credential)
			}
			port = strconv.FormatUint(p, 10)
		}
		if sameHost(host) == sameHost(c.Host) && (port == "" || port == strconv.Itoa(c.Port)) {
			found = true
		}
	}
	if n == 0 {
		return false, fmt.Errorf("credential file %s/hosts is empty: name the servers it is for, or leave the key out", c.Credential)
	}
	if !found && !anyHost {
		return false, fmt.Errorf("config: host, with its port %d, is not one of those the credential %s is for (its key hosts): no connection was made", c.Port, c.Credential)
	}
	return anyHost, nil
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

// scrubber takes secrets out of a text before it is logged.
type scrubber struct{ secrets []string }

// add makes the scrubber take out secret, also as an URL or a quoted string
// writes it.
func (s *scrubber) add(secret string) {
	quoted := strconv.Quote(secret)
	for _, v := range []string{secret, url.QueryEscape(secret), url.PathEscape(secret), quoted[1 : len(quoted)-1]} {
		if v != "" && !slices.Contains(s.secrets, v) {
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
