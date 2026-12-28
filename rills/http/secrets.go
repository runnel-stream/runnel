package main

import (
	"encoding/base64"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

// authorize sets the request's auth from the credential files, read for
// every request since the shim may rewrite them. It first makes sure that
// the credential allows the request's own server.
func (c *client) authorize(req *http.Request) error {
	if c.cfg.Auth == nil {
		return nil
	}
	if err := c.checkServer(req.URL); err != nil {
		return err
	}
	header, value, err := c.login()
	if err != nil {
		return err
	}
	req.Header.Set(header, value)
	return nil
}

// login is the header that holds the secret, and its value.
func (c *client) login() (header, value string, err error) {
	a := c.cfg.Auth
	if a.Type == "basic" {
		user, err := c.secret(a.Credential, "username")
		if err != nil {
			return "", "", err
		}
		pass, err := c.secret(a.Credential, "password")
		if err != nil {
			return "", "", err
		}
		c.o.scrub.add(user + ":" + pass)
		return "Authorization", "Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"+pass)), nil
	}
	key := a.Key
	if key == "" {
		key = "token"
	}
	tok, err := c.secret(a.Credential, key)
	if err != nil {
		return "", "", err
	}
	if a.Type == "bearer" {
		return "Authorization", "Bearer " + tok, nil
	}
	return a.Header, tok, nil
}

// secret reads the credential file name/key, without its last line end, and
// gives it to the scrubber.
// Errors name the file, never its content.
func (c *client) secret(name, key string) (string, error) {
	p := filepath.Join(c.o.credentialsDir, name, key)
	b, err := os.ReadFile(p)
	if err != nil {
		var pe *os.PathError
		if errors.As(err, &pe) {
			err = pe.Err
		}
		return "", fmt.Errorf("auth: credential file %s/%s: %v (does the node have the static credential %q?)", name, key, err, name)
	}
	s := strings.TrimRight(string(b), "\r\n")
	if s == "" || strings.ContainsAny(s, "\r\n") {
		return "", fmt.Errorf("auth: credential file %s/%s is empty or holds more than one line", name, key)
	}
	c.o.scrub.add(s)
	// A username is most often no secret; some services take a key as one,
	// which is long enough.
	if len(strings.TrimSpace(s)) < minSecret && key != "username" && !c.short {
		c.short = true
		c.o.log("WARNING: the %s of the credential %s has fewer than %d characters: it is not taken out of the server's texts in this log", key, name, minSecret)
	}
	return s, nil
}

// checkServer makes sure that the login may be sent to the server of u: it is
// in the credential's key hosts, and over http:// both the config and the
// credential allow a connection without TLS.
func (c *client) checkServer(u *url.URL) error {
	a := c.cfg.Auth
	hosts, ok, err := c.optionalKey(a.Credential, "hosts")
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("the credential %s has no key hosts, so nothing was sent: add the key hosts to it with the servers the login is for, such as api.example.com, or * for any server", a.Credential)
	}
	anyHost, err := checkHosts(a.Credential, hosts, u)
	if err != nil {
		return err
	}
	if anyHost && !c.warned {
		c.warned = true
		c.o.log("WARNING: the key hosts of the credential %s has *: whoever edits the Pipeline can have its login sent to any server", a.Credential)
	}
	if u.Scheme == "https" {
		return nil
	}
	const reads = "url is http://, which sends the login over a connection anyone in the network path can read"
	if !a.AllowPlaintext {
		return errors.New("config: " + reads + ": use https://; or, if it is meant, set auth.allowPlaintext: true, for which the credential needs the key allowPlaintext with the text true")
	}
	// The operator, who made the credential, must allow it too.
	allow, _, err := c.optionalKey(a.Credential, "allowPlaintext")
	if err != nil {
		return err
	}
	if strings.TrimSpace(allow) != "true" {
		return fmt.Errorf("%s, and the credential %s does not allow that, so nothing was sent: use https://, or give the credential the key allowPlaintext with the text true", reads, a.Credential)
	}
	return nil
}

// optionalKey reads the credential file name/key; ok is false when there is
// none.
func (c *client) optionalKey(name, key string) (text string, ok bool, err error) {
	b, err := os.ReadFile(filepath.Join(c.o.credentialsDir, name, key))
	if errors.Is(err, fs.ErrNotExist) {
		return "", false, nil
	}
	if err != nil {
		var pe *fs.PathError
		if errors.As(err, &pe) {
			err = pe.Err
		}
		return "", false, fmt.Errorf("auth: credential file %s/%s: %v", name, key, err)
	}
	return string(b), true, nil
}

// checkHosts makes sure that the server of u is in text, the list of the
// credential name, whose entries are host (any port) or host:port, or *,
// which allows every server and is reported. The list is the operator's:
// without it whoever writes a Pipeline could have the login sent to a server
// of their own.
func checkHosts(name, text string, u *url.URL) (anyHost bool, err error) {
	host, port := sameHost(u.Hostname()), u.Port()
	if port == "" {
		port = "80"
		if u.Scheme == "https" {
			port = "443"
		}
	}
	port, ok := samePort(port)
	if !ok {
		return false, errors.New("config: url: its port is not a number from 1 to 65535")
	}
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
		eHost, ePort := e, ""
		if !isHost(e) {
			var err error
			eHost, ePort, err = net.SplitHostPort(e)
			ePort, ok = samePort(ePort)
			if err != nil || !ok || !isHost(eHost) {
				return false, fmt.Errorf("credential file %s/hosts is not a list of host or host:port, with commas or line ends between them", name)
			}
		}
		if sameHost(eHost) == host && (ePort == "" || ePort == port) {
			found = true
		}
	}
	if n == 0 {
		return false, fmt.Errorf("credential file %s/hosts is empty: name the servers the login is for, or * for any server", name)
	}
	if !found && !anyHost {
		return false, fmt.Errorf("config: the server in url, %s, is not one of those the credential %s is for (its key hosts): nothing was sent", net.JoinHostPort(host, port), name)
	}
	return anyHost, nil
}

var hostRE = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9._-]{0,252}$`)

func isHost(s string) bool { return hostRE.MatchString(s) || net.ParseIP(s) != nil }

// sameHost is host in one way of writing, to compare it.
func sameHost(host string) string {
	if ip := net.ParseIP(host); ip != nil {
		return ip.String()
	}
	return strings.ToLower(strings.TrimSuffix(host, "."))
}

// samePort is port in one way of writing, to compare it.
func samePort(port string) (string, bool) {
	n, err := strconv.ParseUint(port, 10, 16)
	return strconv.FormatUint(n, 10), err == nil && n > 0
}
