package main

import (
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// readOptional reads the credential file name/key; ok is false when there is
// none. Errors name the file, never its content.
func readOptional(dir, name, key string) (text string, ok bool, err error) {
	b, err := os.ReadFile(filepath.Join(dir, name, key))
	if errors.Is(err, fs.ErrNotExist) {
		return "", false, nil
	}
	if err != nil {
		var pe *fs.PathError
		if errors.As(err, &pe) {
			err = pe.Err
		}
		return "", false, fmt.Errorf("credential file %s/%s: %v", name, key, err)
	}
	return string(b), true, nil
}

// readYes reads a key with which the operator allows something: its text is
// true, or it allows nothing.
func readYes(dir, name, key string) (bool, error) {
	text, _, err := readOptional(dir, name, key)
	return strings.TrimSpace(text) == "true", err
}

// checkWeakTLS refuses a login that the config, and not the credential, sends
// without TLS, or to a server that is not checked.
func (c *config) checkWeakTLS(sec secrets) error {
	switch {
	case c.TLS == tlsDisable && !sec.allowPlaintext:
		return fmt.Errorf("config: tls disable sends the login over a connection anyone in the network path can read, and the credential %s does not allow that, so nothing was sent: use tls verify-full, or give the credential the key allowPlaintext with the text true", c.Credential)
	case c.TLS == tlsRequire && sec.ca != nil:
		return fmt.Errorf("config: tls require does not check who the server is, and the credential %s has the key ca to check it with, so nothing was sent: use tls verify-full", c.Credential)
	case c.TLS == tlsRequire && !sec.allowUnverifiedTLS && !sec.allowPlaintext:
		return fmt.Errorf("config: tls require does not check who the server is, so whoever is in the network path can take the login, and the credential %s does not allow that, so nothing was sent: use tls verify-full, or give the credential the key allowUnverifiedTLS with the text true", c.Credential)
	}
	return nil
}

// checkDSNLogin checks what the config changes about the connection of a dsn
// that has a password: its TLS, when the dsn asks for none (asks is ""), and
// the name the server is checked for, which must be one of the dsn's hosts or
// in the key hosts.
func (c *config) checkDSNLogin(asks string, hosts []string, sec secrets) error {
	if asks == "" {
		if err := c.checkWeakTLS(sec); err != nil {
			return err
		}
	}
	if c.TLSServerName == "" || sec.hosts != nil && sec.hosts.names(c.TLSServerName) {
		return nil
	}
	for _, h := range hosts {
		if sameHost(h) == sameHost(c.TLSServerName) {
			return nil
		}
	}
	return fmt.Errorf("config: tlsServerName is neither the server in the dsn of the credential %s nor one of those in its key hosts: no connection was made", c.Credential)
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

// readHosts reads the key hosts, whose entries are host or host:port, or *,
// which allows every server; nil when the credential has none.
func (c *config) readHosts(dir string) (*hostList, error) {
	text, ok, err := readOptional(dir, c.Credential, "hosts")
	if err != nil || !ok {
		return nil, err
	}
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

// has reports whether the login may go to host and port.
func (l *hostList) has(host string, port int) bool {
	return l.any || slices.ContainsFunc(l.entries, func(e hostEntry) bool {
		return sameHost(e.host) == sameHost(host) && (e.port == 0 || e.port == port)
	})
}

// names reports whether host is in the list, with any port.
func (l *hostList) names(host string) bool {
	return l.any || slices.ContainsFunc(l.entries, func(e hostEntry) bool { return sameHost(e.host) == sameHost(host) })
}

// checkHosts makes sure that the config's host and port, and the name the
// server is checked for, are in the credential's key hosts, and returns them.
func (c *config) checkHosts(dir string, log func(string, ...any)) (*hostList, error) {
	l, err := c.readHosts(dir)
	switch {
	case err != nil:
		return nil, err
	case l == nil:
		return nil, fmt.Errorf("the credential %s has a password and no key hosts, so nothing was sent: add the key hosts to it with the servers the login is for, such as db.example.com:%d, or * for any server", c.Credential, c.Port)
	case !l.has(c.Host, c.Port):
		return nil, fmt.Errorf("config: the server %s is not one of those the credential %s is for (its key hosts): no connection was made", net.JoinHostPort(c.Host, itoa(c.Port)), c.Credential)
	case c.TLSServerName != "" && sameHost(c.TLSServerName) != sameHost(c.Host) && !l.names(c.TLSServerName):
		return nil, fmt.Errorf("config: tlsServerName is neither the config's host nor one of the servers the credential %s is for (its key hosts): no connection was made", c.Credential)
	}
	if l.any {
		log("WARNING: the key hosts of the credential %s has *: whoever edits the Pipeline can have its login sent to any server", c.Credential)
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

var hostRE = regexp.MustCompile(`^[A-Za-z0-9_]([A-Za-z0-9_.-]{0,252})$`)

func isHost(s string) bool {
	_, err := netip.ParseAddr(s)
	return err == nil || hostRE.MatchString(s)
}

// sameHost is host in one way of writing, to compare it.
func sameHost(host string) string {
	if ip, err := netip.ParseAddr(host); err == nil {
		return ip.Unmap().String()
	}
	return strings.ToLower(strings.TrimSuffix(host, "."))
}

// dropPostgresEnv unsets the variables pgconn takes settings from. The author
// of a Pipeline sets a node's environment, and with PGHOST, PGSERVICE or
// PGSERVICEFILE could name the server for a connection string that names none.
func dropPostgresEnv() error {
	for _, e := range os.Environ() {
		if name, _, _ := strings.Cut(e, "="); strings.HasPrefix(name, "PG") {
			if err := os.Unsetenv(name); err != nil {
				return err
			}
		}
	}
	return nil
}
