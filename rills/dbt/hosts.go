package main

import (
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/netip"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// hostList is one of the credential's keys hosts and gitHosts: the servers a
// value of the credential is for. The list is the operator's: without it
// whoever writes a Pipeline could have the password or the token sent to a
// server of their own.
type hostList struct {
	any     bool // *
	entries []hostEntry
}

// hostEntry is one server; port 0 is any.
type hostEntry struct {
	host string
	port int
}

// readHosts reads the key, whose entries are host or host:port, or *, which
// allows every server; nil when the credential has no such key.
func readHosts(dir, name, key string) (*hostList, error) {
	b, err := readFile(dir, name, key)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	l := &hostList{}
	for _, e := range strings.FieldsFunc(string(b), func(r rune) bool { return r == ',' || r == '\n' || r == '\r' }) {
		if e = strings.TrimSpace(e); e == "" {
			continue
		}
		if e == "*" {
			l.any = true
			continue
		}
		h, ok := parseHostEntry(e)
		if !ok {
			return nil, fmt.Errorf("credential file %s/%s is not a list of host or host:port, with commas or line ends between them", name, key)
		}
		l.entries = append(l.entries, h)
	}
	if !l.any && len(l.entries) == 0 {
		return nil, fmt.Errorf("credential file %s/%s is empty: name the servers it is for", name, key)
	}
	return l, nil
}

// has reports whether the value may go to host and port.
func (l *hostList) has(host string, port int) bool {
	return l.any || slices.ContainsFunc(l.entries, func(e hostEntry) bool {
		return sameHost(e.host) == sameHost(host) && (e.port == 0 || e.port == port)
	})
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

// readYes reads a key with which the operator allows something: its text is
// true, or it allows nothing.
func readYes(dir, name, key string) (bool, error) {
	b, err := readFile(dir, name, key)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return strings.TrimSpace(string(b)) == "true", err
}

// checkServers makes sure that what the config has of the credential goes
// only where the credential says: the password to a server of its key hosts,
// over a connection it allows, and the git token to a server of its key
// gitHosts. Before it has passed, nothing is sent.
func (c *config) checkServers(dir string, s secrets, log func(string, ...any)) error {
	if s.password != "" {
		if err := c.checkDatabase(dir, s, log); err != nil {
			return err
		}
	}
	if s.gitToken != "" && c.Project.Git != nil {
		return c.checkGitHost(dir, log)
	}
	return nil
}

func (c *config) checkDatabase(dir string, s secrets, log func(string, ...any)) error {
	t := c.Target
	l, err := readHosts(dir, c.Credential, "hosts")
	switch {
	case err != nil:
		return err
	case l == nil:
		return fmt.Errorf("the credential %s has a password and no key hosts, so nothing was sent: add the key hosts to it with the servers the password is for, such as db.example.com:%d, or * for any server", c.Credential, t.Port)
	case !l.has(t.Host, t.Port):
		return fmt.Errorf("config: the server %s is not one of those the credential %s is for (its key hosts): no connection was made", net.JoinHostPort(t.Host, strconv.Itoa(t.Port)), c.Credential)
	}
	if l.any {
		log("WARNING: the key hosts of the credential %s has *: whoever edits the Pipeline can have its password sent to any server", c.Credential)
	}
	plaintext, err := readYes(dir, c.Credential, "allowPlaintext")
	if err != nil {
		return err
	}
	unverified, err := readYes(dir, c.Credential, "allowUnverifiedTLS")
	if err != nil {
		return err
	}
	switch {
	case t.SSLMode == "disable" && !plaintext:
		return fmt.Errorf("config: target.sslmode disable sends the password over a connection anyone in the network path can read, and the credential %s does not allow that, so nothing was sent: use verify-full, or give the credential the key allowPlaintext with the text true", c.Credential)
	case t.SSLMode == "require" && s.ca != nil:
		return fmt.Errorf("config: target.sslmode require does not check who the server is, and the credential %s has the key ca to check it with, so nothing was sent: use verify-full", c.Credential)
	case t.SSLMode == "require" && !unverified && !plaintext:
		return fmt.Errorf("config: target.sslmode require does not check who the server is, so whoever is in the network path can take the password, and the credential %s does not allow that, so nothing was sent: use verify-full, or give the credential the key allowUnverifiedTLS with the text true", c.Credential)
	}
	return nil
}

func (c *config) checkGitHost(dir string, log func(string, ...any)) error {
	u, err := url.Parse(c.Project.Git.URL)
	if err != nil {
		return errors.New("config: project.git.url is not a URL")
	}
	port := 443
	if p := u.Port(); p != "" {
		if port, err = strconv.Atoi(p); err != nil {
			return errors.New("config: project.git.url is not a URL")
		}
	}
	l, err := readHosts(dir, c.Credential, "gitHosts")
	switch {
	case err != nil:
		return err
	case l == nil:
		return fmt.Errorf("the credential %s has a gitToken and no key gitHosts, so nothing was sent: add the key gitHosts to it with the servers the token is for, such as github.com, or * for any server", c.Credential)
	case !l.has(u.Hostname(), port):
		return fmt.Errorf("config: the server of project.git.url, %s, is not one of those the token of the credential %s is for (its key gitHosts): nothing was fetched", u.Host, c.Credential)
	}
	if l.any {
		log("WARNING: the key gitHosts of the credential %s has *: whoever edits the Pipeline can have its token sent to any server", c.Credential)
	}
	return nil
}
