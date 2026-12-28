package main

import (
	"fmt"
	"net"
	"net/netip"
	"regexp"
	"strconv"
	"strings"
)

// checkHosts makes sure that the server the config names is in the
// credential's list, whose entries are host (any port) or host:port, or *,
// which allows every server and is reported. The list is the operator's:
// without it whoever writes a Pipeline could have the login sent to a server
// of their own.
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
		host, port, ok := parseHost(e)
		if !ok {
			return false, fmt.Errorf("credential file %s/hosts is not a list of host or host:port, with commas or line ends between them", c.Credential)
		}
		if sameHost(host) == sameHost(c.Host) && (port == 0 || port == c.Port) {
			found = true
		}
	}
	if n == 0 {
		return false, fmt.Errorf("credential file %s/hosts is empty: name the servers it is for", c.Credential)
	}
	if !found && !anyHost {
		return false, fmt.Errorf("config: the server %s is not one of those the credential %s is for (its key hosts): no connection was made",
			net.JoinHostPort(c.Host, strconv.Itoa(c.Port)), c.Credential)
	}
	return anyHost, nil
}

var hostRE = regexp.MustCompile(`^[A-Za-z0-9_]([A-Za-z0-9_.-]*[A-Za-z0-9_.])?$`)

func isHost(s string) bool {
	_, err := netip.ParseAddr(s)
	return err == nil || hostRE.MatchString(s)
}

// parseHost reads host or host:port; port 0: none was given.
func parseHost(s string) (host string, port int, ok bool) {
	if isHost(s) {
		return s, 0, true
	}
	host, p, err := net.SplitHostPort(s)
	if err != nil || !isHost(host) {
		return "", 0, false
	}
	n, err := strconv.ParseUint(p, 10, 16)
	return host, int(n), err == nil && n > 0
}

// sameHost is host in one way of writing, to compare it.
func sameHost(host string) string {
	if ip, err := netip.ParseAddr(host); err == nil {
		return ip.Unmap().String()
	}
	return strings.ToLower(strings.TrimSuffix(host, "."))
}
