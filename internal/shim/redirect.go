package shim

import (
	"net"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"runnel.stream/runnel/internal/allowlist"
)

// maxRedirects is how many REDIRECTs in a row the shim follows before it
// falls back to Options.CoordinatorAddr.
const maxRedirects = 3

// ParseRedirectAllow parses a comma-separated allow list (as in
// EnvRedirectAllow) into normalised entries; see Options.RedirectAllow and
// allowlist.Parse.
func ParseRedirectAllow(list string) ([]string, error) { return allowlist.Parse(list) }

// validPort reports whether p is a decimal port 1-65535.
func validPort(p string) bool {
	if p == "" || strings.Trim(p, "0123456789") != "" {
		return false
	}
	n, err := strconv.ParseUint(p, 10, 16)
	return err == nil && n > 0
}

// checkRedirect decides whether a REDIRECT to addr may be followed and
// returns the exact address to dial: the checked host and port. addr must
// be host:port with a port 1-65535. A host that parses as an IP address
// (netip, the dialer's family of parser) must have no zone and match an IP
// or CIDR entry, compared unmapped; any other host must be a valid DNS host
// name (a trailing dot allowed) and match a name or .suffix entry. Anything
// else, including any host with "%", never matches. An empty allow list
// matches nothing, so the token is never sent to an address the coordinator
// alone chose.
func checkRedirect(allow []string, addr string) (string, bool) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil || !validPort(port) || host == "" || strings.Contains(host, "%") {
		return "", false
	}
	var entries []allowlist.Entry
	for _, a := range allow {
		if e, err := allowlist.ParseEntry(strings.TrimSpace(a)); err == nil {
			entries = append(entries, e)
		}
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		if ip.Zone() != "" {
			return "", false
		}
		u := ip.Unmap()
		for _, e := range entries {
			if (e.Prefix.IsValid() && e.Prefix.Contains(u)) || (e.Addr.IsValid() && e.Addr == u) {
				return net.JoinHostPort(ip.String(), port), true
			}
		}
		return "", false
	}
	name := strings.TrimSuffix(host, ".")
	if !allowlist.ValidHostName(name) {
		return "", false
	}
	name = strings.ToLower(name) // ASCII only, checked above
	for _, e := range entries {
		if (e.Suffix != "" && strings.HasSuffix(name, e.Suffix)) || (e.Name != "" && name == e.Name) {
			return net.JoinHostPort(strings.ToLower(host), port), true
		}
	}
	return "", false
}

// checkIPRedirect accepts addr when it is an IP literal without a zone and
// with a port 1-65535, and returns the address to dial. Under TLS the
// coordinator's certificate is verified wherever the shim dials, so the
// token reaches an address the coordinator alone chose only if that address
// proves to be a coordinator. A host name is still refused.
func checkIPRedirect(addr string) (string, bool) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil || !validPort(port) {
		return "", false
	}
	ip, err := netip.ParseAddr(host)
	if err != nil || ip.Zone() != "" {
		return "", false
	}
	return net.JoinHostPort(ip.String(), port), true
}

// redirectAllowed reports whether checkRedirect accepts addr.
func redirectAllowed(allow []string, addr string) bool {
	_, ok := checkRedirect(allow, addr)
	return ok
}

// redirectBackoff is the wait before the n-th reconnect in a row caused by a
// REDIRECT: reconnectMin doubling up to maxBackoff.
func redirectBackoff(n int, maxBackoff time.Duration) time.Duration {
	d := reconnectMin
	for i := 1; i < n && d < maxBackoff; i++ {
		d *= 2
	}
	return min(d, maxBackoff)
}

// nextAfterRedirect decides where a REDIRECT to target leads after
// redirects REDIRECTs in a row: the target with the count raised, or the
// configured address with the count reset (not allowed, or too many). With
// TLS and an empty allow list an IP literal is allowed (checkIPRedirect);
// otherwise the allow list decides.
func (d *dialer) nextAfterRedirect(target string, redirects int) (addr string, n int) {
	var (
		dial string
		ok   bool
	)
	if d.tlsConfig != nil && len(d.allow) == 0 {
		dial, ok = checkIPRedirect(target)
	} else {
		dial, ok = checkRedirect(d.allow, target)
	}
	switch {
	case !ok:
		d.logf("ignoring REDIRECT to %q: not in the allowed list; reconnecting to %s", target, d.home)
		return d.home, 0
	case redirects >= maxRedirects:
		d.logf("REDIRECT to %s after %d in a row: falling back to %s", dial, redirects, d.home)
		return d.home, 0
	}
	d.logf("following REDIRECT to %s", dial)
	return dial, redirects + 1 // exactly the address that was checked
}
