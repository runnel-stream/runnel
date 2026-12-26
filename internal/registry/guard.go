package registry

import (
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"syscall"
	"time"
)

// Image references and token realms are chosen by pipeline authors, and
// the operator fetches them from inside the cluster. Every connection
// therefore goes through a dialer that checks the address after DNS
// resolution and refuses the ones that reach the operator's own host or
// the cloud metadata service. Private ranges stay allowed: in-cluster
// registries live there.

// addrRefusedError is the dial guard's refusal; classify turns it into a
// permanent ErrNotFound.
type addrRefusedError struct{ addr netip.Addr }

func (e *addrRefusedError) Error() string {
	return fmt.Sprintf("address %s is not allowed", e.addr)
}

// IPv6 forms that embed an IPv4 address, and the cloud metadata addresses
// that are not link-local.
//
// metadataAddrs is best-effort defence in depth: providers add addresses
// and this list cannot be complete. Options.AllowHosts restricts which
// registries a reference may name; token realms and redirects are covered
// by this guard only.
var (
	nat64      = netip.MustParsePrefix("64:ff9b::/96")   // well-known NAT64: last 32 bits
	nat64Local = netip.MustParsePrefix("64:ff9b:1::/48") // local-use NAT64: last 32 bits
	compat     = netip.MustParsePrefix("::/96")          // IPv4-compatible: last 32 bits
	sixToFour  = netip.MustParsePrefix("2002::/16")      // 6to4: bits 16–48

	metadataAddrs = []netip.Addr{
		netip.MustParseAddr("fd00:ec2::254"),   // AWS, IPv6
		netip.MustParseAddr("100.100.100.200"), // Alibaba Cloud
		netip.MustParseAddr("fd20:ce::254"),    // GCP, IPv6
		netip.MustParseAddr("168.63.129.16"),   // Azure wire server
	}
)

// embeddedIPv4 returns the IPv4 address ip stands for: itself, or the one
// embedded in an IPv4-mapped, NAT64, IPv4-compatible or 6to4 address.
// :: and ::1 are left as themselves. The zone is dropped first: prefix
// checks and equality are false for zoned addresses.
//
// The NAT64 local-use prefix 64:ff9b:1::/48 is decoded with the /96
// layout only (IPv4 in the last 32 bits). RFC 6052 also allows /32 to /64
// layouts inside it, which put the IPv4 bits elsewhere; those are not
// decoded.
func embeddedIPv4(ip netip.Addr) netip.Addr {
	ip = ip.WithZone("").Unmap()
	if !ip.Is6() {
		return ip
	}
	b := ip.As16()
	switch {
	case nat64.Contains(ip), nat64Local.Contains(ip):
		return netip.AddrFrom4([4]byte{b[12], b[13], b[14], b[15]})
	case compat.Contains(ip) && !ip.IsUnspecified() && !ip.IsLoopback():
		return netip.AddrFrom4([4]byte{b[12], b[13], b[14], b[15]})
	case sixToFour.Contains(ip):
		return netip.AddrFrom4([4]byte{b[2], b[3], b[4], b[5]})
	}
	return ip
}

// checkAddr refuses loopback (unless allowLoopback), link-local (which
// covers 169.254.169.254 and fe80::/10), unspecified, 0.0.0.0/8, multicast
// and known cloud metadata addresses, also when the address is an IPv4
// address embedded in IPv6 (see embeddedIPv4). Private ranges are allowed.
func checkAddr(ip netip.Addr, allowLoopback bool) error {
	orig := ip
	ip = embeddedIPv4(ip)
	refused := ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() ||
		ip.IsInterfaceLocalMulticast() || ip.IsMulticast() || ip.IsUnspecified() ||
		(ip.Is4() && ip.As4()[0] == 0) ||
		slices.Contains(metadataAddrs, ip) ||
		(ip.IsLoopback() && !allowLoopback)
	if refused {
		return &addrRefusedError{addr: orig}
	}
	return nil
}

// guardedTransport returns the one transport the resolver uses. It
// deliberately ignores HTTP_PROXY/HTTPS_PROXY: a proxy would connect on
// the resolver's behalf, so the guard would see only the proxy's address.
func (r *resolver) guardedTransport() *http.Transport {
	dialer := &net.Dialer{
		Timeout:   30 * time.Second,
		KeepAlive: 30 * time.Second,
		Control: func(_, address string, _ syscall.RawConn) error {
			ap, err := netip.ParseAddrPort(address)
			if err != nil {
				return fmt.Errorf("address %q is not allowed", address)
			}
			if err := checkAddr(ap.Addr(), r.opts.AllowLoopback); err != nil {
				return err
			}
			if r.dialHook != nil {
				return r.dialHook(ap)
			}
			return nil
		},
	}
	return &http.Transport{
		Proxy:                 nil,
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   50,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		ResponseHeaderTimeout: r.headerTimeout,
	}
}

// HostAllowed reports whether registry host (possibly with port) matches
// allow; an empty allow list allows every host.
func HostAllowed(host string, allow []string) bool {
	if len(allow) == 0 {
		return true
	}
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	host = strings.ToLower(strings.Trim(host, "[]"))
	for _, a := range allow {
		a = strings.ToLower(a)
		if host == a || (strings.HasPrefix(a, ".") && strings.HasSuffix(host, a)) {
			return true
		}
	}
	return false
}
