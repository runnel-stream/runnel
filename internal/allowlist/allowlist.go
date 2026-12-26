// Package allowlist parses the allow list of the addresses a shim may
// follow a REDIRECT to (names.EnvRedirectAllow). It is apart from the shim,
// which builds for Linux and macOS only, so that the operator, which checks
// its --redirect-allow flag with it, builds on every platform.
package allowlist

import (
	"errors"
	"fmt"
	"net/netip"
	"strings"
)

// Parse parses a comma-separated allow list (as in
// names.EnvRedirectAllow) into normalised entries (Normalise).
func Parse(list string) ([]string, error) {
	var out []string
	for _, a := range strings.Split(list, ",") {
		if a = strings.TrimSpace(a); a != "" {
			out = append(out, a)
		}
	}
	return Normalise(out)
}

// Normalise lower-cases and checks each entry: a CIDR, an IP
// address (no zone), a host name, or a host suffix (a name with a leading
// dot). Ports, brackets, zones and malformed entries are rejected rather
// than never matching.
func Normalise(allow []string) ([]string, error) {
	var out []string
	for _, raw := range allow {
		a := strings.TrimSpace(raw)
		if a == "" {
			continue
		}
		if _, err := ParseEntry(a); err != nil {
			return nil, fmt.Errorf("redirect allow entry %q: %w", raw, err)
		}
		out = append(out, strings.ToLower(a)) // ASCII only, checked above
	}
	return out, nil
}

// Entry is one parsed allow-list entry; exactly one field is set.
type Entry struct {
	Prefix netip.Prefix // CIDR, unmapped
	Addr   netip.Addr   // exact IP, unmapped
	Suffix string       // ".example.com", lower case
	Name   string       // "coord-0", lower case
}

// ParseEntry parses one entry: a CIDR, an IP address (no zone), a host
// name, or a host suffix (a name with a leading dot).
func ParseEntry(a string) (Entry, error) {
	switch {
	case strings.ContainsAny(a, "[]"):
		return Entry{}, errors.New("brackets are not allowed; give a host, suffix or CIDR without a port")
	case strings.Contains(a, "%"):
		return Entry{}, errors.New("zones are not allowed")
	case strings.Contains(a, "/"):
		p, err := netip.ParsePrefix(a)
		if err != nil {
			return Entry{}, errors.New("invalid CIDR")
		}
		if p.Addr().Is4In6() {
			if p.Bits() < 96 {
				return Entry{}, errors.New("invalid CIDR: IPv4-mapped prefix shorter than /96")
			}
			p = netip.PrefixFrom(p.Addr().Unmap(), p.Bits()-96)
		}
		return Entry{Prefix: p.Masked()}, nil
	}
	if ip, err := netip.ParseAddr(a); err == nil {
		return Entry{Addr: ip.Unmap()}, nil
	}
	if strings.Contains(a, ":") {
		return Entry{}, errors.New("ports are not matched; give the host only")
	}
	if name, ok := strings.CutPrefix(a, "."); ok {
		if !ValidHostName(name) {
			return Entry{}, errors.New("not a valid .suffix")
		}
		return Entry{Suffix: strings.ToLower(a)}, nil
	}
	if !ValidHostName(a) {
		return Entry{}, errors.New("not a host name, .suffix, IP or CIDR")
	}
	return Entry{Name: strings.ToLower(a)}, nil
}

// ValidHostName reports whether h is a syntactically valid DNS host name:
// at most 253 bytes of dot-separated labels, each 1 to 63 ASCII letters,
// digits and hyphens, not starting or ending with a hyphen, the last not all
// digits (so no resolver takes it for an IPv4 address). It is the one
// validator for both allow-list entries and redirect targets.
func ValidHostName(h string) bool {
	if h == "" || len(h) > 253 {
		return false
	}
	labels := strings.Split(h, ".")
	for _, label := range labels {
		if label == "" || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for i := 0; i < len(label); i++ {
			c := label[i]
			if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-') {
				return false
			}
		}
	}
	last := labels[len(labels)-1]
	return strings.Trim(last, "0123456789") != ""
}
