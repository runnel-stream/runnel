// Package platformurl checks the address of a hosted platform, as `runnel
// install --platform` takes it and as the console reads it back from the
// Secret names.PlatformSecret: an https:// URL (http:// only for a loopback
// host) with no user info, query, fragment or path. The console puts the
// result into a Content-Security-Policy, so the host is checked character
// by character too.
package platformurl

import (
	"errors"
	"net"
	"net/url"
	"strings"
)

// The reasons Base refuses an address. They never quote it: it could carry
// user info. Each reads after the name of what was checked ("--platform
// must ...").
var (
	ErrScheme   = errors.New("must be an https:// URL (http:// only for a loopback host)")
	ErrUserInfo = errors.New("must not have user info")
	ErrQuery    = errors.New("must not have a query or a fragment")
	ErrPath     = errors.New("must not have a path: give the platform's address, such as https://app.runnel.stream")
	ErrHost     = errors.New("must have a host name or IP address, and only digits in a port")
)

// Base checks raw and returns it as scheme://host[:port].
func Base(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || u.Opaque != "" {
		return "", ErrScheme
	}
	h := u.Hostname()
	switch u.Scheme {
	case "https":
	case "http":
		if ip := net.ParseIP(h); h != "localhost" && (ip == nil || !ip.IsLoopback()) {
			return "", ErrScheme
		}
	default:
		return "", ErrScheme
	}
	if u.User != nil {
		return "", ErrUserInfo
	}
	if u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.Contains(raw, "#") {
		return "", ErrQuery
	}
	if u.Path != "" && u.Path != "/" {
		return "", ErrPath
	}
	if !validHost(h) || !digits(u.Port()) {
		return "", ErrHost
	}
	return u.Scheme + "://" + u.Host, nil
}

// validHost is an IP address or a DNS name: letters, digits, dots and
// hyphens.
func validHost(h string) bool {
	if h == "" {
		return false
	}
	if net.ParseIP(h) != nil {
		return true
	}
	for i := 0; i < len(h); i++ {
		c := h[i]
		if !('a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || '0' <= c && c <= '9' || c == '.' || c == '-') {
			return false
		}
	}
	return true
}

// digits is empty or only ASCII digits.
func digits(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
