package notify

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"
)

// A Notifier's URL is chosen by whoever writes its Secret, and the
// operator sends from inside the cluster. A Notifier must never be a way
// to make the operator call the cluster's own services or the cloud
// metadata service, so every connection goes through a dialer that checks
// the exact address the socket connects to, after DNS, for every address
// tried: a second DNS answer cannot move the connection elsewhere. No
// proxy is used (it would connect on our behalf, and the check would see
// only the proxy) and no redirect is followed (the target is chosen by
// the receiver). Unlike internal/registry's guard, private ranges are
// refused too: a webhook receiver is a public service.
//
// Nothing the receiver sends and no Go error text reaches a Result's
// message: it is the host and a fixed phrase, so neither the URL (a Slack
// URL's secret is its path) nor text chosen by the endpoint can end up in
// a status, an event or a log.

// MaxURLBytes caps a webhook URL.
const MaxURLBytes = 2048

const (
	maxMessageBytes        = 256      // Result.Message (and NotifierDelivery.message)
	maxResponseBodyBytes   = 4 << 10  // read of an answer's body, then dropped
	maxResponseHeaderBytes = 16 << 10 // an answer's headers
)

// URLError says why a URL is not acceptable. It never holds the URL.
type URLError struct{ Msg string }

func (e *URLError) Error() string   { return e.Msg }
func (e *URLError) Permanent() bool { return true }

// RefusedError is a connection refused because its address is not
// public. Host is the URL's host, filled in by Send; the dialer knows
// only the address. Addr is invalid when the dialer could not read the
// address it was given.
type RefusedError struct {
	Host string
	Addr netip.Addr
}

func (e *RefusedError) Error() string {
	what := "address is not acceptable"
	if e.Addr.IsValid() {
		what = fmt.Sprintf("address %s is not public", e.Addr)
	}
	if e.Host == "" {
		return what
	}
	return "host " + e.Host + ": " + what
}

func (e *RefusedError) Permanent() bool { return true }

// CheckURL trims raw and returns it parsed when it is acceptable: at most
// MaxURLBytes, https (http too with allowAny), a host, no user or
// password; any port. Errors are *URLError and never hold the URL.
func CheckURL(raw string, allowAny bool) (*url.URL, error) {
	raw = strings.TrimSpace(raw)
	switch {
	case raw == "":
		return nil, &URLError{"the URL is empty"}
	case len(raw) > MaxURLBytes:
		return nil, &URLError{fmt.Sprintf("the URL is longer than %d bytes", MaxURLBytes)}
	}
	u, err := url.Parse(raw)
	if err != nil { // url.Parse's error holds the URL: not passed on
		return nil, &URLError{"the URL cannot be parsed"}
	}
	switch u.Scheme { // url.Parse lower-cases the scheme
	case "https":
	case "http":
		if !allowAny {
			return nil, &URLError{"the URL is not https"}
		}
	default:
		return nil, &URLError{"the URL is not https"}
	}
	if u.User != nil {
		return nil, &URLError{"the URL may not hold a user or password"}
	}
	host := u.Hostname()
	if host == "" {
		return nil, &URLError{"the URL has no host"}
	}
	if !plainHost(host) {
		// Fixed text: the host may hold bidi marks or markup that would
		// reach a status, an event or a page.
		return nil, &URLError{"the URL's host is not a plain name or address"}
	}
	return u, nil
}

// plainHost: host is an address literal (its zone, if any, plain), or
// made only of ASCII letters, digits, '-' and '.' (an IDN host passes in
// its punycode xn-- form).
func plainHost(host string) bool {
	if ip, err := netip.ParseAddr(host); err == nil {
		host = ip.Zone() // an IPv6 zone is text too
	}
	for _, c := range []byte(host) {
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '-', c == '.':
		default:
			return false
		}
	}
	return true
}

// Forms of IPv6 that embed an IPv4 address at a fixed place. Local-use
// NAT64 (64:ff9b:1::/48) is not decoded: where its IPv4 bits sit depends
// on a prefix length we cannot know, so it is refused outright.
var (
	nat64     = netip.MustParsePrefix("64:ff9b::/96") // well-known NAT64: last 32 bits
	compat    = netip.MustParsePrefix("::/96")        // IPv4-compatible: last 32 bits
	sixToFour = netip.MustParsePrefix("2002::/16")    // 6to4: bits 16-48
	globalV6  = netip.MustParsePrefix("2000::/3")     // global unicast: nothing public lies outside
)

func prefixes(ss ...string) []netip.Prefix {
	ps := make([]netip.Prefix, len(ss))
	for i, s := range ss {
		ps[i] = netip.MustParsePrefix(s)
	}
	return ps
}

// refused are the ranges no webhook may reach.
var refused = prefixes(
	"0.0.0.0/8", "10.0.0.0/8", "100.64.0.0/10", "127.0.0.0/8",
	"169.254.0.0/16", // link-local: 169.254.169.254, the cloud metadata service
	"172.16.0.0/12", "192.0.0.0/24", "192.0.2.0/24", "192.168.0.0/16",
	"198.18.0.0/15", "198.51.100.0/24", "203.0.113.0/24",
	"224.0.0.0/4", "240.0.0.0/4", // multicast; reserved and 255.255.255.255
	"168.63.129.16/32",   // Azure wire server, in a public range
	"100.100.100.200/32", // Alibaba Cloud metadata, inside 100.64.0.0/10 already
	"::/128", "::1/128", "100::/64", "2001:db8::/32",
	"64:ff9b:1::/48", // local-use NAT64: see above
	"2001::/32",      // Teredo: tunnels to an IPv4 address it obfuscates
	"fc00::/7",       // unique-local: fd00:ec2::254 (AWS), fd20:ce::254 (GCP)
	"fe80::/10", "fec0::/10", "ff00::/8",
)

// embeddedIPv4 is the IPv4 address ip stands for: itself, or the one in
// an IPv4-mapped, well-known NAT64, IPv4-compatible or 6to4 address. ::
// and ::1 stay themselves. The zone is dropped first.
func embeddedIPv4(ip netip.Addr) netip.Addr {
	ip = ip.WithZone("").Unmap()
	if !ip.Is6() {
		return ip
	}
	b := ip.As16()
	switch {
	case nat64.Contains(ip):
		return netip.AddrFrom4([4]byte{b[12], b[13], b[14], b[15]})
	case compat.Contains(ip) && !ip.IsUnspecified() && !ip.IsLoopback():
		return netip.AddrFrom4([4]byte{b[12], b[13], b[14], b[15]})
	case sixToFour.Contains(ip):
		return netip.AddrFrom4([4]byte{b[2], b[3], b[4], b[5]})
	}
	return ip
}

// CheckAddr refuses ip unless it is a public unicast address outside
// extra: the refused ranges and extra, checked on ip itself and on the
// IPv4 address it embeds, and any IPv6 address outside global unicast
// 2000::/3. Each extra prefix is masked; an IPv4-mapped one
// (::ffff:a.b.c.d/n, n >= 96) counts as the IPv4 prefix it means, and a
// shorter one also covers the IPv4 addresses whose mapped form it holds;
// a plain IPv6 prefix never matches an IPv4 address; a zero Prefix is
// ignored.
func CheckAddr(ip netip.Addr, extra ...netip.Prefix) error {
	if !ip.IsValid() {
		return &RefusedError{Addr: ip}
	}
	plain := ip.WithZone("").Unmap()
	v4 := embeddedIPv4(ip)
	in := func(a netip.Addr) bool {
		has := func(p netip.Prefix) bool { return p.Contains(a) }
		if slices.ContainsFunc(refused, has) {
			return true
		}
		for _, p := range extra {
			if !p.IsValid() {
				continue
			}
			if p.Addr().Is4In6() && p.Bits() >= 96 {
				p = netip.PrefixFrom(p.Addr().Unmap(), p.Bits()-96)
			}
			// Only a mapped prefix shorter than /96 is matched against an
			// IPv4 address's mapped form: a plain IPv6 prefix (::/0)
			// refuses IPv6 addresses only.
			shortMapped := p.Addr().Is4In6()
			p = p.Masked()
			if p.Contains(a) || (shortMapped && a.Is4() && p.Contains(netip.AddrFrom16(a.As16()))) {
				return true
			}
		}
		return false
	}
	if in(plain) || in(v4) || (v4.Is6() && !globalV6.Contains(v4)) {
		return &RefusedError{Addr: ip}
	}
	return nil
}

// Options are a Client's rules.
type Options struct {
	// AllowAnyAddress lifts the address check and lets URLs be http. For
	// kind tests only: the cluster's own services and the cloud metadata
	// service become reachable. Redirects and proxies stay off. Refuse is
	// ignored.
	AllowAnyAddress bool
	// Refuse are more ranges no delivery may reach: the cluster's own
	// global ranges (IPv6 pods and Services, public IPv4 used privately).
	Refuse []netip.Prefix
}

// Client is the only way deliveries are sent. Its Options decide both
// what may be dialled and whether a URL may be http.
type Client struct {
	hc     *http.Client
	dialer *net.Dialer
	opts   Options
}

// hooks are the test-only parts of a client: nil means the system's.
type hooks struct {
	roots    *x509.CertPool                // trusted instead of the system pool
	resolver *net.Resolver                 // DNS
	dialHook func(ap netip.AddrPort) error // after a passed check, before the connect
}

// NewClient is the client of every delivery.
func NewClient(opts Options) *Client { return newClient(opts, hooks{}) }

func newClient(opts Options, hk hooks) *Client {
	opts.Refuse = slices.Clone(opts.Refuse) // CheckAddr unmaps and masks them
	d := &net.Dialer{Timeout: TryTimeout, KeepAlive: 30 * time.Second, Resolver: hk.resolver}
	if !opts.AllowAnyAddress {
		d.Control = func(_, address string, _ syscall.RawConn) error {
			ap, err := netip.ParseAddrPort(address)
			if err != nil {
				return &RefusedError{}
			}
			if err := CheckAddr(ap.Addr(), opts.Refuse...); err != nil {
				return err
			}
			if hk.dialHook != nil {
				return hk.dialHook(ap)
			}
			return nil
		}
	}
	tr := &http.Transport{
		Proxy:                  nil, // never HTTP(S)_PROXY: see the package comment
		DialContext:            d.DialContext,
		TLSClientConfig:        &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: hk.roots},
		ForceAttemptHTTP2:      true,
		MaxIdleConns:           16,
		IdleConnTimeout:        90 * time.Second,
		TLSHandshakeTimeout:    TryTimeout,
		ResponseHeaderTimeout:  TryTimeout,
		MaxResponseHeaderBytes: maxResponseHeaderBytes,
	}
	hc := &http.Client{
		Transport: tr,
		Timeout:   TryTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	return &Client{hc: hc, dialer: d, opts: opts}
}

// Result is the outcome of one try. Message is the host and the status
// or a fixed phrase, at most 256 bytes; it never holds the URL or text
// chosen by the receiver.
type Result struct {
	Outcome    Outcome
	HTTPStatus int
	Message    string
}

// Send makes one try: POST body with h to raw.
func (c *Client) Send(ctx context.Context, raw string, h http.Header, body []byte) Result {
	u, err := CheckURL(raw, c.opts.AllowAnyAddress)
	if err != nil {
		return Result{Outcome: GiveUp, Message: capMessage(err.Error())}
	}
	host := u.Hostname()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), bytes.NewReader(body))
	if err != nil {
		return Result{Outcome: GiveUp, Message: capMessage(host + ": the request cannot be made")}
	}
	if h != nil {
		req.Header = h.Clone()
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		var re *RefusedError
		if errors.As(err, &re) {
			msg := (&RefusedError{Host: host, Addr: re.Addr}).Error()
			return Result{Outcome: GiveUp, Message: capMessage(msg)}
		}
		return Result{Outcome: Classify(0, err), Message: capMessage(host + ": " + errPhrase(err, c.hc.Timeout))}
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxResponseBodyBytes))
	_ = resp.Body.Close()
	st := resp.StatusCode
	msg := fmt.Sprintf("%s answered %d", host, st)
	if st >= 300 && st < 400 {
		msg = fmt.Sprintf("%s: redirect not followed (%d)", host, st)
	}
	return Result{Outcome: Classify(st, nil), HTTPStatus: st, Message: capMessage(msg)}
}

// errPhrase is the fixed phrase for a failed request, picked by the
// error's class; never the error's own text. Error text is only matched,
// last, for the classes net/http does not type.
func errPhrase(err error, timeout time.Duration) string {
	var (
		dns      *net.DNSError
		unknown  x509.UnknownAuthorityError
		invalid  x509.CertificateInvalidError
		hostname x509.HostnameError
		roots    x509.SystemRootsError
		record   tls.RecordHeaderError
		alert    tls.AlertError
		ue       *url.Error
	)
	switch {
	case errors.Is(err, context.Canceled):
		return "cancelled"
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &ue) && ue.Timeout():
		if timeout > 0 {
			return "timed out after " + timeout.String()
		}
		return "timed out"
	case errors.As(err, &dns):
		if dns.IsNotFound {
			return "DNS: no such host"
		}
		return "DNS lookup failed"
	case errors.Is(err, syscall.ECONNREFUSED):
		return "connection refused"
	case errors.Is(err, syscall.ECONNRESET), errors.Is(err, syscall.EPIPE),
		errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return "connection reset"
	case errors.As(err, &hostname):
		return "TLS: certificate is not valid for this host"
	case errors.As(err, &unknown), errors.As(err, &invalid), errors.As(err, &roots):
		return "TLS: certificate not trusted"
	case errors.As(err, &record), errors.As(err, &alert):
		return "TLS handshake failed"
	}
	text := err.Error()
	for _, s := range []string{"malformed HTTP", "transport connection broken", "response headers exceeded",
		"server gave HTTP response", "http2:", "unexpected EOF"} {
		if strings.Contains(text, s) {
			return "bad response from the server"
		}
	}
	if strings.Contains(text, "tls:") {
		return "TLS handshake failed"
	}
	return "request failed"
}

// capMessage cuts s to at most maxMessageBytes of valid UTF-8.
func capMessage(s string) string {
	s = strings.ToValidUTF8(s, string(utf8.RuneError))
	if len(s) <= maxMessageBytes {
		return s
	}
	i := maxMessageBytes
	for i > 0 && !utf8.RuneStart(s[i]) {
		i--
	}
	return s[:i]
}
