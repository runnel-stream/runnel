package notify

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCheckAddr(t *testing.T) {
	refused := []string{
		"127.0.0.1", "10.1.2.3", "172.16.0.1", "192.168.1.1", "100.64.0.1",
		"169.254.169.254", "0.0.0.0", "224.0.0.1", "255.255.255.255",
		"168.63.129.16", "100.100.100.200",
		"::", "::1", "fe80::1%eth0", "fe80::1", "fd00:ec2::254", "fd20:ce::254", "fd00::1", "ff02::1",
		"::ffff:127.0.0.1", "::ffff:169.254.169.254", "::ffff:10.0.0.1",
		"64:ff9b::a9fe:a9fe", "2002:a9fe:a9fe::1", "::a00:1",
		// Local-use NAT64 is refused outright, even when the last 32 bits
		// would decode to a public address.
		"64:ff9b:1::a9fe:a9fe", "64:ff9b:1::808:808", "64:ff9b:1:808:808::",
		"192.0.2.1", "198.18.0.1", "198.51.100.1", "203.0.113.1", "240.0.0.1", "192.0.0.8",
		"100::1", "2001:db8::1", "fec0::1", "2001::1",
	}
	for _, s := range refused {
		t.Run("refused "+s, func(t *testing.T) {
			err := CheckAddr(netip.MustParseAddr(s))
			var re *RefusedError
			if !errors.As(err, &re) {
				t.Fatalf("CheckAddr(%s) = %v, want a *RefusedError", s, err)
			}
			if !re.Permanent() || Classify(0, err) != GiveUp {
				t.Errorf("CheckAddr(%s) refusal is not permanent", s)
			}
		})
	}
	for _, s := range []string{"1.1.1.1", "8.8.8.8", "2606:4700:4700::1111", "2002:808:808::1", "64:ff9b::808:808"} {
		t.Run("allowed "+s, func(t *testing.T) {
			if err := CheckAddr(netip.MustParseAddr(s)); err != nil {
				t.Errorf("CheckAddr(%s) = %v", s, err)
			}
		})
	}
	if CheckAddr(netip.Addr{}) == nil {
		t.Error("the zero Addr is allowed")
	}
}

// Extra prefixes (the cluster's own global ranges) are refused, also as
// IPv4 embedded in IPv6; addresses outside them pass.
func TestCheckAddrExtra(t *testing.T) {
	extra := []netip.Prefix{netip.MustParsePrefix("93.184.216.0/24"), netip.MustParsePrefix("2600:1900:4000::/44")}
	for _, s := range []string{"93.184.216.34", "::ffff:93.184.216.34", "64:ff9b::5db8:d822", "2002:5db8:d822::1", "2600:1900:4001::5"} {
		if err := CheckAddr(netip.MustParseAddr(s), extra...); err == nil {
			t.Errorf("CheckAddr(%s, extra) allowed", s)
		}
	}
	for _, s := range []string{"93.184.217.1", "2600:1900:4010::5", "1.1.1.1"} {
		if err := CheckAddr(netip.MustParseAddr(s), extra...); err != nil {
			t.Errorf("CheckAddr(%s, extra) = %v", s, err)
		}
	}
}

func TestRefusedErrorText(t *testing.T) {
	a := netip.MustParseAddr("10.0.0.1")
	for _, c := range []struct {
		e    *RefusedError
		want string
	}{
		{&RefusedError{Host: "h.example.com", Addr: a}, "host h.example.com: address 10.0.0.1 is not public"},
		{&RefusedError{Addr: a}, "address 10.0.0.1 is not public"},
		{&RefusedError{Host: "h.example.com"}, "host h.example.com: address is not acceptable"},
		{&RefusedError{}, "address is not acceptable"},
	} {
		if got := c.e.Error(); got != c.want {
			t.Errorf("Error() = %q, want %q", got, c.want)
		}
	}
}

func TestCheckURL(t *testing.T) {
	for _, raw := range []string{"https://hooks.example.com/T/B/x", " https://h.example.com/x\n", "HTTPS://h.example.com:8443/x"} {
		if _, err := CheckURL(raw, false); err != nil {
			t.Errorf("CheckURL(%q) = %v", raw, err)
		}
	}
	u, _ := CheckURL(" https://h.example.com/x\n", false)
	if u == nil || u.Host != "h.example.com" || u.Path != "/x" {
		t.Errorf("trimmed URL %v", u)
	}
	for _, c := range []struct{ raw, msg string }{
		{"http://h.example.com/x", "the URL is not https"},
		{"ftp://h.example.com/x", "the URL is not https"},
		{"https:///x", "the URL has no host"},
		{"https://u:p@h.example.com/x", "the URL may not hold a user or password"},
		{"https://u@h.example.com/x", "the URL may not hold a user or password"},
		{"https://h.example.com/" + strings.Repeat("x", MaxURLBytes-len("https://h.example.com/")+1), "the URL is longer than 2048 bytes"},
		{"", "the URL is empty"},
		{"  \n", "the URL is empty"},
		{"https://h.example.com/x\x7f%zz", "the URL cannot be parsed"},
	} {
		_, err := CheckURL(c.raw, false)
		var ue *URLError
		if !errors.As(err, &ue) {
			t.Errorf("CheckURL(%.40q) = %v, want a *URLError", c.raw, err)
			continue
		}
		if ue.Msg != c.msg || err.Error() != c.msg {
			t.Errorf("CheckURL(%.40q) = %q, want %q", c.raw, ue.Msg, c.msg)
		}
		if strings.Contains(err.Error(), "/x") || strings.Contains(err.Error(), "example") {
			t.Errorf("message holds the URL: %q", err.Error())
		}
		if !ue.Permanent() || Classify(0, err) != GiveUp {
			t.Errorf("URLError is not permanent")
		}
	}
	if _, err := CheckURL("http://hooksink.ns.svc:8080/x", true); err != nil {
		t.Errorf("allowAny refused plain http: %v", err)
	}
	if _, err := CheckURL("https://u:p@h.example.com/x", true); err == nil {
		t.Error("allowAny lets a user and password through")
	}
}

// trusting returns a pool trusting srv's certificate.
func trusting(srv *httptest.Server) *x509.CertPool {
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	return roots
}

// tlsServer starts a TLS test server and returns a client trusting it.
// The test server is on loopback, so only an AllowAnyAddress client
// reaches it.
func tlsServer(t *testing.T, opts Options, h http.HandlerFunc) (*httptest.Server, *Client) {
	t.Helper()
	srv := httptest.NewTLSServer(h)
	t.Cleanup(srv.Close)
	return srv, newClient(opts, hooks{roots: trusting(srv)})
}

var anyAddr = Options{AllowAnyAddress: true}

func port(t *testing.T, srv *httptest.Server) string {
	t.Helper()
	u, _ := url.Parse(srv.URL)
	return u.Port()
}

func TestDialRefusesResolvedLoopback(t *testing.T) {
	var hits atomic.Int32
	srv, c := tlsServer(t, Options{}, func(w http.ResponseWriter, r *http.Request) { hits.Add(1) })

	// A name: refused once resolved, at dial time.
	res := c.Send(context.Background(), "https://localhost:"+port(t, srv)+"/secret-path", Headers(EventTest, "d", nil, nil), []byte("{}"))
	if res.Outcome != GiveUp {
		t.Errorf("outcome %v, want GiveUp (%s)", res.Outcome, res.Message)
	}
	if res.Message != "host localhost: address 127.0.0.1 is not public" && res.Message != "host localhost: address ::1 is not public" {
		t.Errorf("message %q", res.Message)
	}

	// Literal addresses, plain and IPv4-mapped.
	for _, h := range []string{"127.0.0.1", "[::ffff:127.0.0.1]", "[::1]"} {
		res := c.Send(context.Background(), "https://"+h+":"+port(t, srv)+"/secret-path", nil, nil)
		if res.Outcome != GiveUp || !strings.HasSuffix(res.Message, "is not public") {
			t.Errorf("%s: %v %q", h, res.Outcome, res.Message)
		}
	}
	if n := hits.Load(); n != 0 {
		t.Errorf("handler reached %d times", n)
	}
}

// fakeDNS is an in-process resolver (no network): every A question is
// answered with rcode and the IPv4 addresses ips, every other question
// with rcode and no answer.
func fakeDNS(rcode byte, ips ...[4]byte) *net.Resolver {
	return &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, network, address string) (net.Conn, error) {
		client, server := net.Pipe()
		go func() {
			defer server.Close()
			for {
				var n [2]byte
				if _, err := io.ReadFull(server, n[:]); err != nil {
					return
				}
				q := make([]byte, int(n[0])<<8|int(n[1]))
				if _, err := io.ReadFull(server, q); err != nil || len(q) < 12 {
					return
				}
				i := 12
				for i < len(q) && q[i] != 0 {
					i += int(q[i]) + 1
				}
				i += 5 // root label, qtype, qclass
				if i > len(q) {
					return
				}
				qtype := int(q[i-4])<<8 | int(q[i-3])
				resp := append([]byte{q[0], q[1], 0x81, 0x80 | rcode, 0, 1, 0, 0, 0, 0, 0, 0}, q[12:i]...)
				if qtype == 1 && rcode == 0 {
					resp[7] = byte(len(ips))
					for _, ip := range ips {
						resp = append(resp, 0xc0, 0x0c, 0, 1, 0, 1, 0, 0, 0, 60, 0, 4, ip[0], ip[1], ip[2], ip[3])
					}
				}
				out := append([]byte{byte(len(resp) >> 8), byte(len(resp))}, resp...)
				if _, err := server.Write(out); err != nil {
					return
				}
			}
		}()
		return client, nil
	}}
}

// TestDialRefusesResolvedName: a public-looking name that DNS answers
// with a loopback address is refused when the socket would connect, and
// the server is never reached. With the check lifted the same resolver
// reaches the server, so the refusal is the guard's and not a DNS failure.
func TestDialRefusesResolvedName(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hits.Add(1); w.WriteHeader(204) }))
	t.Cleanup(srv.Close)
	raw := "https://example.com:" + port(t, srv) + "/secret-path"
	loop := fakeDNS(0, [4]byte{127, 0, 0, 1})

	res := newClient(Options{}, hooks{roots: trusting(srv), resolver: loop}).Send(context.Background(), raw, nil, nil)
	if res.Outcome != GiveUp || res.Message != "host example.com: address 127.0.0.1 is not public" {
		t.Errorf("guarded: %v %q", res.Outcome, res.Message)
	}
	if hits.Load() != 0 {
		t.Fatalf("server reached through a name resolving to loopback")
	}
	res = newClient(anyAddr, hooks{roots: trusting(srv), resolver: loop}).Send(context.Background(), raw, nil, nil)
	if res.Outcome != Delivered || hits.Load() != 1 {
		t.Errorf("lifted: %v %q (the fake resolver is not in use?)", res.Outcome, res.Message)
	}
}

// recordDials is a dial hook that records each address that passed the
// check and stops the connect, so no packet leaves the machine.
type recordDials struct {
	mu    sync.Mutex
	addrs []netip.Addr
}

func (r *recordDials) hook(ap netip.AddrPort) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.addrs = append(r.addrs, ap.Addr())
	return errors.New("test: connect stopped")
}

// A DNS answer with a private and a public address never connects to the
// private one: each address is checked where it is dialled.
func TestMixedAnswerNeverDialsPrivate(t *testing.T) {
	rec := &recordDials{}
	c := newClient(Options{}, hooks{resolver: fakeDNS(0, [4]byte{10, 0, 0, 1}, [4]byte{93, 184, 216, 34}), dialHook: rec.hook})
	c.Send(context.Background(), "https://hooks.example.com/secret-path", nil, nil)
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if len(rec.addrs) == 0 {
		t.Fatal("no address reached the dial hook")
	}
	for _, a := range rec.addrs {
		if a != netip.MustParseAddr("93.184.216.34") {
			t.Errorf("dialled %s", a)
		}
	}
}

// Options.Refuse is checked at dial time, for names resolved by DNS; with
// AllowAnyAddress it is ignored.
func TestExtraRefusedAtDial(t *testing.T) {
	refuse := []netip.Prefix{netip.MustParsePrefix("93.184.216.0/24")}
	dns := fakeDNS(0, [4]byte{93, 184, 216, 34})
	rec := &recordDials{}
	res := newClient(Options{Refuse: refuse}, hooks{resolver: dns, dialHook: rec.hook}).Send(context.Background(), "https://hooks.example.com/secret-path", nil, nil)
	if res.Outcome != GiveUp || res.Message != "host hooks.example.com: address 93.184.216.34 is not public" {
		t.Errorf("extra prefix: %v %q", res.Outcome, res.Message)
	}
	if len(rec.addrs) != 0 {
		t.Errorf("dialled %v", rec.addrs)
	}
	rec2 := &recordDials{}
	newClient(Options{Refuse: refuse}, hooks{resolver: fakeDNS(0, [4]byte{93, 184, 217, 1}), dialHook: rec2.hook}).Send(context.Background(), "https://hooks.example.com/x", nil, nil)
	if len(rec2.addrs) == 0 {
		t.Error("an address outside the extra prefix was refused")
	}
	if c := newClient(Options{AllowAnyAddress: true, Refuse: refuse}, hooks{}); c.dialer.Control != nil {
		t.Error("AllowAnyAddress still checks addresses")
	}
}

func TestControlRefusesUnparsableAddress(t *testing.T) {
	d := newClient(Options{}, hooks{}).dialer
	var re *RefusedError
	if err := d.Control("tcp", "not-an-address", nil); !errors.As(err, &re) || re.Addr.IsValid() {
		t.Errorf("Control = %v", err)
	}
	if err := d.Control("tcp4", "93.184.216.34:443", nil); err != nil {
		t.Errorf("Control(public) = %v", err)
	}
	// An IPv4-mapped extra prefix is kept as the IPv4 prefix it means.
	mapped := newClient(Options{Refuse: []netip.Prefix{netip.MustParsePrefix("::ffff:93.184.216.0/120")}}, hooks{}).dialer
	if err := mapped.Control("tcp4", "93.184.216.34:443", nil); !errors.As(err, &re) {
		t.Errorf("Control(mapped extra) = %v", err)
	}
}

func TestRedirectNotFollowed(t *testing.T) {
	for _, status := range []int{301, 302, 303, 307, 308} {
		var hits, followed atomic.Int32
		var srv *httptest.Server
		srv, c := tlsServer(t, anyAddr, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/followed" {
				followed.Add(1)
				return
			}
			hits.Add(1)
			w.Header().Set("Location", srv.URL+"/followed")
			if status == 302 {
				w.Header().Set("Location", "http://169.254.169.254/")
			}
			w.WriteHeader(status)
		})
		res := c.Send(context.Background(), srv.URL+"/secret-path", nil, []byte("{}"))
		if res.Outcome != GiveUp || res.HTTPStatus != status {
			t.Errorf("%d: outcome %v status %d", status, res.Outcome, res.HTTPStatus)
		}
		if res.Message != "127.0.0.1: redirect not followed ("+strconv.Itoa(status)+")" {
			t.Errorf("%d: message %q", status, res.Message)
		}
		if hits.Load() != 1 || followed.Load() != 0 {
			t.Errorf("%d: hits %d, followed %d", status, hits.Load(), followed.Load())
		}
	}
	// The production client refuses to follow, whatever the target.
	req, _ := http.NewRequest("GET", "https://example.com/", nil)
	if err := NewClient(Options{}).hc.CheckRedirect(req, nil); !errors.Is(err, http.ErrUseLastResponse) {
		t.Errorf("CheckRedirect = %v", err)
	}
}

func TestNoProxyFromEnvironment(t *testing.T) {
	for _, k := range []string{"HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy", "ALL_PROXY"} {
		t.Setenv(k, "http://127.0.0.1:1")
	}
	t.Setenv("NO_PROXY", "")
	for _, o := range []Options{{}, anyAddr} {
		c := NewClient(o)
		tr, ok := c.hc.Transport.(*http.Transport)
		if !ok || tr.Proxy != nil {
			t.Fatalf("%+v: transport %T with a proxy", o, c.hc.Transport)
		}
		if tr.TLSClientConfig == nil || tr.TLSClientConfig.MinVersion < tls.VersionTLS12 {
			t.Errorf("%+v: TLS below 1.2", o)
		}
		if tr.MaxResponseHeaderBytes != 16<<10 {
			t.Errorf("%+v: MaxResponseHeaderBytes %d", o, tr.MaxResponseHeaderBytes)
		}
		if c.hc.Timeout != TryTimeout {
			t.Errorf("%+v: timeout %v", o, c.hc.Timeout)
		}
	}
	var hits atomic.Int32
	srv, c := tlsServer(t, anyAddr, func(w http.ResponseWriter, r *http.Request) { hits.Add(1); w.WriteHeader(204) })
	if res := c.Send(context.Background(), srv.URL+"/x", nil, nil); res.Outcome != Delivered || hits.Load() != 1 {
		t.Errorf("send through the environment's proxy? %v %q", res.Outcome, res.Message)
	}
}

// http is refused by a guarded client, and allowed only by an
// AllowAnyAddress one: the client alone decides.
func TestHTTPOnlyWhenAllowAny(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hits.Add(1); w.WriteHeader(204) }))
	t.Cleanup(srv.Close)
	if res := NewClient(Options{}).Send(context.Background(), srv.URL+"/x", nil, nil); res.Outcome != GiveUp || res.Message != "the URL is not https" {
		t.Errorf("guarded http: %+v", res)
	}
	if res := NewClient(anyAddr).Send(context.Background(), srv.URL+"/x", nil, nil); res.Outcome != Delivered {
		t.Errorf("allowAny http: %+v", res)
	}
	if hits.Load() != 1 {
		t.Errorf("hits %d", hits.Load())
	}
}

func TestSendOutcomes(t *testing.T) {
	var gotBody []byte
	var gotHeader http.Header
	status := 204
	srv, c := tlsServer(t, anyAddr, func(w http.ResponseWriter, r *http.Request) {
		gotBody, _ = io.ReadAll(r.Body)
		gotHeader = r.Header.Clone()
		w.WriteHeader(status)
	})
	body := []byte(`{"version":1}`)
	h := Headers(EventFailed, DeliveryID("u1", "n1"), []byte("k"), body)

	res := c.Send(context.Background(), srv.URL+"/secret-path", h, body)
	if res.Outcome != Delivered || res.HTTPStatus != 204 || res.Message != "127.0.0.1 answered 204" {
		t.Errorf("204: %+v", res)
	}
	if string(gotBody) != string(body) {
		t.Errorf("body %q", gotBody)
	}
	for _, k := range []string{"X-Runnel-Event", "X-Runnel-Delivery", "X-Runnel-Signature", "Content-Type", "User-Agent"} {
		if gotHeader.Get(k) != h.Get(k) {
			t.Errorf("header %s = %q, want %q", k, gotHeader.Get(k), h.Get(k))
		}
	}
	status = 503
	if res := c.Send(context.Background(), srv.URL+"/x", h, body); res.Outcome != Retry || res.HTTPStatus != 503 || res.Message != "127.0.0.1 answered 503" {
		t.Errorf("503: %+v", res)
	}
	status = 400
	if res := c.Send(context.Background(), srv.URL+"/x", h, body); res.Outcome != GiveUp || res.HTTPStatus != 400 {
		t.Errorf("400: %+v", res)
	}

	slow, sc := slowServer(t)
	res = sc.Send(context.Background(), slow.URL+"/secret-path", h, body)
	if res.Outcome != Retry || res.Message != "127.0.0.1: timed out after 200ms" {
		t.Errorf("timeout: %+v", res)
	}
}

func slowServer(t *testing.T) (*httptest.Server, *Client) {
	t.Helper()
	release := make(chan struct{})
	srv, c := tlsServer(t, anyAddr, func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-time.After(5 * time.Second):
		}
	})
	t.Cleanup(func() { close(release) }) // runs before srv.Close
	c.hc.Timeout = 200 * time.Millisecond
	return srv, c
}

// The response body is read up to 4 KiB, never further.
func TestResponseBodyCapped(t *testing.T) {
	// The client reads 4 KiB and closes. The handler's writes fail only once
	// the socket buffers of both ends are full, and on Linux those take
	// several MiB (a shared CI runner took 4.07), so the body is far larger
	// than any buffer and the bound is the whole of it.
	const total = 64 << 20
	var served atomic.Int64
	done := make(chan struct{})
	srv, c := tlsServer(t, anyAddr, func(w http.ResponseWriter, r *http.Request) {
		defer close(done)
		w.WriteHeader(200)
		chunk := bytes.Repeat([]byte("a"), 32<<10)
		for i := 0; i < total/len(chunk); i++ {
			n, err := w.Write(chunk)
			served.Add(int64(n))
			if err != nil {
				return
			}
			w.(http.Flusher).Flush()
		}
	})
	if res := c.Send(context.Background(), srv.URL+"/x", nil, nil); res.Outcome != Delivered {
		t.Fatalf("%+v", res)
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("handler still writing")
	}
	if n := served.Load(); n >= total {
		t.Errorf("served %d bytes: the body was read past the cap", n)
	}
}

// rawTLSServer answers every request with the bytes raw, over TLS.
func rawTLSServer(t *testing.T, raw string) (*httptest.Server, *Client) {
	return tlsServer(t, anyAddr, func(w http.ResponseWriter, r *http.Request) {
		conn, buf, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		_, _ = buf.WriteString(raw)
		_ = buf.Flush()
	})
}

// A hostile status line once made the message scrubber index one string
// with offsets from its lower-cased copy (U+023A grows when lower-cased)
// and panic. Now no text of the answer reaches the message.
func TestHostileStatusLine(t *testing.T) {
	srv, c := rawTLSServer(t, "HTTP/1.1 "+strings.Repeat("Ⱥ", 60)+" https://x\r\n\r\n")
	res := c.Send(context.Background(), srv.URL+"/secret-path", nil, nil)
	if res.Message != "127.0.0.1: bad response from the server" || res.Outcome != Retry {
		t.Errorf("%v %q", res.Outcome, res.Message)
	}
}

// selfSigned makes a certificate whose names hold a marker.
func selfSigned(t *testing.T, cn string, dns ...string) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: cn, Organization: []string{"marker-org"}},
		DNSNames:     dns,
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IsCA:         true, BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

// Every failure gets a fixed phrase after the host: nothing the endpoint
// chose (status line, certificate names, DNS) and no Go error text.
func TestFixedFailureMessages(t *testing.T) {
	const marker = "marker"
	ctx := context.Background()

	cert := selfSigned(t, "marker-cn.example", "marker-san.example")
	certSrv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	certSrv.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	certSrv.StartTLS()
	t.Cleanup(certSrv.Close)
	leaf, _ := x509.ParseCertificate(cert.Certificate[0])
	markerRoots := x509.NewCertPool()
	markerRoots.AddCert(leaf)

	reset := resetServer(t)
	garbage := garbageServer(t)
	closed := closedPort(t)

	plain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	t.Cleanup(plain.Close)
	plainAsTLS := "https://" + strings.TrimPrefix(plain.URL, "http://")

	bigHeader, bhc := tlsServer(t, anyAddr, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Big", strings.Repeat(marker, 8<<10))
		w.WriteHeader(204)
	})

	for _, c := range []struct {
		name string
		send func() Result
		want string
		// alt is a second message that is also right: which fault of a
		// certificate with two is named first depends on the platform's verifier.
		alt string
	}{
		{"malformed status line", func() Result {
			srv, c := rawTLSServer(t, "HTTP/1.1 "+marker+"-https://x/secret-path\r\n\r\n")
			return c.Send(ctx, srv.URL+"/secret-path", nil, nil)
		}, "127.0.0.1: bad response from the server", ""},
		{"garbage answer", func() Result {
			srv, c := rawTLSServer(t, marker+" not http at all\r\n\r\n")
			return c.Send(ctx, srv.URL+"/secret-path", nil, nil)
		}, "127.0.0.1: bad response from the server", ""},
		{"headers too large", func() Result {
			return bhc.Send(ctx, bigHeader.URL+"/secret-path", nil, nil)
		}, "127.0.0.1: bad response from the server", ""},
		{"plain http answer to https", func() Result {
			return newClient(anyAddr, hooks{}).Send(ctx, plainAsTLS+"/secret-path", nil, nil)
		}, "127.0.0.1: bad response from the server", ""},
		{"not TLS at all", func() Result {
			return newClient(anyAddr, hooks{}).Send(ctx, "https://"+garbage+"/secret-path", nil, nil)
		}, "127.0.0.1: TLS handshake failed", ""},
		{"untrusted certificate", func() Result {
			return newClient(anyAddr, hooks{}).Send(ctx, certSrv.URL+"/secret-path", nil, nil)
		}, "127.0.0.1: TLS: certificate not trusted", "127.0.0.1: TLS: certificate is not valid for this host"},
		{"certificate for another host", func() Result {
			return newClient(anyAddr, hooks{roots: markerRoots}).Send(ctx, certSrv.URL+"/secret-path", nil, nil)
		}, "127.0.0.1: TLS: certificate is not valid for this host", ""},
		{"no such host", func() Result {
			return newClient(Options{}, hooks{resolver: fakeDNS(3)}).Send(ctx, "https://hooks.example.com/secret-path", nil, nil)
		}, "hooks.example.com: DNS: no such host", ""},
		{"DNS server failure", func() Result {
			return newClient(Options{}, hooks{resolver: fakeDNS(2)}).Send(ctx, "https://hooks.example.com/secret-path", nil, nil)
		}, "hooks.example.com: DNS lookup failed", ""},
		{"connection reset", func() Result {
			return newClient(anyAddr, hooks{}).Send(ctx, "https://"+reset+"/secret-path", nil, nil)
		}, "127.0.0.1: connection reset", ""},
		{"connection refused", func() Result {
			return newClient(anyAddr, hooks{}).Send(ctx, "https://"+closed+"/secret-path", nil, nil)
		}, "127.0.0.1: connection refused", ""},
		{"cancelled", func() Result {
			cctx, cancel := context.WithCancel(ctx)
			cancel()
			return newClient(anyAddr, hooks{}).Send(cctx, "https://"+closed+"/secret-path", nil, nil)
		}, "127.0.0.1: cancelled", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			res := c.send()
			if res.Message != c.want && (c.alt == "" || res.Message != c.alt) {
				t.Errorf("message %q, want %q", res.Message, c.want)
			}
			if res.Outcome == Delivered {
				t.Error("delivered")
			}
			for _, bad := range []string{marker, "secret", "https://", ":53"} {
				if strings.Contains(res.Message, bad) {
					t.Errorf("message %q holds %q", res.Message, bad)
				}
			}
		})
	}
}

// errPhrase falls back to "request failed" for an error of no known
// class, and never uses the error's text.
func TestUnknownErrorPhrase(t *testing.T) {
	err := &url.Error{Op: "Post", URL: "https://h.example.com/secret-path", Err: errors.New("marker weird")}
	if got := errPhrase(err, 0); got != "request failed" {
		t.Errorf("errPhrase = %q", got)
	}
}

// resetServer accepts TCP connections and resets them at once.
func resetServer(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			// Wait for the ClientHello, then reset.
			buf := make([]byte, 1)
			_, _ = c.Read(buf)
			_ = c.(*net.TCPConn).SetLinger(0)
			_ = c.Close()
		}
	}()
	return l.Addr().String()
}

// garbageServer answers every connection with bytes that are neither TLS
// nor HTTP.
func garbageServer(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			_, _ = c.Write([]byte("\x00\x01marker garbage marker garbage\r\n"))
			time.Sleep(50 * time.Millisecond)
			_ = c.Close()
		}
	}()
	return l.Addr().String()
}

// closedPort is an address nothing listens on.
func closedPort(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	a := l.Addr().String()
	l.Close()
	return a
}

func TestErrorsNeverCarryTheURL(t *testing.T) {
	const tail = "/secret-path?token=secret-query#secret-frag"
	status := 500
	srv, c := tlsServer(t, anyAddr, func(w http.ResponseWriter, r *http.Request) {
		if status == 302 {
			w.Header().Set("Location", "https://other.example.com/secret-path")
		}
		w.WriteHeader(status)
	})
	slow, sc := slowServer(t)
	guarded := newClient(Options{}, hooks{roots: trusting(srv)})
	closed := closedPort(t)

	cases := map[string]func() Result{
		"500":     func() Result { status = 500; return c.Send(context.Background(), srv.URL+tail, nil, nil) },
		"400":     func() Result { status = 400; return c.Send(context.Background(), srv.URL+tail, nil, nil) },
		"302":     func() Result { status = 302; return c.Send(context.Background(), srv.URL+tail, nil, nil) },
		"timeout": func() Result { return sc.Send(context.Background(), slow.URL+tail, nil, nil) },
		"refused address": func() Result {
			return guarded.Send(context.Background(), "https://localhost:"+port(t, srv)+tail, nil, nil)
		},
		"untrusted certificate": func() Result { return newClient(anyAddr, hooks{}).Send(context.Background(), srv.URL+tail, nil, nil) },
		"connection refused": func() Result {
			return newClient(anyAddr, hooks{}).Send(context.Background(), "https://"+closed+tail, nil, nil)
		},
		"cancelled": func() Result {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			return c.Send(ctx, srv.URL+tail, nil, nil)
		},
		"not https": func() Result { return guarded.Send(context.Background(), "http://h.example.com"+tail, nil, nil) },
		"user": func() Result {
			return c.Send(context.Background(), "https://u:secret-pass@h.example.com"+tail, nil, nil)
		},
		"unparsable": func() Result { return c.Send(context.Background(), "https://h.example.com"+tail+"%zz\x7f", nil, nil) },
	}
	for name, f := range cases {
		res := f()
		t.Logf("%s: %v %q", name, res.Outcome, res.Message)
		if res.Outcome == Delivered {
			t.Errorf("%s: delivered", name)
		}
		if res.Message == "" {
			t.Errorf("%s: no message", name)
		}
		for _, bad := range []string{"secret", "https://", "http://", "?token", "#"} {
			if strings.Contains(res.Message, bad) {
				t.Errorf("%s: message %q holds %q", name, res.Message, bad)
			}
		}
		if len(res.Message) > 256 {
			t.Errorf("%s: message is %d bytes", name, len(res.Message))
		}
	}
}

func TestMessageCap(t *testing.T) {
	long := strings.Repeat("é", 300)
	if m := capMessage(long); len(m) > 256 || !strings.HasPrefix(long, m) {
		t.Errorf("capMessage: %d bytes", len(m))
	}
	// A refusal for a 253-byte host is cut to 256 bytes by Send.
	rec := &recordDials{}
	host := strings.Repeat(strings.Repeat("a", 63)+".", 4)[:253]
	res := newClient(Options{}, hooks{resolver: fakeDNS(0, [4]byte{10, 0, 0, 1}), dialHook: rec.hook}).Send(context.Background(), "https://"+host+"/x", nil, nil)
	if len(res.Message) > 256 || !strings.HasPrefix(res.Message, "host aaa") {
		t.Errorf("long host message %d bytes: %q", len(res.Message), res.Message)
	}
}

// TestCheckURLHostCharacters: a host that is not an address literal must
// be ASCII letters, digits, '-' and '.' only (punycode passes); anything
// else is refused with a fixed message that does not hold the host.
func TestCheckURLHostCharacters(t *testing.T) {
	for _, raw := range []string{"https://xn--bcher-kva.example/x", "https://[2606:4700::1111]/x", "https://93.184.216.34/x",
		"https://Hooks-1.Example.COM./x"} {
		if _, err := CheckURL(raw, false); err != nil {
			t.Errorf("CheckURL(%q) = %v", raw, err)
		}
	}
	for _, raw := range []string{
		"https://evil‮.example.com/x", // bidi override
		"https://a%3Cb.example.com/x", // <
		"https://a%3Eb.example.com/x", // >
		"https://a%22b.example.com/x", // "
		"https://a%20b.example.com/x", // space
		"https://bücher.example/x",    // not punycode
		"https://a_b.example.com/x",
	} {
		_, err := CheckURL(raw, false)
		var ue *URLError
		if !errors.As(err, &ue) {
			t.Errorf("CheckURL(%q) = %v, want a *URLError", raw, err)
			continue
		}
		if ue.Msg != "the URL's host is not a plain name or address" && ue.Msg != "the URL cannot be parsed" {
			t.Errorf("CheckURL(%q) = %q", raw, ue.Msg)
		}
		if strings.Contains(ue.Msg, "example") {
			t.Errorf("message holds the host: %q", ue.Msg)
		}
	}
	if _, err := CheckURL("https://[fe80::1%25eth0]/x", true); err != nil {
		t.Errorf("a plain zone is refused: %v", err)
	}
	if _, err := CheckURL("https://[fe80::1%25%3Cb%3E]/x", true); err == nil {
		t.Error("markup in an IPv6 zone passes")
	}
	// Raw markup characters that url.Parse lets into a host.
	for _, h := range []string{"a<b", "a>b", "a\"b", "a b", "a\u200fb"} {
		_, err := CheckURL("https://"+h+".example.com/x", false)
		if err == nil || strings.Contains(err.Error(), "example") {
			t.Errorf("CheckURL(host %q) = %v", h, err)
		}
	}
}

// TestCheckAddrExtraForms: CheckAddr itself unmaps and masks extra
// prefixes (every caller gets the same rule), ignores a zero Prefix, and
// treats a mapped prefix shorter than /96 as covering the IPv4 addresses
// it holds.
func TestCheckAddrExtraForms(t *testing.T) {
	a := netip.MustParseAddr("93.184.216.34")
	for _, p := range []string{"::ffff:93.184.216.0/120", "::ffff:93.184.216.34/104", "93.184.216.99/24", "::ffff:0:0/80"} {
		if err := CheckAddr(a, netip.MustParsePrefix(p)); err == nil {
			t.Errorf("CheckAddr(%s, %s) allowed", a, p)
		}
	}
	if err := CheckAddr(a, netip.Prefix{}); err != nil {
		t.Errorf("CheckAddr with a zero Prefix = %v", err)
	}
	if err := CheckAddr(netip.MustParseAddr("1.1.1.1"), netip.MustParsePrefix("::ffff:93.184.216.0/120"), netip.Prefix{}); err != nil {
		t.Errorf("CheckAddr(1.1.1.1) = %v", err)
	}
	if err := CheckAddr(netip.MustParseAddr("2600:1900::1"), netip.MustParsePrefix("::ffff:0:0/80")); err != nil {
		t.Errorf("a short mapped prefix refuses a global IPv6 address: %v", err)
	}
}

// TestCheckAddrExtraFamilies: an IPv6 extra prefix refuses only IPv6
// addresses (::/0 and ::/8 leave IPv4 and IPv4-mapped alone); an
// IPv4-mapped or IPv4 prefix refuses the IPv4 addresses and their mapped
// forms, never a global IPv6 address.
func TestCheckAddrExtraFamilies(t *testing.T) {
	v4, mapped, v6 := netip.MustParseAddr("93.184.216.34"), netip.MustParseAddr("::ffff:93.184.216.34"), netip.MustParseAddr("2600:1900::1")
	for _, c := range []struct {
		prefix               string
		v4Refused, v6Refused bool
	}{
		{"::/0", false, true},
		{"::/8", false, false},
		{"::ffff:10.0.0.0/104", false, false},
		{"::ffff:93.0.0.0/104", true, false},
		{"10.0.0.0/8", false, false},
		{"93.0.0.0/8", true, false},
		{"::ffff:0:0/80", true, false},
	} {
		p := netip.MustParsePrefix(c.prefix)
		for _, a := range []netip.Addr{v4, mapped} {
			if got := CheckAddr(a, p) != nil; got != c.v4Refused {
				t.Errorf("CheckAddr(%s, %s) refused=%v, want %v", a, p, got, c.v4Refused)
			}
		}
		if got := CheckAddr(v6, p) != nil; got != c.v6Refused {
			t.Errorf("CheckAddr(%s, %s) refused=%v, want %v", v6, p, got, c.v6Refused)
		}
	}
}
