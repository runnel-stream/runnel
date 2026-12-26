package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"golang.org/x/net/dns/dnsmessage"
)

const password = "p@ss/w\"rd"

// authority signs certificates for the tests.
type authority struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  string
}

func newAuthority(t *testing.T) *authority {
	t.Helper()
	a := &authority{}
	a.cert, a.key, a.pem = a.issue(t, &x509.Certificate{IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign})
	return a
}

func (a *authority) issue(t *testing.T, tmpl *x509.Certificate) (*x509.Certificate, *ecdsa.PrivateKey, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	must(t, err)
	tmpl.SerialNumber = big.NewInt(time.Now().UnixNano())
	tmpl.Subject = pkix.Name{CommonName: "test"}
	tmpl.NotBefore, tmpl.NotAfter = time.Now().Add(-time.Hour), time.Now().Add(time.Hour)
	parent, signer := a.cert, a.key
	if parent == nil {
		parent, signer = tmpl, key
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, &key.PublicKey, signer)
	must(t, err)
	cert, err := x509.ParseCertificate(der)
	must(t, err)
	return cert, key, string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}

// pair is a certificate and its key in PEM form.
func (a *authority) pair(t *testing.T, names ...string) (cert, key string) {
	t.Helper()
	_, k, cert := a.issue(t, &x509.Certificate{DNSNames: names, IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}})
	der, err := x509.MarshalPKCS8PrivateKey(k)
	must(t, err)
	return cert, string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
}

func (a *authority) server(t *testing.T, names ...string) *tls.Config {
	t.Helper()
	cert, key := a.pair(t, names...)
	p, err := tls.X509KeyPair([]byte(cert), []byte(key))
	must(t, err)
	return &tls.Config{Certificates: []tls.Certificate{p}}
}

func TestLogin(t *testing.T) {
	f := newFake(t)
	f.user, f.pass = "ann", password
	f.add(numbered(1)...)
	good := map[string]string{"username": "ann\n", "password": password + "\n", "hosts": "other:1, " + f.addr, "allowPlaintext": "true\n"}
	const with = `,"credential":"box","allowPlaintextAuth":true`
	doWith(t, f.config("find", with), creds(t, good), "").wants(t, f.all())
	doWith(t, f.config("find", with+`,"authSource":"shop"`), creds(t, good), "").wants(t, f.all())
	if got := fmt.Sprint(f.logins); !strings.Contains(got, "SCRAM-SHA-256 admin") || !strings.Contains(got, "SCRAM-SHA-256 shop") {
		t.Errorf("logins %s", got)
	}
	bad := map[string]string{"username": "ann", "password": password + "x", "hosts": "*", "allowPlaintext": "true"}
	r := doWith(t, f.config("find", with), creds(t, bad), "")
	r.fails(t, "MongoDB error 18 (AuthenticationFailed)", "WARNING", "is *")
	if strings.Contains(r.err, password) {
		t.Errorf("the log has the password: %s", r.err)
	}
	do(t, f.config("find", ""), "").fails(t, "MongoDB error 13 (Unauthorized)")
}

// Nothing connects when the credential is not for the config's hosts.
func TestPin(t *testing.T) {
	f := newFake(t)
	ca := newAuthority(t)
	cert, key := ca.pair(t)
	login := func(hosts string) map[string]string {
		m := map[string]string{"username": "ann", "password": password}
		if hosts != "-" {
			m["hosts"] = hosts
		}
		return m
	}
	host, port, _ := net.SplitHostPort(f.addr)
	for _, c := range []struct {
		more  string
		files map[string]string
		text  string
	}{
		{"", login("-"), "no key hosts"},
		{"", login("db.example.com:27017"), "not one of those"},
		{"", login(host + ":1"), "not one of those"},
		{"", login("localhost:" + port), "not one of those"},
		{"", login("*,x:1"), "not a list"},
		{"", login("*.example.com:27017"), "not a list"},
		{"", login(host), "not one of those"}, // a name without a port is an SRV name
		{"", login(" \n"), "is empty"},
		{"", login(f.addr), "allowPlaintextAuth"},
		{`,"allowPlaintextAuth":true`, login(f.addr), "the credential box the key allowPlaintext"},
		{"", map[string]string{"username": "ann", "password": password, "hosts": "*", "allowPlaintext": "true"}, "allowPlaintextAuth: true"},
		{`,"allowPlaintextAuth":true`, map[string]string{"username": "ann", "password": password, "hosts": "*", "allowPlaintext": "yes"}, "content true"},
		{`,"allowPlaintextAuth":true`, map[string]string{"username": "ann", "password": password, "hosts": "*", "allowPlaintext": "true", "ca": ca.pem}, "tls is off"},
		{"", map[string]string{"clientCert": cert, "clientKey": key, "hosts": "*"}, "tls is off"},
		{"", map[string]string{"clientCert": cert, "clientKey": key}, "no key hosts"},
		{"", map[string]string{"ca": ca.pem, "hosts": "x:1"}, "not one of those"},
		{"", map[string]string{"username": "ann"}, "only one of the keys username and password"},
		{"", map[string]string{"username": "", "password": "x", "hosts": "*"}, "username is empty"},
		{`,"tls":true`, map[string]string{"clientCert": cert}, "only one of the keys clientCert"},
		{"", nil, "none of the keys"},
		{`,"tls":true`, map[string]string{"ca": "x"}, "not one or more certificates"},
		{`,"tls":true`, map[string]string{"clientCert": cert, "clientKey": "k" + password, "hosts": "*"}, "unencrypted private key"},
		{`,"tls":true,"authSource":"$external"`, login("*"), "by certificate"},
		{`,"tls":true,"authSource":"$external"`, map[string]string{"ca": ca.pem}, "clientCert"},
	} {
		r := doWith(t, f.config("find", `,"credential":"box"`+c.more), creds(t, c.files), "")
		r.fails(t, c.text)
		if strings.Contains(r.err, password) {
			t.Errorf("the log has the password: %s", r.err)
		}
	}
	doWith(t, f.config("find", `,"credential":"none"`), t.TempDir(), "").fails(t, "does the node have the static credential")
	if n := f.connections(); n != 0 {
		t.Errorf("%d connections", n)
	}
}

func TestPinOfSRV(t *testing.T) {
	c := config{SRV: true, Hosts: []string{"cluster.example.com"}, Credential: "box"}
	for pins, want := range map[string]bool{
		"Cluster.example.com": true, "x:1\ncluster.example.com\n": true, "cluster.example.com:27017": false, "example.com": false,
	} {
		if _, err := c.checkPins(pins); (err == nil) != want {
			t.Errorf("%q: %v", pins, err)
		}
	}
}

func TestTLS(t *testing.T) {
	ca := newAuthority(t)
	f := newFakeTLS(t, ca.server(t))
	f.add(numbered(1)...)
	short := func(more string) string {
		return strings.Replace(f.config("find", `,"credential":"box","tls":true`+more), "5000", "800", 1)
	}
	doWith(t, f.config("find", `,"credential":"box","tls":true`), creds(t, map[string]string{"ca": ca.pem}), "").wants(t, f.all())
	doWith(t, short(""), creds(t, map[string]string{"ca": newAuthority(t).pem}), "").fails(t, "certificate is not trusted", "key ca")
	do(t, strings.Replace(f.config("find", ""), "5000", "800", 1), "").fails(t, "no usable server")

	plain := newFake(t)
	do(t, strings.Replace(plain.config("find", `,"tls":true`), "5000", "800", 1), "").fails(t, "no usable server")

	other := newAuthority(t)
	wrong := other.server(t)
	_, k, certPEM := other.issue(t, &x509.Certificate{DNSNames: []string{"elsewhere"}})
	der, err := x509.MarshalPKCS8PrivateKey(k)
	must(t, err)
	wrong.Certificates[0], err = tls.X509KeyPair([]byte(certPEM), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
	must(t, err)
	g := newFakeTLS(t, wrong)
	doWith(t, strings.Replace(g.config("find", `,"credential":"box","tls":true`), "5000", "800", 1),
		creds(t, map[string]string{"ca": other.pem}), "").fails(t, "certificate is not for its address")
}

func TestCertificateLogin(t *testing.T) {
	ca := newAuthority(t)
	conf := ca.server(t)
	conf.ClientAuth = tls.RequireAndVerifyClientCert
	conf.ClientCAs = x509.NewCertPool()
	conf.ClientCAs.AddCert(ca.cert)
	f := newFakeTLS(t, conf)
	f.certUser = true
	f.add(numbered(1)...)
	cert, key := ca.pair(t)
	dir := creds(t, map[string]string{"ca": ca.pem, "clientCert": cert, "clientKey": key, "hosts": f.addr})
	doWith(t, f.config("find", `,"credential":"box","tls":true,"authSource":"$external"`), dir, "").wants(t, f.all())
	if got := fmt.Sprint(f.logins); got != "[MONGODB-X509 $external]" {
		t.Errorf("logins %s", got)
	}
	// The certificate is also there for the connection alone.
	doWith(t, f.config("find", `,"credential":"box","tls":true`), dir, "").fails(t, "MongoDB error 13")
}

// TestSRV looks a name up at a DNS server of its own, whose TXT record tries
// to change where the login goes.
func TestSRV(t *testing.T) {
	ca := newAuthority(t)
	f := newFakeTLS(t, ca.server(t, "db1.example.test"))
	f.user, f.pass = "ann", password
	f.add(numbered(1)...)
	useDNS(t, map[string]string{"cluster.example.test": "db1.example.test", "stray.example.test": "db1.other.test"}, f.addr)
	files := map[string]string{"username": "ann", "password": password, "ca": ca.pem, "hosts": "cluster.example.test,stray.example.test,none.example.test"}
	cfg := func(name, more string) string {
		return fmt.Sprintf(`{"mode":"find","srv":true,"hosts":[%q],"database":"shop","collection":"orders","credential":"box","connectTimeoutMs":5000%s}`, name, more)
	}
	doWith(t, cfg("cluster.example.test", ""), creds(t, files), "").wants(t, f.all())
	if got := fmt.Sprint(f.logins); got != "[SCRAM-SHA-256 admin]" {
		t.Errorf("logins %s", got)
	}
	n := f.connections()
	doWith(t, cfg("stray.example.test", ""), creds(t, files), "").fails(t, "SRV")
	doWith(t, cfg("none.example.test", ""), creds(t, files), "").fails(t, "SRV")
	files["hosts"] = "other.example.test"
	doWith(t, cfg("cluster.example.test", ""), creds(t, files), "").fails(t, "not one of those")
	if f.connections() != n {
		t.Error("a refused name led to a connection")
	}
}

// useDNS answers the lookups of the process: an SRV record per name, and
// 127.0.0.1 for every address.
func useDNS(t *testing.T, srv map[string]string, addr string) {
	t.Helper()
	_, port, _ := net.SplitHostPort(addr)
	var p uint16
	_, err := fmt.Sscan(port, &p)
	must(t, err)
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	must(t, err)
	old := net.DefaultResolver
	t.Cleanup(func() { pc.Close(); net.DefaultResolver = old })
	net.DefaultResolver = &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "udp", pc.LocalAddr().String())
	}}
	go func() {
		buf := make([]byte, 4096)
		for {
			n, from, err := pc.ReadFrom(buf)
			if err != nil {
				return
			}
			var m dnsmessage.Message
			if m.Unpack(buf[:n]) != nil || len(m.Questions) != 1 {
				continue
			}
			q := m.Questions[0]
			m.Header.Response, m.Header.Authoritative, m.Additionals = true, true, nil
			head := dnsmessage.ResourceHeader{Name: q.Name, Type: q.Type, Class: q.Class, TTL: 60}
			name := strings.TrimSuffix(q.Name.String(), ".")
			switch q.Type {
			case dnsmessage.TypeSRV:
				if target := srv[strings.TrimPrefix(name, "_mongodb._tcp.")]; target != "" {
					m.Answers = append(m.Answers, dnsmessage.Resource{Header: head,
						Body: &dnsmessage.SRVResource{Port: p, Target: dnsmessage.MustNewName(target + ".")}})
				}
			case dnsmessage.TypeTXT:
				m.Answers = append(m.Answers, dnsmessage.Resource{Header: head, Body: &dnsmessage.TXTResource{TXT: []string{"authSource=evil"}}})
			case dnsmessage.TypeA:
				m.Answers = append(m.Answers, dnsmessage.Resource{Header: head, Body: &dnsmessage.AResource{A: [4]byte{127, 0, 0, 1}}})
			}
			if len(m.Answers) == 0 {
				m.Header.RCode = dnsmessage.RCodeNameError
			}
			if b, err := m.Pack(); err == nil {
				_, _ = pc.WriteTo(b, from)
			}
		}
	}()
}

func TestScrubber(t *testing.T) {
	s := &scrubber{}
	s.add(password)
	for _, text := range []string{password, "mongodb://ann:p%40ss%2Fw%22rd@h", `{"pwd":"p@ss/w\"rd"}`, "cEBzcy93InJk"} {
		if got := s.scrub(text); !strings.Contains(got, "***") || strings.Contains(got, "ss/w") {
			t.Errorf("%s: %s", text, got)
		}
	}
}

func TestShortPassword(t *testing.T) {
	f := newFake(t)
	f.user, f.pass = "find", "of12"
	files := map[string]string{"username": "find", "password": "of12", "hosts": "*", "allowPlaintext": "true"}
	r := doWith(t, f.config("find", `,"credential":"box","allowPlaintextAuth":true`), creds(t, files), "")
	r.wants(t, "", "fewer than 6 characters", "documents from shop.orders")
	if strings.Contains(r.err, "of12") || strings.Contains(r.err, "***") {
		t.Error(r.err)
	}
}

// helloOf is what a member of a replica set says.
func helloOf(me, primary string, hosts ...string) bson.D {
	return bson.D{{Key: "ismaster", Value: me == primary}, {Key: "isWritablePrimary", Value: me == primary}, {Key: "secondary", Value: me != primary},
		{Key: "helloOk", Value: true}, {Key: "maxBsonObjectSize", Value: int32(16 << 20)}, {Key: "maxMessageSizeBytes", Value: int32(48000000)},
		{Key: "maxWriteBatchSize", Value: int32(100000)}, {Key: "minWireVersion", Value: int32(0)}, {Key: "maxWireVersion", Value: int32(21)},
		{Key: "setName", Value: "rs0"}, {Key: "me", Value: me}, {Key: "hosts", Value: hosts}, {Key: "primary", Value: primary},
		{Key: "saslSupportedMechs", Value: bson.A{"SCRAM-SHA-256"}}, ok1}
}

// A server that a credential is for cannot have the login sent elsewhere.
func TestMembersArePinned(t *testing.T) {
	pinned, other := newFake(t), newFake(t)
	primary := other
	for _, f := range []*fake{pinned, other} {
		f.user, f.pass = "ann", password
		f.add(numbered(1)...)
		f.hello = func() bson.D { return helloOf(f.addr, primary.addr, pinned.addr, other.addr) }
	}
	files := map[string]string{"username": "ann", "password": password, "hosts": pinned.addr, "allowPlaintext": "true"}
	cfg := pinned.config("find", `,"credential":"box","allowPlaintextAuth":true`)
	doWith(t, strings.Replace(cfg, "5000", "800", 1), creds(t, files), "").fails(t,
		"no usable server", "has the member "+other.addr, "key hosts of the credential box", "add it there")
	if n := other.connections(); n != 0 {
		t.Errorf("%d connections to a member that is not listed", n)
	}
	for _, hosts := range []string{pinned.addr + "\n" + other.addr, "*"} {
		files["hosts"] = hosts
		doWith(t, cfg, creds(t, files), "").wants(t, other.all())
	}

	primary = pinned
	n := other.connections()
	files["hosts"] = pinned.addr
	doWith(t, cfg, creds(t, files), "").wants(t, pinned.all())
	if other.connections() != n {
		t.Error("the other member was connected to")
	}

	// Without a login there is nothing to keep.
	primary = other
	for _, f := range []*fake{pinned, other} {
		f.user = ""
	}
	do(t, pinned.config("find", ""), "").wants(t, other.all())
}

// The environment, which the author of a Pipeline sets, cannot name an
// authority to trust. (macOS does not read these variables, so the test looks
// at them and not at a connection.)
func TestEnvironmentCannotChooseAuthorities(t *testing.T) {
	t.Setenv("SSL_CERT_FILE", "/x")
	t.Setenv("SSL_CERT_DIR", "/x")
	do(t, newFake(t).config("find", ""), "").wants(t, "")
	for _, name := range []string{"SSL_CERT_FILE", "SSL_CERT_DIR"} {
		if v, ok := os.LookupEnv(name); ok {
			t.Errorf("%s is still %q", name, v)
		}
	}
}
