package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/microsoft/go-mssqldb/msdsn"

	"runnel.stream/runnel/rills/internal/rilltest"
)

// testCA is an authority made for one test.
type testCA struct {
	t    *testing.T
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  string
}

func newCA(t *testing.T, name string) testCA {
	t.Helper()
	ca := testCA{t: t}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: name}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	var der []byte
	der, ca.key = ca.sign(tmpl, tmpl, nil)
	ca.cert, _ = x509.ParseCertificate(der)
	ca.pem = string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
	return ca
}

func (ca testCA) sign(tmpl, parent *x509.Certificate, by *ecdsa.PrivateKey) ([]byte, *ecdsa.PrivateKey) {
	ca.t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		ca.t.Fatal(err)
	}
	if by == nil {
		by = key
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, &key.PublicKey, by)
	if err != nil {
		ca.t.Fatal(err)
	}
	return der, key
}

// server is a certificate for db.test only, ended at notAfter.
func (ca testCA) server(notAfter time.Time) tls.Certificate {
	ca.t.Helper()
	der, key := ca.sign(&x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "SECRETNAME"}, DNSNames: []string{"db.test"},
		NotBefore: time.Now().Add(-2 * time.Hour), NotAfter: notAfter}, ca.cert, ca.key)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

func TestReadCA(t *testing.T) {
	a, b := newCA(t, "a"), newCA(t, "b")
	_, key := a.sign(a.cert, a.cert, a.key)
	der, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := string(pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: der}))
	want := x509.NewCertPool()
	want.AddCert(a.cert)
	want.AddCert(b.cert)
	host := config{Credential: "db", Host: "h"}
	sec, err := host.readSecrets(creds(t, map[string]string{"db/password": "p", "db/ca": "# a\n" + a.pem + "\n# b\n" + b.pem}), t.Logf)
	if err != nil || !sec.ca.Equal(want) || sec.password != "p" {
		t.Errorf("two certificates: %v", err)
	}
	if sec, err = host.readSecrets(creds(t, map[string]string{"db/password": "p"}), t.Logf); err != nil || sec.ca != nil {
		t.Errorf("no ca: %v, %v", sec.ca, err)
	}
	for name, bad := range map[string]string{
		"empty":     "",
		"text":      "SENTINEL",
		"garbage":   "-----BEGIN CERTIFICATE-----\nU0VOVElORUw=\n-----END CERTIFICATE-----\n",
		"key":       keyPEM,
		"and a key": a.pem + keyPEM,
		"cut":       a.pem + b.pem[:len(b.pem)/2],
		"damaged":   strings.Replace(a.pem, "\nMI", "\n!!", 1) + b.pem,
	} {
		for _, cfg := range []config{host, {Credential: "db"}} {
			_, err := cfg.readSecrets(creds(t, map[string]string{"db/password": "p", "db/dsn": "d", "db/ca": bad}), t.Logf)
			if err == nil || !strings.Contains(err.Error(), "credential file db/ca: the key ca is not") || strings.Contains(err.Error(), "SENTINEL") {
				t.Errorf("%s: %v", name, err)
			}
		}
	}
}

// configured is the TLS of each host that the driver's config connects to.
func configured(cfg *config, sec secrets) ([]*tls.Config, error) {
	if cfg.Driver == driverMySQL {
		mc, err := mysqlConfig(cfg, sec)
		if err != nil {
			return nil, err
		}
		if mc.TLSConfig != "" || mc.AllowFallbackToPlaintext {
			return nil, fmt.Errorf("TLSConfig %q, fallback %v", mc.TLSConfig, mc.AllowFallbackToPlaintext)
		}
		return []*tls.Config{mc.TLS}, nil
	}
	if cfg.Driver == driverSQLServer {
		mc, err := sqlserverConfig(cfg, sec)
		if err != nil {
			return nil, err
		}
		switch mc.Encryption {
		case msdsn.EncryptionDisabled:
			// For a server that insists on TLS.
			if mc.TLSConfig == nil || mc.TLSConfig.InsecureSkipVerify || mc.TLSConfig.RootCAs != sec.ca {
				return nil, fmt.Errorf("disable: %+v", mc.TLSConfig)
			}
			return []*tls.Config{nil}, nil
		case msdsn.EncryptionRequired:
			return []*tls.Config{mc.TLSConfig}, nil
		}
		return nil, fmt.Errorf("encryption %d", mc.Encryption)
	}
	pc, err := postgresConfig(cfg, sec)
	if err != nil {
		return nil, err
	}
	out := []*tls.Config{pc.TLSConfig}
	for _, f := range pc.Fallbacks {
		out = append(out, f.TLSConfig)
	}
	return out, nil
}

func checkTLS(t *testing.T, name string, got *tls.Config, mode, server string, ca *x509.CertPool) {
	t.Helper()
	switch {
	case mode == tlsDisable:
		if got != nil {
			t.Errorf("%s: TLS in mode disable", name)
		}
	case got == nil:
		t.Errorf("%s: no TLS", name)
	case got.ServerName != server || got.InsecureSkipVerify != (mode == tlsRequire) || got.VerifyPeerCertificate != nil || len(got.Certificates) != 0:
		t.Errorf("%s: server name %q, skip verify %v", name, got.ServerName, got.InsecureSkipVerify)
	case mode == tlsVerifyFull && got.RootCAs != ca, mode == tlsRequire && got.RootCAs != nil:
		t.Errorf("%s: other root CAs than the credential's", name)
	}
}

func TestTLSConfig(t *testing.T) {
	pool := x509.NewCertPool()
	for _, driver := range []string{driverPostgres, driverMySQL, driverSQLServer} {
		for _, mode := range []string{"", tlsDisable, tlsRequire, tlsVerifyFull} {
			for _, ca := range []*x509.CertPool{nil, pool} {
				for _, serverName := range []string{"", "db.test"} {
					cfg := config{Driver: driver, Credential: "db", Host: "10.0.0.1", Database: "d", User: "u", TLS: mode, TLSServerName: serverName}
					if err := cfg.checkConnection(); err != nil {
						t.Fatal(err)
					}
					want, server := mode, serverName
					if want == "" {
						want = tlsVerifyFull
					}
					if server == "" {
						server = "10.0.0.1"
					}
					name := fmt.Sprintf("%s %q ca %v name %q", driver, mode, ca != nil, serverName)
					got, err := configured(&cfg, secrets{password: "p", ca: ca})
					if err != nil || len(got) != 1 {
						t.Fatalf("%s: %d hosts, %v", name, len(got), err)
					}
					checkTLS(t, name, got[0], want, server, ca)
				}
			}
		}
	}
}

func TestTLSOfConnectionString(t *testing.T) {
	const pg, pgKV, my, ms = "postgres://u:p@h/d", "host=h user=u password=p dbname=d", "u:p@tcp(h:3306)/d", "sqlserver://u:p@h"
	pool := x509.NewCertPool()
	for _, tc := range []struct{ driver, tls, dsn, want string }{ // want: a mode, or else an error
		{driverPostgres, tlsVerifyFull, pg, tlsVerifyFull},
		{driverPostgres, tlsVerifyFull, pgKV, tlsVerifyFull},
		{driverPostgres, tlsRequire, pg, tlsRequire},
		{driverPostgres, tlsDisable, pg, tlsDisable},
		{driverPostgres, tlsVerifyFull, pg + "?sslmode=verify-full", tlsVerifyFull},
		{driverPostgres, tlsVerifyFull, pg + "?sslmode=verify-ca", tlsVerifyFull},
		{driverPostgres, tlsRequire, pg + "?sslmode=verify-full", tlsVerifyFull},
		{driverPostgres, tlsRequire, pg + "?sslmode=verify-ca", tlsVerifyFull},
		{driverPostgres, tlsDisable, pg + "?sslmode=require", tlsRequire},
		{driverPostgres, tlsRequire, pgKV + " sslmode=require", tlsRequire},
		{driverPostgres, tlsDisable, pg + "?sslmode=disable", tlsDisable},
		{driverPostgres, tlsVerifyFull, pg + "?sslmode=require", "weaker TLS (require)"},
		{driverPostgres, tlsVerifyFull, pgKV + " sslmode=disable", "weaker TLS (disable)"},
		{driverPostgres, tlsRequire, pg + "?sslmode=disable", "set tls: disable"},
		{driverPostgres, tlsVerifyFull, pg + "?sslmode=prefer", "only if the server has it"},
		{driverPostgres, tlsDisable, pg + "?sslmode=allow", "only if the server has it"},
		{driverPostgres, tlsVerifyFull, pg + "?sslrootcert=/x", "client certificates are not supported"},
		{driverPostgres, tlsVerifyFull, pg + "?sslroot%63ert=system", "in the credential's key ca"},
		{driverPostgres, tlsVerifyFull, pgKV + " sslcert = /x sslkey=/y", "client certificates are not supported"},
		{driverPostgres, tlsVerifyFull, "host=/run/pg user=u", "Unix socket"},
		{driverPostgres, tlsDisable, "host=/run/pg user=u", tlsDisable},
		{driverMySQL, tlsVerifyFull, my, tlsVerifyFull},
		{driverMySQL, tlsRequire, my, tlsRequire},
		{driverMySQL, tlsDisable, my, tlsDisable},
		{driverMySQL, tlsRequire, my + "?tls=true", tlsVerifyFull},
		{driverMySQL, tlsDisable, my + "?tls=skip-verify", tlsRequire},
		{driverMySQL, tlsVerifyFull, my + "?tls=skip-verify", "weaker TLS (require)"},
		{driverMySQL, tlsVerifyFull, my + "?tls=false", "weaker TLS (disable)"},
		{driverMySQL, tlsVerifyFull, my + "?tls=preferred", "only if the server has it"},
		{driverMySQL, tlsVerifyFull, my + "?allowFallbackToPlaintext=true", "only if the server has it"},
		{driverMySQL, tlsVerifyFull, my + "?tls=mine", "is not a MySQL connection string"},
		{driverMySQL, tlsVerifyFull, "u:p@unix(/run/my.sock)/d", "set tlsServerName"},
		{driverMySQL, tlsDisable, "u:p@unix(/run/my.sock)/d", tlsDisable},
		{driverSQLServer, tlsVerifyFull, ms, tlsVerifyFull},
		{driverSQLServer, tlsRequire, ms, tlsRequire},
		{driverSQLServer, tlsDisable, ms, tlsDisable},
		{driverSQLServer, tlsVerifyFull, ms + "?TrustServerCertificate=false", tlsVerifyFull},
		{driverSQLServer, tlsRequire, ms + "?encrypt=true", tlsVerifyFull},
		{driverSQLServer, tlsDisable, ms + "?Encrypt=Mandatory&trustServerCertificate=false", tlsVerifyFull},
		{driverSQLServer, tlsDisable, ms + "?encrypt=true&TrustServerCertificate=true", tlsRequire},
		{driverSQLServer, tlsRequire, ms + "?TrustServerCertificate=yes", tlsRequire},
		{driverSQLServer, tlsDisable, ms + "?encrypt=disable", tlsDisable},
		{driverSQLServer, tlsDisable, ms + "?encrypt=false", tlsDisable},
		{driverSQLServer, tlsVerifyFull, ms + "?encrypt=true&TrustServerCertificate=true", "weaker TLS (require)"},
		{driverSQLServer, tlsVerifyFull, ms + "?trustservercertificate=1", "weaker TLS (require)"},
		{driverSQLServer, tlsVerifyFull, ms + "?encrypt=disable", "weaker TLS (disable)"},
		{driverSQLServer, tlsRequire, ms + "?encrypt=optional", "weaker TLS (disable)"},
		{driverSQLServer, tlsVerifyFull, ms + "?encrypt=strict", "TDS 8"},
		{driverSQLServer, tlsVerifyFull, ms + "?encrypt=maybe", "is not true, false or disable"},
		{driverSQLServer, tlsVerifyFull, ms + "?certificate=/x.pem", "key ca"},
	} {
		name := fmt.Sprintf("tls %s, %s", tc.tls, tc.dsn)
		ca := pool
		if tc.want == tlsRequire {
			ca = nil // the config's require is refused with one
		}
		got, err := configured(&config{Driver: tc.driver, Credential: "db", TLS: tc.tls}, secrets{dsn: tc.dsn, ca: ca, allowPlaintext: true})
		switch tc.want {
		case tlsDisable, tlsRequire, tlsVerifyFull:
			if err != nil || len(got) != 1 {
				t.Errorf("%s: %d hosts, %v", name, len(got), err)
				continue
			}
			checkTLS(t, name, got[0], tc.want, "h", ca)
		default:
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("%s: %v, want %q", name, err, tc.want)
			}
		}
	}
	// Each host of a connection string is checked for its own name.
	got, err := configured(&config{Driver: driverPostgres, TLS: tlsVerifyFull}, secrets{dsn: "postgres://u:p@h1:1,h2:2/d", ca: pool})
	if err != nil || len(got) != 2 {
		t.Fatalf("two hosts: %d, %v", len(got), err)
	}
	checkTLS(t, "first host", got[0], tlsVerifyFull, "h1", pool)
	checkTLS(t, "second host", got[1], tlsVerifyFull, "h2", pool)
}

// mysqlGreeting is a server's first packet, of a server that has TLS.
var mysqlGreeting = func() []byte {
	b := []byte("\x0a8.4.0\x00\x01\x00\x00\x0012345678\x00")
	caps := uint32(1<<9 | 1<<11 | 1<<15 | 1<<19) // protocol 4.1, TLS, secure connection, plugin auth
	b = append(b, byte(caps), byte(caps>>8), 45, 2, 0, byte(caps>>16), byte(caps>>24), 21)
	b = append(b, make([]byte, 10)...)
	b = append(b, "123456789012\x00mysql_native_password\x00"...)
	return append([]byte{byte(len(b)), 0, 0, 0}, b...)
}()

// tlsServer speaks driver's protocol up to the end of the TLS handshake,
// then hangs up. It sends whether each handshake succeeded.
func tlsServer(t *testing.T, driver string, cert tls.Certificate) (port int, handshakes chan error) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	handshakes = make(chan error, 10)
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			_ = c.SetDeadline(time.Now().Add(10 * time.Second))
			if driver == driverMySQL {
				_, _ = c.Write(mysqlGreeting)
				_, err = io.ReadFull(c, make([]byte, 4+32))
			} else if driver == driverSQLServer {
				err = tdsPrelogin(c, 1)
			} else if _, err = io.ReadFull(c, make([]byte, 8)); err == nil {
				_, err = c.Write([]byte("S"))
			}
			if err == nil {
				var under net.Conn = c
				if driver == driverSQLServer {
					under = &tdsHandshake{Conn: c, wrapped: true}
				}
				tc := tls.Server(under, &tls.Config{Certificates: []tls.Certificate{cert}, MaxVersion: tls.VersionTLS12})
				if err = tc.Handshake(); err == nil {
					if h, ok := under.(*tdsHandshake); ok {
						h.wrapped = false
					}
					// The client's alert, if it refused the certificate; else
					// its first packet.
					_, err = tc.Read(make([]byte, 1))
				}
			}
			handshakes <- err
			c.Close()
		}
	}()
	return l.Addr().(*net.TCPAddr).Port, handshakes
}

// The real drivers against a server with a certificate of a private
// authority.
func TestCertificateIsVerified(t *testing.T) {
	ca, other := newCA(t, "SECRETNAME ca"), newCA(t, "SECRETNAME ca")
	good, old := ca.server(time.Now().Add(time.Hour)), ca.server(time.Now().Add(-time.Hour))
	for _, driver := range []string{driverPostgres, driverMySQL, driverSQLServer} {
		for name, tc := range map[string]struct {
			cert    tls.Certificate
			ca, cfg string
			want    string // "": the handshake succeeds
		}{
			"ca":           {good, ca.pem, `,"tlsServerName":"db.test"`, ""},
			"two cas":      {good, other.pem + ca.pem, `,"tls":"verify-full","tlsServerName":"db.test"`, ""},
			"require":      {good, "", `,"tls":"require"`, ""},
			"no ca":        {good, "", `,"tlsServerName":"db.test"`, "not trusted"},
			"another ca":   {good, other.pem, `,"tlsServerName":"db.test"`, "not trusted: its certificate authority is not known"},
			"another name": {good, ca.pem, "", "not trusted: it is not for the name"},
			"expired":      {old, ca.pem, `,"tlsServerName":"db.test"`, "not trusted: it has expired"},
			"any name":     {good, "", `,"tls":"require","tlsServerName":"nothing.test"`, ""},
		} {
			port, handshakes := tlsServer(t, driver, tc.cert)
			files := map[string]string{"db/password": "s3cr3t", "db/hosts": "127.0.0.1, db.test, nothing.test:5432", "db/allowUnverifiedTLS": "true"}
			if tc.ca != "" {
				files["db/ca"] = tc.ca
			}
			var out, errb bytes.Buffer
			code := run(context.Background(), options{open: realDrivers,
				configPath: rilltest.Config(t, fmt.Sprintf(`{"driver":%q,"credential":"db","mode":"query","query":"Q","host":"127.0.0.1","port":%d,"database":"d","user":"u"%s}`,
					driver, port, tc.cfg)),
				credentialsDir: creds(t, files)}, nil, &out, &errb)
			got, shook := errb.String(), <-handshakes
			if tc.want == "" {
				if shook != nil || strings.Contains(got, "not trusted") {
					t.Errorf("%s %s: handshake %v, stderr %s", driver, name, shook, got)
				}
				continue
			}
			if shook == nil || code != 1 || !strings.Contains(got, tc.want) || !strings.Contains(got, "key ca of the credential db") ||
				!strings.Contains(got, "tls: require") || strings.Contains(got, "SECRETNAME") || strings.Contains(got, "db.test") {
				t.Errorf("%s %s: exit %d, handshake %v, stderr %s", driver, name, code, shook, got)
			}
		}
	}
}
