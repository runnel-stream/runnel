package main

import (
	"bufio"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

// received is an email the fake server accepted.
type received struct {
	from string
	to   []string
	raw  string // as it came over the wire, without the last dot
	data string // the dots of raw taken out
	tls  bool
	user string
}

// fakeSMTP is an SMTP server in this process. Its fields say how it
// behaves; set them before start.
type fakeSMTP struct {
	t           *testing.T
	cert        *tls.Certificate // nil: no TLS
	implicit    bool             // TLS from the start
	noStartTLS  bool             // not offered
	auth        string           // the mechanisms offered; "": none
	user, pass  string
	size        string            // SIZE offered
	refuse      map[string]string // the answer to RCPT, by address
	discard     bool              // keeps no email's content
	closeAfter  bool              // with perConn: ends the connection without a word
	hangAfter   bool              // with perConn: does not answer the next email
	perConn     int               // emails after which it ends the connection with 421
	silentAfter string            // a verb it does not answer; "connect": says nothing at all
	stallData   bool              // reads nothing of an email's content
	dataAnswer  func(n int) string
	onData      func(n int) // after the nth email was accepted, before the answer
	endless     bool        // its greeting does not end

	addr  string
	done  chan struct{}
	mu    sync.Mutex
	got   []received
	conns int
	cmds  []string
}

func (f *fakeSMTP) start(t *testing.T) *fakeSMTP {
	t.Helper()
	f.t, f.done = t, make(chan struct{})
	l, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	f.addr = l.Addr().String()
	var wg sync.WaitGroup
	t.Cleanup(func() { close(f.done); l.Close(); wg.Wait() })
	wg.Go(func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			f.mu.Lock()
			f.conns++
			f.mu.Unlock()
			wg.Go(func() {
				stop := make(chan struct{})
				defer close(stop)
				go func() {
					select {
					case <-f.done:
					case <-stop:
					}
					c.Close()
				}()
				f.serve(c)
			})
		}
	})
	return f
}

func (f *fakeSMTP) emails() []received {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]received(nil), f.got...)
}

func (f *fakeSMTP) commands() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return strings.Join(f.cmds, "\n")
}

func (f *fakeSMTP) connections() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.conns
}

func (f *fakeSMTP) serve(c net.Conn) {
	secure := false
	if f.implicit {
		c, secure = tls.Server(c, &tls.Config{Certificates: []tls.Certificate{*f.cert}}), true
	}
	r := bufio.NewReader(c)
	say := func(format string, a ...any) { fmt.Fprintf(c, format+"\r\n", a...) }
	line := func() (string, bool) {
		s, err := r.ReadString('\n')
		if err != nil {
			return "", false
		}
		if s[0] == 0x16 {
			return "", false // TLS, not turned on here
		}
		if !strings.HasSuffix(s, "\r\n") {
			f.t.Errorf("a line without CRLF: %q", s)
		}
		return strings.TrimSuffix(s, "\r\n"), true
	}
	if f.silentAfter == "connect" {
		<-f.done
		return
	}
	for f.endless {
		if _, err := io.WriteString(c, "220-hello\r\n"); err != nil {
			return
		}
	}
	say("220 fake ESMTP")
	var cur received
	user, sent := "", 0
	for {
		s, ok := line()
		if !ok {
			return
		}
		f.mu.Lock()
		f.cmds = append(f.cmds, s)
		f.mu.Unlock()
		verb, arg, _ := strings.Cut(s, " ")
		if verb == f.silentAfter {
			<-f.done
			return
		}
		switch verb {
		case "EHLO":
			lines := []string{"fake"}
			if f.cert != nil && !secure && !f.noStartTLS {
				lines = append(lines, "STARTTLS")
			}
			if f.auth != "" {
				lines = append(lines, "AUTH "+f.auth)
			}
			if f.size != "" {
				lines = append(lines, "SIZE "+f.size)
			}
			for i, l := range lines {
				sep := "-"
				if i == len(lines)-1 {
					sep = " "
				}
				say("250%s%s", sep, l)
			}
		case "STARTTLS":
			say("220 go on")
			c, secure = tls.Server(c, &tls.Config{Certificates: []tls.Certificate{*f.cert}}), true
			r = bufio.NewReader(c)
		case "AUTH":
			mech, resp, _ := strings.Cut(arg, " ")
			dec := func(s string) string { b, _ := base64.StdEncoding.DecodeString(s); return string(b) }
			var u, p string
			if mech == "PLAIN" {
				parts := strings.Split(dec(resp), "\x00")
				if len(parts) == 3 {
					u, p = parts[1], parts[2]
				}
			} else {
				say("334 %s", base64.StdEncoding.EncodeToString([]byte("Username:")))
				a, _ := line()
				say("334 %s", base64.StdEncoding.EncodeToString([]byte("Password:")))
				b, _ := line()
				u, p = dec(a), dec(b)
			}
			if u != f.user || p != f.pass {
				// It tells the password, which must not get into the log.
				// The start of the response is no secret the rill knows.
				say("535 5.7.8 no login for %s with %s (%s)", u, p, resp[:len(resp)*3/4])
				continue
			}
			user = u
			say("235 welcome")
		case "MAIL":
			if f.perConn > 0 && sent == f.perConn {
				if f.hangAfter {
					<-f.done
					return
				}
				if f.closeAfter {
					return
				}
				say("421 too many emails on this connection")
				return
			}
			if f.auth != "" && user == "" {
				say("530 log in first")
				continue
			}
			cur = received{from: arg, tls: secure, user: user}
			say("250 ok")
		case "RCPT":
			a := strings.TrimSuffix(strings.TrimPrefix(arg, "TO:<"), ">")
			if answer := f.refuse[a]; answer != "" {
				say("%s", answer)
				continue
			}
			cur.to = append(cur.to, a)
			say("250 ok")
		case "DATA":
			say("354 go on")
			if f.stallData {
				<-f.done
				return
			}
			var raw, data strings.Builder
			for {
				s, ok := line()
				if !ok {
					return
				}
				if s == "." {
					break
				}
				if len(s) > 998 {
					f.t.Errorf("a line of %d characters", len(s))
				}
				if f.discard {
					continue
				}
				raw.WriteString(s + "\r\n")
				data.WriteString(strings.TrimPrefix(s, ".") + "\r\n")
			}
			cur.raw, cur.data = raw.String(), data.String()
			if f.silentAfter == "content" {
				<-f.done
				return
			}
			f.mu.Lock()
			n := len(f.got) + 1
			f.mu.Unlock()
			if f.dataAnswer != nil {
				if answer := f.dataAnswer(n); answer != "" {
					say("%s", answer)
					continue
				}
			}
			f.mu.Lock()
			f.got = append(f.got, cur)
			f.mu.Unlock()
			sent++
			if f.onData != nil {
				f.onData(n)
			}
			say("250 queued")
		case "QUIT":
			say("221 bye")
			return
		default:
			say("500 what is %s", verb)
		}
	}
}

// certificate makes an authority and a certificate of it for host.
func certificate(t *testing.T, host string) (caPEM string, cert *tls.Certificate) {
	t.Helper()
	key := func() *ecdsa.PrivateKey {
		k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		must(t, err)
		return k
	}
	caKey, leafKey := key(), key()
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test ca"}, IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	caDER, err := x509.CreateCertificate(rand.Reader, ca, ca, &caKey.PublicKey, caKey)
	must(t, err)
	leaf := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "server"},
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	if ip := net.ParseIP(host); ip != nil {
		leaf.IPAddresses = []net.IP{ip}
	} else {
		leaf.DNSNames = []string{host}
	}
	der, err := x509.CreateCertificate(rand.Reader, leaf, ca, &leafKey.PublicKey, caKey)
	must(t, err)
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})),
		&tls.Certificate{Certificate: [][]byte{der}, PrivateKey: leafKey}
}
