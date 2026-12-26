package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/smtp"
	"net/textproto"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	quitTimeout = 5 * time.Second
	// stopWait and quitTimeout together are less than the 30 s a pod has to
	// end.
	stopWait     = 20 * time.Second
	maxAnswers   = 1 << 20 // bytes the server may send while one email is sent
	errorSnippet = 200     // bytes of an answer shown
)

// errMaybeSent is part of an error after which the server may have the email.
var errMaybeSent = errors.New("this email may have been sent")

// sender sends emails over one connection, made when the first is sent.
type sender struct {
	cfg   *config
	sec   secrets
	scrub *scrubber
	log   func(format string, args ...any)
	// stopWait is how long the email that is being sent may take once the
	// node is told to stop.
	stopWait time.Duration

	c    *smtp.Client // nil: not connected
	raw  *conn
	sent int            // on this connection
	hide *regexp.Regexp // the recipients of the email being sent
}

// conn bounds what is read of a server, whose answers net/smtp reads whole.
type conn struct {
	net.Conn
	left int
}

var errTooMuch = errors.New("the server's answers do not end")

func (c *conn) Read(p []byte) (int, error) {
	if c.left <= 0 {
		return 0, errTooMuch
	}
	n, err := c.Conn.Read(p[:min(len(p), c.left)])
	c.left -= n
	return n, err
}

// connect makes the connection, protected and logged in. All of it together
// takes connectTimeoutMs at most, and ends when ctx does.
func (s *sender) connect(ctx context.Context) error {
	step, cancel := context.WithTimeout(ctx, s.cfg.connectTimeout())
	defer cancel()
	nc, err := (&net.Dialer{}).DialContext(step, "tcp", s.cfg.addr())
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("connecting to %s: %w", s.cfg.addr(), s.explain(err, "connectTimeoutMs", s.cfg.ConnectTimeoutMs))
	}
	s.raw = &conn{Conn: nc, left: maxAnswers}
	stop := context.AfterFunc(step, func() { _ = nc.SetDeadline(time.Unix(1, 0)) })
	err = s.greet(step)
	if !stop() && err == nil {
		err = step.Err()
	}
	if err != nil {
		s.drop()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("connecting to %s: %w", s.cfg.addr(), err)
	}
	return nil
}

func (s *sender) greet(ctx context.Context) error {
	explain := func(err error) error { return s.explain(err, "connectTimeoutMs", s.cfg.ConnectTimeoutMs) }
	conf := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: strings.TrimSuffix(s.cfg.Host, "."), RootCAs: s.sec.ca}
	var nc net.Conn = s.raw
	if s.cfg.Security == securityTLS {
		tc := tls.Client(s.raw, conf)
		if err := tc.HandshakeContext(ctx); err != nil {
			return fmt.Errorf("TLS: %w", explain(err))
		}
		nc = tc
	}
	c, err := smtp.NewClient(nc, s.cfg.Host)
	if err != nil {
		hint := ""
		if s.cfg.Security != securityTLS && s.cfg.Port == 465 {
			hint = " (a server on port 465 usually wants security: tls)"
		}
		return fmt.Errorf("the server's greeting: %w%s", explain(err), hint)
	}
	s.c = c
	if err := c.Hello(helloName(s.raw.LocalAddr())); err != nil {
		return fmt.Errorf("EHLO: %w", explain(err))
	}
	if s.cfg.Security == securityStartTLS {
		if ok, _ := c.Extension("STARTTLS"); !ok {
			return errors.New("the server does not offer STARTTLS, and nothing is sent without it: use security: tls if it has a port for that, or security: none for a server in a trusted network")
		}
		if err := c.StartTLS(conf); err != nil {
			return fmt.Errorf("STARTTLS: %w", explain(err))
		}
	}
	if s.sec.username == "" {
		return nil
	}
	a := &login{sec: s.sec, plaintext: s.cfg.Security == securityNone && s.cfg.AllowPlaintextAuth}
	if ok, _ := c.Extension("AUTH"); !ok {
		return errors.New("the server offers no login (AUTH), and the credential has one: check host and port, or use no credential for a relay without a login")
	}
	if err := c.Auth(a); err != nil {
		return fmt.Errorf("the login (AUTH): %w", authError(err, explain))
	}
	return nil
}

var enhancedRE = regexp.MustCompile(`^[245]\.[0-9]{1,3}\.[0-9]{1,3}( |$)`)

// authError is explain without the text of the server's answer: a server can
// repeat a part of the login there, which the scrubber would not know.
func authError(err error, explain func(error) error) error {
	var te *textproto.Error
	var pe textproto.ProtocolError
	switch {
	case errors.As(err, &te):
		code := strconv.Itoa(te.Code)
		if m := enhancedRE.FindString(te.Msg); m != "" {
			code += " " + strings.TrimSpace(m)
		}
		return fmt.Errorf("the server answered %s", code)
	case errors.As(err, &pe):
		return errors.New("the server's answer is not SMTP")
	}
	return explain(err)
}

// helloName is this machine's address as RFC 5321 writes one that has no
// name of its own, as a pod has none.
func helloName(a net.Addr) string {
	t, ok := a.(*net.TCPAddr)
	if !ok {
		return "localhost"
	}
	if ip := t.IP.To4(); ip != nil {
		return "[" + ip.String() + "]"
	}
	return "[IPv6:" + t.IP.String() + "]"
}

// login is AUTH PLAIN, or LOGIN on a server without it.
type login struct {
	sec       secrets
	plaintext bool // allowed without TLS
	answers   [][]byte
}

func plainResponse(sec secrets) []byte {
	return []byte("\x00" + sec.username + "\x00" + sec.password)
}

func (l *login) Start(server *smtp.ServerInfo) (string, []byte, error) {
	if !server.TLS && !l.plaintext {
		return "", nil, errors.New("the connection is not protected by TLS")
	}
	offers := func(mech string) bool {
		return slices.ContainsFunc(server.Auth, func(m string) bool { return strings.EqualFold(m, mech) })
	}
	switch {
	case offers("PLAIN"):
		return "PLAIN", plainResponse(l.sec), nil
	case offers("LOGIN"):
		l.answers = [][]byte{[]byte(l.sec.username), []byte(l.sec.password)}
		return "LOGIN", nil, nil
	}
	return "", nil, errors.New("the server offers neither PLAIN nor LOGIN, which are what this rill knows")
}

func (l *login) Next(_ []byte, more bool) ([]byte, error) {
	if !more {
		return nil, nil
	}
	if len(l.answers) == 0 {
		return nil, errors.New("the server asks for more than a username and a password")
	}
	a := l.answers[0]
	l.answers = l.answers[1:]
	return a, nil
}

// send sends one email and returns once the server has accepted it for all
// its recipients. When a server has ended the connection after earlier
// emails, as many do after some number of them, it connects once more:
// nothing of this one was sent then.
func (s *sender) send(ctx context.Context, from string, to []envelopeAddress, data []byte) error {
	s.hide = recipientsRE(to)
	for {
		fresh := s.c == nil
		if fresh {
			if err := s.connect(ctx); err != nil {
				return err
			}
		}
		sent := s.sent
		lost, err := s.try(ctx, from, to, data)
		if lost != nil && !fresh {
			s.log("the connection cannot be used after %d emails: %v: connecting again", sent, lost)
			s.drop()
			continue
		}
		if err == nil {
			s.sent++
		}
		return err
	}
}

// try sends one email. lost, unless it is nil, says why the connection was
// gone before the email was begun.
func (s *sender) try(ctx context.Context, from string, to []envelopeAddress, data []byte) (lost, err error) {
	explain := func(err error) error {
		var te *textproto.Error
		if !errors.As(err, &te) {
			// A connection that failed gets no QUIT: the server would not
			// answer it, and within the content net/smtp writes the
			// content's end before it, so that the server would take a part
			// for the whole email.
			s.drop()
			if ctx.Err() != nil && isTimeout(err) {
				return fmt.Errorf("the node was told to stop, and the server did not take the email within %v after that, or within timeoutMs", s.stopWait)
			}
		}
		return s.explain(err, "timeoutMs", s.cfg.TimeoutMs)
	}
	raw, deadline := s.raw, time.Now().Add(s.cfg.timeout())
	raw.left = maxAnswers
	if err := raw.SetDeadline(deadline); err != nil {
		err = explain(err)
		return err, err
	}
	// When the node is told to stop, the email that is being sent is brought
	// to its end, in the time a pod has for that.
	defer context.AfterFunc(ctx, func() {
		if d := time.Now().Add(s.stopWait); d.Before(deadline) {
			_ = raw.SetDeadline(d)
		}
	})()
	if ok, v := s.c.Extension("SIZE"); ok {
		if limit, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64); err == nil && limit > 0 && int64(len(data)) > limit {
			return nil, fmt.Errorf("the email has %d bytes, and the server takes at most %d", len(data), limit)
		}
	}
	if err := s.c.Mail(from); err != nil {
		var te *textproto.Error
		answered := errors.As(err, &te)
		err = explain(err)
		if !answered || te.Code == 421 {
			lost = err
		}
		return lost, fmt.Errorf("the sender (from): %w", err)
	}
	for _, a := range to {
		if err := s.c.Rcpt(a.addr); err != nil {
			return nil, fmt.Errorf("recipient %s, so this email went to nobody: %w", a.label, explain(err))
		}
	}
	w, err := s.c.Data()
	if err != nil {
		return nil, fmt.Errorf("beginning the content (DATA): %w", explain(err))
	}
	if _, err := w.Write(data); err != nil {
		return nil, fmt.Errorf("sending the email's content: %w", explain(err))
	}
	if err := w.Close(); err != nil {
		var te *textproto.Error
		if errors.As(err, &te) {
			return nil, fmt.Errorf("the server refused the email: %w", explain(err))
		}
		return nil, fmt.Errorf("after the email's content: %w; %w", explain(err), errMaybeSent)
	}
	return nil, nil
}

// close says goodbye, which the server need not answer.
func (s *sender) close() {
	if s.c != nil {
		s.raw.left = maxAnswers
		_ = s.raw.SetDeadline(time.Now().Add(quitTimeout))
		_ = s.c.Quit()
	}
	s.drop()
}

func (s *sender) drop() {
	if s.raw != nil {
		s.raw.Close()
	}
	s.c, s.raw, s.sent = nil, nil, 0
}

// recipientsRE finds the addresses of to, in any case, the longest first.
func recipientsRE(to []envelopeAddress) *regexp.Regexp {
	var list []string
	for _, a := range to {
		list = append(list, regexp.QuoteMeta(a.addr))
	}
	slices.SortFunc(list, func(a, b string) int { return len(b) - len(a) })
	return regexp.MustCompile("(?i)" + strings.Join(list, "|"))
}

func isTimeout(err error) bool {
	var ne net.Error
	return errors.Is(err, context.DeadlineExceeded) || errors.As(err, &ne) && ne.Timeout()
}

// explain says what err means; limit is the name of the timeout that was set.
func (s *sender) explain(err error, limit string, ms int64) error {
	var te *textproto.Error
	var pe textproto.ProtocolError
	var unknown x509.UnknownAuthorityError
	var name x509.HostnameError
	var record tls.RecordHeaderError
	switch {
	case errors.As(err, &te):
		return fmt.Errorf("the server answered %d %s", te.Code, s.snippet(te.Msg))
	case errors.As(err, &pe):
		return fmt.Errorf("the server's answer is not SMTP: %s", s.snippet(string(pe)))
	case isTimeout(err):
		return fmt.Errorf("the server did not answer in time: %d ms (%s) are over", ms, limit)
	case errors.As(err, &unknown):
		return errors.New("the server's certificate is not from an authority this node trusts: for a private one, put its PEM into the credential's key ca")
	case errors.As(err, &name):
		return errors.New("the server's certificate is not for the config's host")
	case errors.As(err, &record):
		return errors.New("the server does not speak TLS on this port: security: starttls is the one for port 587")
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return errors.New("the server closed the connection")
	}
	return err
}

// snippet is the start of text for a message, quoted. All a server says goes
// through it on its way to the log. Secrets are taken out first, so that the
// cut leaves no part of one, and so are the recipients: the log names one by
// its place in the config only.
func (s *sender) snippet(text string) string {
	text = s.scrub.scrub(text)
	if s.hide != nil {
		text = s.hide.ReplaceAllString(text, "***")
	}
	if len(text) > errorSnippet {
		text = strings.ToValidUTF8(text[:errorSnippet], "")
	}
	return strconv.Quote(text)
}
