package main

import (
	"errors"
	"fmt"
	"net"
	"net/mail"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"runnel.stream/runnel/rills/internal/rowtemplate"
)

const (
	modeEach    = "each"
	modeSummary = "summary"
)

// How the connection is protected.
const (
	securityStartTLS = "starttls"
	securityTLS      = "tls"
	securityNone     = "none"
)

const (
	formatNDJSON = "ndjson"
	formatCSV    = "csv"
)

// Defaults and bounds.
const (
	defaultMaxMessages    = 100
	limitMaxMessages      = 10_000
	defaultConnectTimeout = 30 * time.Second
	defaultTimeout        = 120 * time.Second
	maxTimeoutMs          = 600_000
	maxRecipients         = 100      // of one email; every server takes as many
	maxTemplateRows       = 100      // what {{rows}} holds
	maxBody               = 2 << 20  // bytes of text and html, each
	maxAttachment         = 10 << 20 // bytes of the attached file
	maxHeldRows           = 32 << 20 // bytes of rows held in mode each
	maxRow                = 1 << 20  // bytes of a row in mode each, and of one a template reads
	maxLine               = 10 << 20 // bytes of a row in mode summary
	maxColumns            = 10_000   // of the attached CSV file
)

type attachRows struct {
	Filename string `json:"filename"`
	Format   string `json:"format"` // ndjson (default) or csv
	// EscapeFormulas keeps spreadsheets from running a CSV cell (default
	// true).
	EscapeFormulas *bool `json:"escapeFormulas"`
}

type config struct {
	Host               string `json:"host"`
	Port               int    `json:"port"`     // 0: 465 with security tls, else 587
	Security           string `json:"security"` // starttls (default), tls or none
	AllowPlaintextAuth bool   `json:"allowPlaintextAuth"`
	Credential         string `json:"credential"`

	From    string   `json:"from"`
	To      []string `json:"to"`
	Cc      []string `json:"cc"`
	Bcc     []string `json:"bcc"`
	ReplyTo string   `json:"replyTo"`
	Subject string   `json:"subject"`
	Text    string   `json:"text"`
	HTML    string   `json:"html"`

	Mode          string      `json:"mode"` // each (default) or summary
	SendWhenEmpty bool        `json:"sendWhenEmpty"`
	AttachRows    *attachRows `json:"attachRows"`
	MaxMessages   *int        `json:"maxMessages"`

	ConnectTimeoutMs int64 `json:"connectTimeoutMs"` // 0: the default
	TimeoutMs        int64 `json:"timeoutMs"`        // of one email; 0: the default
}

var (
	// A credential's name is one path step.
	credRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,252}$`)
	hostRE = regexp.MustCompile(`^[A-Za-z0-9_]([A-Za-z0-9._-]{0,252})$`)
)

// emails is a checked config, ready to make emails of rows.
type emails struct {
	cfg         config
	from        *mail.Address
	recipients  []recipient
	replyTo     *addressTemplate // nil: none
	subject     *rowtemplate.Template
	text, html  *rowtemplate.Template // nil: none
	filename    *rowtemplate.Template // nil: no attachment
	roots       []string              // the top-level fields the templates read
	maxMessages int
}

// recipient is an entry of to, cc or bcc.
type recipient struct {
	field string // to, cc or bcc
	label string // to[0]
	t     *addressTemplate
}

func newEmails(cfg config) (*emails, error) {
	m := &emails{cfg: cfg, maxMessages: defaultMaxMessages}
	if err := m.checkConnection(); err != nil {
		return nil, err
	}
	switch m.cfg.Mode {
	case "":
		m.cfg.Mode = modeEach
	case modeEach, modeSummary:
	default:
		return nil, fmt.Errorf("config: mode %q is not each or summary", cfg.Mode)
	}
	if n := cfg.MaxMessages; n != nil {
		if *n < 1 || *n > limitMaxMessages {
			return nil, fmt.Errorf("config: maxMessages is %d, want 1 to %d", *n, limitMaxMessages)
		}
		m.maxMessages = *n
	}
	if err := m.checkMessage(); err != nil {
		return nil, err
	}
	return m, m.checkMode()
}

func (m *emails) checkConnection() error {
	c := &m.cfg
	if c.Host == "" {
		return errors.New("config: host is required: the SMTP server")
	}
	// The host is not quoted: one written as a URL may hold a password.
	if !isHost(c.Host) {
		return errors.New("config: host is not a host name or an IP address (the port has a field of its own)")
	}
	switch c.Security {
	case "":
		c.Security = securityStartTLS
	case securityStartTLS, securityTLS, securityNone:
	default:
		return fmt.Errorf("config: security %q is not starttls, tls or none", c.Security)
	}
	if c.Port < 0 || c.Port > 65535 {
		return fmt.Errorf("config: port is %d, want 1 to 65535", c.Port)
	}
	if c.Port == 0 {
		c.Port = 587
		if c.Security == securityTLS {
			c.Port = 465
		}
	}
	if c.Credential != "" && !credRE.MatchString(c.Credential) {
		return fmt.Errorf("config: credential %q is not a credential name", c.Credential)
	}
	for _, t := range []struct {
		name string
		v    *int64
		def  time.Duration
	}{
		{"connectTimeoutMs", &c.ConnectTimeoutMs, defaultConnectTimeout},
		{"timeoutMs", &c.TimeoutMs, defaultTimeout},
	} {
		if *t.v < 0 || *t.v > maxTimeoutMs {
			return fmt.Errorf("config: %s is %d, want 0 to %d", t.name, *t.v, maxTimeoutMs)
		}
		if *t.v == 0 {
			*t.v = t.def.Milliseconds()
		}
	}
	return nil
}

func (m *emails) checkMessage() error {
	c := &m.cfg
	if c.From == "" {
		return errors.New("config: from is required")
	}
	if strings.Contains(c.From, "{{") {
		return errors.New("config: from is one address, not a template")
	}
	var err error
	if m.from, err = parseAddress(c.From); err != nil {
		return fmt.Errorf("config: from: %v", err)
	}
	for _, l := range []struct {
		field string
		list  []string
	}{{"to", c.To}, {"cc", c.Cc}, {"bcc", c.Bcc}} {
		for i, s := range l.list {
			label := fmt.Sprintf("%s[%d]", l.field, i)
			t, err := m.address(label, s)
			if err != nil {
				return err
			}
			m.recipients = append(m.recipients, recipient{l.field, label, t})
		}
	}
	if len(m.recipients) == 0 {
		return errors.New("config: to is required (or cc or bcc): at least one address")
	}
	if len(m.recipients) > maxRecipients {
		return fmt.Errorf("config: to, cc and bcc have %d addresses, want at most %d: use a mailing list", len(m.recipients), maxRecipients)
	}
	if c.ReplyTo != "" {
		if m.replyTo, err = m.address("replyTo", c.ReplyTo); err != nil {
			return err
		}
	}
	if strings.TrimSpace(c.Subject) == "" {
		return errors.New("config: subject is required")
	}
	if m.subject, err = m.template("subject", c.Subject); err != nil {
		return err
	}
	if m.subject.Fixed() {
		if _, err := checkSubject(c.Subject); err != nil {
			return fmt.Errorf("config: subject: %v", err)
		}
	}
	if strings.TrimSpace(c.Text) == "" && strings.TrimSpace(c.HTML) == "" {
		return errors.New("config: text or html is required, or both")
	}
	if c.Text != "" {
		if m.text, err = m.template("text", c.Text); err != nil {
			return err
		}
	}
	if c.HTML != "" {
		if m.html, err = m.template("html", c.HTML); err != nil {
			return err
		}
	}
	if a := c.AttachRows; a != nil {
		switch a.Format {
		case "":
			a.Format = formatNDJSON
		case formatNDJSON, formatCSV:
		default:
			return fmt.Errorf("config: attachRows.format %q is not ndjson or csv", a.Format)
		}
		if a.EscapeFormulas != nil && !*a.EscapeFormulas && a.Format != formatCSV {
			return errors.New("config: attachRows.escapeFormulas is for format csv")
		}
		if a.Filename == "" {
			a.Filename = "rows." + a.Format
		}
		if m.filename, err = m.template("attachRows.filename", a.Filename); err != nil {
			return err
		}
		if m.filename.Fixed() {
			if err := checkFilename(a.Filename); err != nil {
				return fmt.Errorf("config: attachRows.filename: %v", err)
			}
		}
	}
	return nil
}

// template parses the template s of the config's field name.
func (m *emails) template(name, s string) (*rowtemplate.Template, error) {
	t, err := rowtemplate.Parse(s)
	if err != nil {
		return nil, fmt.Errorf("config: %s: %v", name, err)
	}
	m.roots = append(m.roots, t.Roots()...)
	return t, nil
}

func (m *emails) checkMode() error {
	c := &m.cfg
	if c.Mode == modeEach {
		if c.SendWhenEmpty {
			return errors.New("config: sendWhenEmpty is for mode summary")
		}
		if c.AttachRows != nil {
			return errors.New("config: attachRows is for mode summary")
		}
		return nil
	}
	// The default is left alone, since a form may write it.
	if m.maxMessages != defaultMaxMessages {
		return errors.New("config: maxMessages is for mode each: mode summary sends one email")
	}
	for _, r := range m.roots {
		if !slices.Contains([]string{"count", "first", "last", "rows"}, r) {
			return fmt.Errorf("config: {{%s}}: the templates of mode summary read count, first, last and rows ({{last.%s}})", r, r)
		}
		if (r == "first" || r == "last") && c.SendWhenEmpty {
			return fmt.Errorf("config: {{%s}}: an empty input has no such row: with sendWhenEmpty the templates read count and rows only", r)
		}
	}
	return nil
}

func isHost(s string) bool { return hostRE.MatchString(s) || net.ParseIP(s) != nil }

// sameHost is host in one way of writing, to compare it.
func sameHost(host string) string {
	if ip := net.ParseIP(host); ip != nil {
		return ip.String()
	}
	return strings.ToLower(strings.TrimSuffix(host, "."))
}

func (c *config) addr() string { return net.JoinHostPort(c.Host, strconv.Itoa(c.Port)) }

func (c *config) connectTimeout() time.Duration {
	return time.Duration(c.ConnectTimeoutMs) * time.Millisecond
}

func (c *config) timeout() time.Duration { return time.Duration(c.TimeoutMs) * time.Millisecond }
