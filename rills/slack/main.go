// Command slack is the slack rill: it posts a message to Slack for each
// input row, or one at the end of the input, and passes the rows on. It
// authenticates with a bot token or an incoming webhook.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"runnel.stream/runnel/rills/internal/rill"
	"runnel.stream/runnel/rills/internal/rowtemplate"
)

// CredentialsDir is where the shim puts static credentials:
// <dir>/<name>/<key>.
const CredentialsDir = "/runnel/credentials"

// Defaults and bounds.
const (
	defaultRetries = 5
	maxRetries     = 20
	requestTimeout = 30 * time.Second
	maxRetryWait   = 30 * time.Second
	maxRetryAfter  = 60 * time.Second
	maxResponse    = 1 << 20
	errorSnippet   = 200 // bytes of an answer shown
)

const (
	modeEach    = "each"
	modeSummary = "summary"
)

type config struct {
	Mode          string          `json:"mode"` // each (default) or summary
	Credential    string          `json:"credential"`
	Channel       string          `json:"channel"`
	Text          string          `json:"text"`
	Blocks        json.RawMessage `json:"blocks"`
	ThreadKey     string          `json:"threadKey"`
	SendWhenEmpty bool            `json:"sendWhenEmpty"`
	MaxRetries    *int            `json:"maxRetries"`
}

// options are what main fixes and tests change.
type options struct {
	configPath     string
	credentialsDir string
	retryWait      time.Duration     // the first wait before a retry; doubles
	timeout        time.Duration     // of one try; 0: requestTimeout
	transport      http.RoundTripper // nil: http.DefaultTransport
}

func main() {
	rill.CleanStart()
	ctx, stop := rill.SignalContext()
	code := run(ctx, options{configPath: rill.ConfigPath, credentialsDir: CredentialsDir, retryWait: time.Second},
		os.Stdin, os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

func run(ctx context.Context, o options, stdin io.Reader, stdout, stderr io.Writer) int {
	scrub := &scrubber{}
	log := func(format string, args ...any) {
		// One line, without secrets.
		text := strings.Join(strings.Fields(fmt.Sprintf(format, args...)), " ")
		fmt.Fprintf(stderr, "slack: %s\n", scrub.clean(text))
	}
	if err := work(ctx, o, scrub, log, stdin, stdout); err != nil {
		if ctx.Err() != nil {
			return 0 // stopped
		}
		log("%v", err)
		return 1
	}
	return 0
}

// A credential's name is one path step.
var credRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,252}$`)

// messages is a checked config, ready to make messages of rows.
type messages struct {
	cfg     config
	text    *rowtemplate.Template
	blocks  *rowtemplate.JSON     // nil: none
	thread  *rowtemplate.Template // nil: no threads
	roots   []string              // the top-level fields the templates read
	retries int
}

func newMessages(cfg config) (*messages, error) {
	m := &messages{cfg: cfg, retries: defaultRetries}
	switch cfg.Mode {
	case "", modeEach, modeSummary:
	default:
		return nil, fmt.Errorf("config: mode %q is not each or summary", cfg.Mode)
	}
	if !credRE.MatchString(cfg.Credential) {
		return nil, fmt.Errorf("config: credential %q is not a credential name", cfg.Credential)
	}
	if strings.Contains(cfg.Channel, "{{") {
		return nil, errors.New("config: channel is one channel, not a template")
	}
	if strings.TrimSpace(cfg.Text) == "" {
		return nil, errors.New("config: text is required (with blocks, it is what notifications show)")
	}
	var err error
	if m.text, err = rowtemplate.Parse(cfg.Text); err != nil {
		return nil, fmt.Errorf("config: text: %v", err)
	}
	m.roots = append(m.roots, m.text.Roots()...)
	if len(cfg.Blocks) > 0 && string(cfg.Blocks) != "null" {
		var list []map[string]json.RawMessage
		if json.Unmarshal(cfg.Blocks, &list) != nil || len(list) == 0 {
			return nil, errors.New("config: blocks must be an array of Block Kit blocks, at least one")
		}
		if m.blocks, err = rowtemplate.ParseJSON(cfg.Blocks, escapeBlocks); err != nil {
			return nil, fmt.Errorf("config: blocks: %v", err)
		}
		m.roots = append(m.roots, m.blocks.Roots()...)
	}
	if cfg.ThreadKey != "" {
		if cfg.Mode == modeSummary {
			return nil, errors.New("config: threadKey is for mode each: mode summary sends one message")
		}
		if m.thread, err = rowtemplate.Parse(cfg.ThreadKey); err != nil {
			return nil, fmt.Errorf("config: threadKey: %v", err)
		}
		m.roots = append(m.roots, m.thread.Roots()...)
	}
	if cfg.Mode == modeSummary {
		for _, r := range m.roots {
			if r != "count" && r != "first" && r != "last" {
				return nil, fmt.Errorf("config: {{%s}}: the templates of mode summary read count, first and last ({{last.%s}})", r, r)
			}
			if r != "count" && cfg.SendWhenEmpty {
				return nil, fmt.Errorf("config: {{%s}}: an empty input has no such row: with sendWhenEmpty the templates read count only", r)
			}
		}
	} else if cfg.SendWhenEmpty {
		return nil, errors.New("config: sendWhenEmpty is for mode summary")
	}
	if r := cfg.MaxRetries; r != nil {
		if *r < 0 || *r > maxRetries {
			return nil, fmt.Errorf("config: maxRetries is %d, want 0 to %d", *r, maxRetries)
		}
		m.retries = *r
	}
	return m, nil
}

// escape writes the characters Slack reads as control characters as text,
// so that a value of a row cannot mention a channel (<!channel>) or make a
// link.
var escape = strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;").Replace

// escapeBlocks escapes values in the text of mrkdwn text objects. Other
// strings (plain text, URLs, ids) are taken as they are.
func escapeBlocks(object map[string]any, key string) rowtemplate.Escaper {
	if object["type"] == "mrkdwn" && key == "text" {
		return escape
	}
	return nil
}

// make is the message of row, without its thread.
func (m *messages) make(row any) (payload, error) {
	var p payload
	var err error
	if p.Text, err = m.text.Render(row, escape); err != nil {
		return p, fmt.Errorf("text: %v", err)
	}
	if m.blocks != nil {
		if p.Blocks, err = m.blocks.Render(row); err != nil {
			return p, fmt.Errorf("blocks: %v", err)
		}
	}
	return p, nil
}

func work(ctx context.Context, o options, scrub *scrubber, log func(string, ...any), stdin io.Reader, stdout io.Writer) error {
	var cfg config
	// The author of a Pipeline sets the environment: it must not choose the
	// authorities a login is trusted to.
	if err := rill.DropAuthorityEnv(); err != nil {
		return err
	}
	if err := rill.ReadConfig(o.configPath, &cfg); err != nil {
		return err
	}
	m, err := newMessages(cfg)
	if err != nil {
		return err
	}
	key, err := findKey(o.credentialsDir, cfg.Credential)
	if err != nil {
		return err
	}
	timeout := o.timeout
	if timeout == 0 {
		timeout = requestTimeout
	}
	s := &sender{dir: o.credentialsDir, credential: cfg.Credential, key: key, retries: m.retries, retryWait: o.retryWait, scrub: scrub, log: log,
		http: &http.Client{Timeout: timeout, Transport: o.transport,
			// Slack does not redirect a post; a redirect is a failure.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	if _, err := s.secret(); err != nil {
		return err
	}
	channel := cfg.Channel
	if key == keyToken {
		if channel == "" {
			return fmt.Errorf("config: channel is required with the credential's key %s", keyToken)
		}
	} else {
		if m.thread != nil {
			return fmt.Errorf("config: threadKey needs the credential's key %s: a webhook does not tell which message it posted", keyToken)
		}
		if channel != "" {
			log("config: channel is not used: the credential is a webhook, which posts to its own channel")
			channel = ""
		}
	}
	w := bufio.NewWriterSize(stdout, 64<<10)
	if cfg.Mode == modeSummary {
		err = m.summary(ctx, s, channel, stdin, w)
	} else {
		err = m.each(ctx, s, channel, stdin, w)
	}
	if ferr := w.Flush(); err == nil {
		err = ferr
	}
	return err
}

// each sends a message for each row and passes the row on once Slack has
// accepted it.
func (m *messages) each(ctx context.Context, s *sender, channel string, stdin io.Reader, w *bufio.Writer) error {
	threads := map[string]string{} // by key: the ts of the first message
	n := 0
	one := func(line []byte) error {
		var row any
		if len(m.roots) > 0 {
			var err error
			if row, err = rowtemplate.ParseRow(line); err != nil {
				return err
			}
		}
		p, err := m.make(row)
		if err != nil {
			return err
		}
		p.Channel = channel
		var key string
		if m.thread != nil {
			if key, err = m.thread.Render(row, nil); err != nil {
				return fmt.Errorf("threadKey: %v", err)
			}
			p.ThreadTS = threads[key]
		}
		ts, err := s.send(ctx, p)
		if err != nil {
			return err
		}
		if m.thread != nil && p.ThreadTS == "" {
			threads[key] = ts
		}
		_, err = w.Write(line)
		return err
	}
	return rill.Lines(ctx, stdin, w.Flush, func(line []byte) error {
		n++
		if err := one(line); err != nil {
			return fmt.Errorf("line %d: %w", n, err)
		}
		return nil
	})
}

// summary passes the rows on and sends one message after the last.
func (m *messages) summary(ctx context.Context, s *sender, channel string, stdin io.Reader, w *bufio.Writer) error {
	n := 0
	var first any
	var last []byte
	err := rill.Lines(ctx, stdin, w.Flush, func(line []byte) error {
		n++
		if n == 1 && slices.Contains(m.roots, "first") {
			var err error
			if first, err = rowtemplate.ParseRow(line); err != nil {
				return fmt.Errorf("line 1: %v", err)
			}
		}
		last = line
		_, err := w.Write(line)
		return err
	})
	if err != nil {
		return err
	}
	if ctx.Err() != nil {
		return ctx.Err() // stopped: the input may have more rows
	}
	if n == 0 && !m.cfg.SendWhenEmpty {
		return nil
	}
	if err := w.Flush(); err != nil {
		return err
	}
	row := map[string]any{"count": json.Number(strconv.Itoa(n)), "first": first}
	if slices.Contains(m.roots, "last") {
		if row["last"], err = rowtemplate.ParseRow(last); err != nil {
			return fmt.Errorf("line %d: %v", n, err)
		}
	}
	p, err := m.make(row)
	if err != nil {
		return err
	}
	p.Channel = channel
	_, err = s.send(ctx, p)
	return err
}
