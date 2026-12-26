package main

import (
	"bytes"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"

	"runnel.stream/runnel/rills/internal/rill"
)

// credentialsDir is where the shim puts static credentials:
// <dir>/<name>/<key>.
const credentialsDir = "/runnel/credentials"

// secrets are the static credential's values that this config uses.
type secrets struct {
	password string
	ca       []byte // PEM; nil without the key
	gitToken string // "" without the key
}

// readSecrets reads what c needs of its credential. Errors name the file,
// never its content.
func (c *config) readSecrets(dir string) (secrets, error) {
	var s secrets
	if c.Credential == "" {
		return s, nil
	}
	var err error
	if c.Target.Type == typePostgres {
		if s.password, err = readSecret(dir, c.Credential, "password"); err != nil {
			return secrets{}, explainMissing(err, c.Credential)
		}
		if s.ca, err = readCA(dir, c.Credential); err != nil {
			return secrets{}, err
		}
	}
	if c.Project.Git != nil {
		s.gitToken, err = readSecret(dir, c.Credential, "gitToken")
		// A public repository needs none, and the password is what the
		// credential is for then.
		if errors.Is(err, fs.ErrNotExist) && c.Target.Type == typePostgres {
			err = nil
		}
		if err != nil {
			return secrets{}, explainMissing(err, c.Credential)
		}
	}
	return s, nil
}

func explainMissing(err error, name string) error {
	if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return fmt.Errorf("%w (does the node have the static credential %q, with this key?)", err, name)
}

// readFile reads the credential file name/key.
func readFile(dir, name, key string) ([]byte, error) {
	b, err := os.ReadFile(filepath.Join(dir, name, key))
	var pe *fs.PathError
	if errors.As(err, &pe) {
		err = pe.Err
	}
	if err != nil {
		return nil, fmt.Errorf("credential file %s/%s: %w", name, key, err)
	}
	return b, nil
}

// readSecret reads the credential file name/key, without its last line end.
func readSecret(dir, name, key string) (string, error) {
	b, err := readFile(dir, name, key)
	if err != nil {
		return "", err
	}
	s := strings.TrimRight(string(b), "\r\n")
	if s == "" || strings.ContainsAny(s, "\r\n\x00") {
		return "", fmt.Errorf("credential file %s/%s is empty, or holds more than one line or a zero byte", name, key)
	}
	return s, nil
}

// readCA reads the credential's key ca, one or more PEM certificates; nil
// when the credential has none. It is as strict as the sql rill: libpq
// passes over what it cannot read, and a CA left out would show up only as a
// server that is not trusted.
func readCA(dir, name string) ([]byte, error) {
	b, err := readFile(dir, name, "ca")
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	n, begins := 0, bytes.Count(b, []byte("-----BEGIN"))
	for rest := b; ; n++ {
		var block *pem.Block
		if block, rest = pem.Decode(rest); block == nil {
			break
		}
		if _, err := x509.ParseCertificate(block.Bytes); block.Type != "CERTIFICATE" || err != nil {
			n = -1
			break
		}
	}
	if n < 1 || n != begins {
		return nil, fmt.Errorf("credential file %s/ca: the key ca is not one or more certificates in PEM (-----BEGIN CERTIFICATE-----), and nothing else", name)
	}
	return b, nil
}

// gitAuth is the Authorization header of a git token. A token with a colon
// is a user and a password.
func gitAuth(token string) (header, encoded string) {
	if !strings.Contains(token, ":") {
		token = "x-access-token:" + token // GitHub's name; GitLab takes any
	}
	encoded = base64.StdEncoding.EncodeToString([]byte(token))
	return "Authorization: Basic " + encoded, encoded
}

// scrubber takes secrets out of a text before it is logged or written.
type scrubber struct{ secrets []string }

func newScrubber(s secrets) *scrubber {
	sc := &scrubber{}
	sc.add(s.password)
	if s.gitToken != "" {
		_, encoded := gitAuth(s.gitToken)
		sc.add(encoded)
		sc.add(s.gitToken)
		if _, password, ok := strings.Cut(s.gitToken, ":"); ok {
			sc.add(password)
		}
	}
	for line := range strings.Lines(string(s.ca)) {
		if line = strings.TrimSpace(line); len(line) >= 16 && !strings.HasPrefix(line, "-----") {
			sc.add(line)
		}
	}
	return sc
}

// add makes the scrubber take out s, also as a URL, a quoted string or
// Python's JSON writes it.
func (s *scrubber) add(secret string) {
	if secret == "" {
		return
	}
	quoted, ascii := strconv.Quote(secret), strconv.QuoteToASCII(secret)
	j, _ := rill.Marshal(secret)
	h, _ := json.Marshal(secret)
	for _, v := range []string{secret, url.QueryEscape(secret), url.PathEscape(secret), url.UserPassword("", secret).String()[1:],
		quoted[1 : len(quoted)-1], ascii[1 : len(ascii)-1], string(j[1 : len(j)-1]), string(h[1 : len(h)-1])} {
		if !slices.Contains(s.secrets, v) {
			s.secrets = append(s.secrets, v)
		}
	}
	// Longest first: a secret inside another must not break that one up.
	slices.SortFunc(s.secrets, func(a, b string) int { return len(b) - len(a) })
}

func (s *scrubber) scrub(text string) string {
	for _, v := range s.secrets {
		text = strings.ReplaceAll(text, v, "***")
	}
	return text
}

// maxLine is the most of one line that a lineWriter holds back.
const maxLine = 1 << 20

// lineWriter passes text on to w line by line, scrubbed, so that a secret
// split over two writes is found.
type lineWriter struct {
	w     io.Writer
	scrub *scrubber

	mu   sync.Mutex
	buf  []byte
	stop bool   // after interrupted
	held string // the traceback so far, after interrupted
}

func (l *lineWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.buf = append(l.buf, p...)
	if i := bytes.LastIndexByte(l.buf, '\n'); i >= 0 {
		if err := l.pass(l.scrub.scrub(string(l.buf[:i+1]))); err != nil {
			return 0, err
		}
		l.buf = append(l.buf[:0], l.buf[i+1:]...)
	}
	if len(l.buf) > maxLine {
		// The start of a secret may be at the end: that much stays.
		text, keep := l.scrub.scrub(string(l.buf)), 0
		if len(l.scrub.secrets) > 0 {
			keep = min(len(l.scrub.secrets[0])-1, len(text))
		}
		if err := l.pass(text[:len(text)-keep]); err != nil {
			return 0, err
		}
		l.buf = append(l.buf[:0], text[len(text)-keep:]...)
	}
	return len(p), nil
}

// interrupted makes the writer leave out the traceback with which Python
// tells of the interrupt. A traceback of anything else still goes through.
func (l *lineWriter) interrupted() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.stop = true
}

// pass writes scrubbed text to w, but for the interrupt's traceback.
func (l *lineWriter) pass(text string) error {
	if !l.stop {
		_, err := io.WriteString(l.w, text)
		return err
	}
	var out strings.Builder
	for line := range strings.Lines(text) {
		bare := strings.TrimRight(line, "\r\n")
		switch {
		case l.held != "" && bare == "KeyboardInterrupt":
			l.held = ""
			continue
		case l.held != "" && len(l.held) < maxLine && (bare == "" || bare[0] == ' '):
			l.held += line
			continue
		}
		out.WriteString(l.held)
		l.held = ""
		if strings.HasSuffix(bare, "Traceback (most recent call last):") {
			l.held = line
			continue
		}
		out.WriteString(line)
	}
	_, err := io.WriteString(l.w, out.String())
	return err
}

// line writes a whole line of the runner's own. What is held back stays.
func (l *lineWriter) line(text string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	_, _ = io.WriteString(l.w, l.scrub.scrub(text)+"\n")
}

// flush passes on a last line that has no end, and ends it.
func (l *lineWriter) flush() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.buf) > 0 {
		_ = l.pass(l.scrub.scrub(string(l.buf)) + "\n")
		l.buf = nil
	}
	_, _ = io.WriteString(l.w, l.held)
	l.held = ""
}
