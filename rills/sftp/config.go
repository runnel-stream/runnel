package main

import (
	"errors"
	"fmt"
	"io/fs"
	"math"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"golang.org/x/crypto/ssh"

	"runnel.stream/runnel/rills/internal/rill"
)

// CredentialsDir is where the shim puts static credentials:
// <dir>/<name>/<key>.
const CredentialsDir = "/runnel/credentials"

// The modes.
const (
	modeList  = "list"
	modeRead  = "read"
	modeWrite = "write"
)

// What mode read does with a file it has read.
const (
	afterNone   = "none"
	afterDelete = "delete"
	afterMove   = "move"
)

// Defaults and bounds of the config.
const (
	defaultPort           = 22
	defaultConnectTimeout = 30 * time.Second
	maxConnectTimeoutMs   = 600_000
)

type config struct {
	Mode string `json:"mode"`

	Host             string `json:"host"`
	Port             int    `json:"port"`
	User             string `json:"user"`
	Credential       string `json:"credential"`
	ConnectTimeoutMs int    `json:"connectTimeoutMs"`
	// HostKey is the server's public key, one or more lines.
	HostKey               string `json:"hostKey"`
	InsecureIgnoreHostKey bool   `json:"insecureIgnoreHostKey"`

	Path string `json:"path"` // list: the directory; write: the file

	Recursive bool   `json:"recursive"` // list
	Glob      string `json:"glob"`      // list

	Paths     []string `json:"paths"`     // read; nil: from the input rows
	AfterRead string   `json:"afterRead"` // read
	MoveTo    string   `json:"moveTo"`    // read, with afterRead move

	CreateDirs bool   `json:"createDirs"` // write: of path; read: moveTo
	FileMode   string `json:"fileMode"`   // write: octal permission bits

	// pins are the keys of hostKey, or else of the credential's knownHosts.
	pins []pin
	// operatorPins says that the credential has knownHosts.
	operatorPins bool
	// pinTo is where the user can put the server's key, for a message.
	pinTo string

	perm fs.FileMode // of fileMode
}

var (
	// A credential's name is one path step.
	credRE     = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,252}$`)
	fileModeRE = regexp.MustCompile(`^0?[0-7]{3}$`)
)

// check validates c and fills in its defaults.
func (c *config) check() error {
	if err := c.checkMode(); err != nil {
		return err
	}
	if c.Host == "" {
		return errors.New("config: host is required")
	}
	if strings.ContainsAny(c.Host, " \t\r\n,/@") {
		return fmt.Errorf("config: host %q is not a host name or address", c.Host)
	}
	if c.User == "" {
		return errors.New("config: user is required")
	}
	if c.Port < 0 || c.Port > math.MaxUint16 {
		return fmt.Errorf("config: port is %d, want 1 to 65535", c.Port)
	}
	if c.Port == 0 {
		c.Port = defaultPort
	}
	if c.Credential == "" {
		return errors.New("config: credential is required: the static credential with the key password or privateKey")
	}
	if !credRE.MatchString(c.Credential) {
		return fmt.Errorf("config: credential %q is not a credential name", c.Credential)
	}
	if t := c.ConnectTimeoutMs; t < 0 || t > maxConnectTimeoutMs {
		return fmt.Errorf("config: connectTimeoutMs is %d, want 0 to %d", t, maxConnectTimeoutMs)
	}
	var err error
	if c.pins, err = parsePins(c.HostKey); err != nil {
		return fmt.Errorf("config: hostKey: %w", err)
	}
	if c.InsecureIgnoreHostKey && strings.TrimSpace(c.HostKey) != "" {
		return errors.New("config: insecureIgnoreHostKey would ignore hostKey: leave one of them out")
	}
	return nil
}

func (c *config) checkMode() error {
	// Fields of another mode are refused when they say something; those
	// with a default are left alone, since a form may write it.
	set := []struct {
		name  string
		given bool
		modes []string
	}{
		{"path", c.Path != "", []string{modeList, modeWrite}},
		{"recursive", c.Recursive, []string{modeList}},
		{"glob", c.Glob != "", []string{modeList}},
		{"paths", c.Paths != nil, []string{modeRead}},
		{"afterRead", c.AfterRead != "" && c.AfterRead != afterNone, []string{modeRead}},
		{"moveTo", c.MoveTo != "", []string{modeRead}},
		{"createDirs", c.CreateDirs, []string{modeRead, modeWrite}},
		{"fileMode", c.FileMode != "", []string{modeWrite}},
	}
	switch c.Mode {
	case modeList, modeRead, modeWrite:
	case "":
		return errors.New("config: mode is required: list, read or write")
	default:
		return fmt.Errorf("config: mode %q is not list, read or write", c.Mode)
	}
	for _, f := range set {
		if f.given && !slices.Contains(f.modes, c.Mode) {
			return fmt.Errorf("config: %s is not for mode %s", f.name, c.Mode)
		}
	}
	if c.Mode == modeRead {
		return c.checkRead()
	}
	if c.Path == "" {
		return fmt.Errorf("config: path is required in mode %s", c.Mode)
	}
	if err := checkPath(c.Path); err != nil {
		return fmt.Errorf("config: path %w", err)
	}
	if c.Mode == modeList {
		if _, err := path.Match(c.Glob, ""); err != nil {
			return fmt.Errorf("config: glob %q is not a valid pattern", c.Glob)
		}
		if strings.Contains(c.Glob, "/") {
			return fmt.Errorf("config: glob %q has a /: it is matched with a file's name, not its path", c.Glob)
		}
		return nil
	}
	if b := path.Base(c.Path); strings.HasSuffix(c.Path, "/") || b == "." {
		return fmt.Errorf("config: path %s names a directory, not a file", show(c.Path))
	}
	if c.FileMode != "" {
		if !fileModeRE.MatchString(c.FileMode) {
			return fmt.Errorf("config: fileMode %q is not three octal digits, such as 0640", c.FileMode)
		}
		n, err := strconv.ParseUint(c.FileMode, 8, 32)
		if err != nil {
			return fmt.Errorf("config: fileMode: %w", err)
		}
		c.perm = fs.FileMode(n)
	}
	return nil
}

func (c *config) checkRead() error {
	if c.Paths != nil && len(c.Paths) == 0 {
		return errors.New("config: paths is empty: name files, or leave it out to take them from the input rows")
	}
	for i, p := range c.Paths {
		if err := checkPath(p); err != nil {
			return fmt.Errorf("config: paths[%d] %w", i, err)
		}
	}
	switch c.AfterRead {
	case "":
		c.AfterRead = afterNone
	case afterNone, afterDelete, afterMove:
	default:
		return fmt.Errorf("config: afterRead %q is not none, delete or move", c.AfterRead)
	}
	if c.AfterRead == afterMove && c.MoveTo == "" {
		return errors.New("config: moveTo is required with afterRead move")
	}
	if c.AfterRead != afterMove && c.MoveTo != "" {
		return errors.New("config: moveTo is for afterRead move")
	}
	if c.CreateDirs && c.AfterRead != afterMove {
		return errors.New("config: createDirs in mode read is for afterRead move: it makes moveTo")
	}
	if c.MoveTo != "" {
		if err := checkPath(c.MoveTo); err != nil {
			return fmt.Errorf("config: moveTo %w", err)
		}
	}
	return nil
}

// checkPath refuses paths that lead up. Its errors go on after the name of
// what holds the path and do not quote it.
func checkPath(p string) error {
	switch {
	case p == "":
		return errors.New("is empty")
	case strings.ContainsRune(p, 0):
		return errors.New("has a NUL character")
	case slices.Contains(strings.Split(p, "/"), ".."):
		return errors.New("has a .. segment, which is not allowed")
	}
	return nil
}

// show is a path for a message: as it is when it is plain, else quoted. The
// log cuts long ones, once secrets are out: a cut could leave a part of one.
func show(p string) string {
	if q := strconv.Quote(p); q != `"`+p+`"` || strings.Contains(p, " ") {
		return q
	}
	return p
}

func (c *config) connectTimeout() time.Duration {
	if c.ConnectTimeoutMs == 0 {
		return defaultConnectTimeout
	}
	return time.Duration(c.ConnectTimeoutMs) * time.Millisecond
}

// secrets are the credential's values: a password, a private key, or both.
type secrets struct {
	password string
	key      ssh.Signer // nil: none
}

// readSecrets reads the credential, giving every secret to scrub before it
// is used. It refuses a server the credential is not for, and a config that
// weakens the check of the server's key against the operator's word; the keys
// of knownHosts become c's pins. Errors name the file, never its content.
func (c *config) readSecrets(dir string, scrub *scrubber, log func(string, ...any)) (secrets, error) {
	files := map[string]string{}
	for _, key := range []string{"password", "privateKey", "passphrase", "knownHosts", "hosts", "allowInsecureHostKey"} {
		b, err := os.ReadFile(filepath.Join(dir, c.Credential, key))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			var pe *fs.PathError
			if errors.As(err, &pe) {
				err = pe.Err
			}
			return secrets{}, fmt.Errorf("credential file %s/%s: %v", c.Credential, key, err)
		}
		files[key] = string(b)
		switch key {
		case "password", "privateKey", "passphrase": // the others are no secrets
			scrub.add(string(b))
			scrub.add(strings.TrimRight(string(b), "\r\n"))
		}
	}
	for _, l := range strings.Split(files["privateKey"], "\n") {
		if l = strings.TrimSpace(l); len(l) >= 8 && !strings.HasPrefix(l, "-----") {
			scrub.add(l)
		}
	}
	_, hasPassword := files["password"]
	_, hasKey := files["privateKey"]
	if !hasPassword && !hasKey {
		return secrets{}, fmt.Errorf("the credential %s has neither the key password nor privateKey (does the node have the static credential %q?)",
			c.Credential, c.Credential)
	}
	hosts, ok := files["hosts"]
	if !ok {
		has := "a password"
		switch {
		case hasPassword && hasKey:
			has = "a password and a private key"
		case hasKey:
			has = "a private key"
		}
		return secrets{}, fmt.Errorf("the credential %s has %s and no key hosts, so nothing was sent: add the key hosts to it with the servers the login is for, such as sftp.example.com:22, or * for any server", c.Credential, has)
	}
	anyHost, err := c.checkHosts(hosts)
	if err != nil {
		return secrets{}, err
	}
	if anyHost {
		log("WARNING: the key hosts of the credential %s has *: whoever edits the Pipeline can have its login sent to any server", c.Credential)
	}
	if err := c.checkHostKeySource(files, hasPassword); err != nil {
		return secrets{}, err
	}
	for _, key := range []string{"password", "passphrase"} {
		v, ok := files[key]
		if v = strings.TrimRight(v, "\r\n"); ok && (v == "" || strings.ContainsAny(v, "\r\n")) {
			return secrets{}, fmt.Errorf("credential file %s/%s is empty or holds more than one line", c.Credential, key)
		}
		files[key] = v
	}
	sec := secrets{password: files["password"]}
	if text, ok := files["privateKey"]; ok {
		if sec.key, err = parseKey(text, files["passphrase"]); err != nil {
			return secrets{}, fmt.Errorf("credential file %s/privateKey %w", c.Credential, err)
		}
	}
	if c.operatorPins {
		if c.pins, err = parsePins(files["knownHosts"]); err != nil {
			return secrets{}, fmt.Errorf("credential file %s/knownHosts: %w", c.Credential, err)
		}
	}
	return sec, nil
}

// checkHostKeySource decides whose word on the server's key counts. The
// operator's knownHosts, even one without a key for this server, cannot be
// replaced, added to or turned off by the config. Without it a config that
// names the key, or turns the check off, decides who gets the password, which
// the credential must allow. A private key's login does not show the key, so
// with that alone the config may decide.
func (c *config) checkHostKeySource(files map[string]string, hasPassword bool) error {
	_, c.operatorPins = files["knownHosts"]
	configDecides := !c.operatorPins && (!hasPassword || strings.TrimSpace(files["allowInsecureHostKey"]) == "true")
	if configDecides {
		c.pinTo = "the config's hostKey (or the credential's key knownHosts)"
		return nil
	}
	c.pinTo = "the key knownHosts of the credential " + c.Credential
	field, server := "", ""
	switch {
	case c.InsecureIgnoreHostKey:
		field, server = "insecureIgnoreHostKey", "whatever machine answers"
	case strings.TrimSpace(c.HostKey) != "":
		field, server = "hostKey", "a server whose key the Pipeline names"
	default:
		return nil
	}
	if c.operatorPins {
		return fmt.Errorf("config: %s is set, and the credential %s has the key knownHosts, which alone says what the server's key is, so nothing was sent: leave %s out", field, c.Credential, field)
	}
	return fmt.Errorf("config: %s sends the password to %s, and the credential %s does not allow that, so nothing was sent: "+
		"put the server's key into the credential's key knownHosts, or, if it is meant, give the credential the key allowInsecureHostKey with the text true", field, server, c.Credential)
}

// parseKey reads a private key. Its errors go on after the key's name and
// quote nothing of it.
func parseKey(text, passphrase string) (ssh.Signer, error) {
	key, err := ssh.ParsePrivateKey([]byte(text))
	var locked *ssh.PassphraseMissingError
	if errors.As(err, &locked) {
		if passphrase == "" {
			return nil, errors.New("is encrypted: add its passphrase as the credential's key passphrase")
		}
		if key, err = ssh.ParsePrivateKeyWithPassphrase([]byte(text), []byte(passphrase)); err != nil {
			return nil, errors.New("does not open with the credential's passphrase")
		}
	}
	if err != nil {
		return nil, errors.New("is not a private key in OpenSSH or PEM form")
	}
	switch key.PublicKey().Type() {
	case ssh.InsecureKeyAlgoDSA:
		return nil, errors.New("is a DSA key, which is not supported: use an ed25519 key")
	case ssh.KeyAlgoRSA:
		// Without ssh-rsa, whose signatures use SHA-1.
		as, ok := key.(ssh.AlgorithmSigner)
		if !ok {
			return nil, errors.New("is an RSA key that cannot sign with SHA-2")
		}
		if key, err = ssh.NewSignerWithAlgorithms(as, []string{ssh.KeyAlgoRSASHA256, ssh.KeyAlgoRSASHA512}); err != nil {
			return nil, errors.New("is an RSA key that cannot sign with SHA-2")
		}
	}
	return key, nil
}

// scrubber takes secrets out of a text before it is logged.
type scrubber struct{ secrets []string }

// add makes the scrubber take out s, also as an URL or a quoted string
// writes it.
func (s *scrubber) add(secret string) {
	if secret == "" {
		return
	}
	quoted := strconv.Quote(secret)
	j, _ := rill.Marshal(secret)
	for _, v := range []string{secret, url.QueryEscape(secret), url.PathEscape(secret),
		quoted[1 : len(quoted)-1], string(j[1 : len(j)-1])} {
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
