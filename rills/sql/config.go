package main

import (
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"runnel.stream/runnel/rills/internal/rill"
)

// CredentialsDir is where the shim puts static credentials:
// <dir>/<name>/<key>.
const CredentialsDir = "/runnel/credentials"

// The databases.
const (
	driverPostgres  = "postgres"
	driverMySQL     = "mysql"
	driverSQLServer = "sqlserver"
)

// The modes.
const (
	modeQuery  = "query"
	modeLookup = "lookup"
	modeWrite  = "write"
)

// What write does with a row whose key is there already.
const (
	conflictError  = "error"
	conflictIgnore = "ignore"
	conflictUpdate = "update"
)

// Values of tls.
const (
	tlsDisable    = "disable"
	tlsRequire    = "require"
	tlsVerifyFull = "verify-full"
)

// Defaults and bounds of the config.
const (
	defaultConnectTimeout = 30 * time.Second
	maxConnectTimeoutMs   = 600_000
	maxStatementTimeoutMs = 86_400_000
	defaultBatchSize      = 500
	maxBatchSize          = 10_000
)

type config struct {
	Driver string `json:"driver"`
	Mode   string `json:"mode"`

	Credential string `json:"credential"`
	Host       string `json:"host"` // "" takes the whole connection from the credential's dsn
	Port       int    `json:"port"`
	Database   string `json:"database"`
	User       string `json:"user"`
	TLS        string `json:"tls"`
	// TLSServerName is the name the server's certificate must have; "" is
	// the host.
	TLSServerName string `json:"tlsServerName"`
	// ConnectionParams are session settings made when connecting.
	ConnectionParams map[string]string `json:"connectionParams"`

	Query  string            `json:"query"`
	Params []json.RawMessage `json:"params"` // query: the placeholders' values
	Args   []string          `json:"args"`   // lookup: dot paths of the placeholders' values
	Emit   string            `json:"emit"`   // lookup: rows (default) or merged

	Table      string   `json:"table"`
	Columns    []string `json:"columns"`
	BatchSize  int      `json:"batchSize"`
	OnConflict string   `json:"onConflict"`
	KeyColumns []string `json:"keyColumns"`

	ConnectTimeoutMs   int `json:"connectTimeoutMs"`
	StatementTimeoutMs int `json:"statementTimeoutMs"`
}

var (
	// A credential's name is one path step.
	credRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,252}$`)
	// identRE is what a table, schema or column name may be. PostgreSQL
	// cuts names at 63 bytes, so longer ones are refused.
	identRE = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_$]{0,62}$`)
	// A session setting; PostgreSQL extensions' have a dot.
	settingRE = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_.]{0,62}$`)
)

// check validates c and fills in its defaults.
func (c *config) check() error {
	switch c.Driver {
	case driverPostgres, driverMySQL, driverSQLServer:
	case "":
		return errors.New("config: driver is required: postgres, mysql or sqlserver")
	default:
		return fmt.Errorf("config: driver %q is not postgres, mysql or sqlserver", c.Driver)
	}
	if err := c.checkConnection(); err != nil {
		return err
	}
	if err := c.checkMode(); err != nil {
		return err
	}
	if t := c.StatementTimeoutMs; t < 0 || t > maxStatementTimeoutMs {
		return fmt.Errorf("config: statementTimeoutMs is %d, want 0 to %d", t, maxStatementTimeoutMs)
	}
	return nil
}

func (c *config) checkConnection() error {
	if c.Credential == "" {
		return errors.New("config: credential is required: the static credential with the key password (or dsn)")
	}
	if !credRE.MatchString(c.Credential) {
		return fmt.Errorf("config: credential %q is not a credential name", c.Credential)
	}
	if c.Host == "" {
		if c.Port != 0 || c.Database != "" || c.User != "" {
			return errors.New("config: host is required with port, database or user; leave out all four to connect with the credential's key dsn")
		}
	} else {
		if strings.ContainsAny(c.Host, " \t\r\n,") {
			return fmt.Errorf("config: host %q is not a host name or address", c.Host)
		}
		if c.Database == "" || c.User == "" {
			return errors.New("config: database and user are required with host")
		}
		if c.Port < 0 || c.Port > math.MaxUint16 {
			return fmt.Errorf("config: port is %d, want 1 to 65535", c.Port)
		}
		if c.Port == 0 {
			c.Port = 5432
			switch c.Driver {
			case driverMySQL:
				c.Port = 3306
			case driverSQLServer:
				c.Port = sqlserverPort
			}
		}
	}
	switch c.TLS {
	case "":
		c.TLS = tlsVerifyFull
	case tlsDisable, tlsRequire, tlsVerifyFull:
	default:
		return fmt.Errorf("config: tls %q is not disable, require or verify-full", c.TLS)
	}
	if strings.ContainsAny(c.TLSServerName, " \t\r\n,/") {
		return fmt.Errorf("config: tlsServerName %q is not a host name or address", c.TLSServerName)
	}
	if c.Driver == driverSQLServer {
		if err := c.checkSQLServer(); err != nil {
			return err
		}
	}
	for k, v := range c.ConnectionParams {
		if c.Driver == driverSQLServer {
			break // checked: they are the driver's, not the session's
		}
		if !settingRE.MatchString(k) {
			return fmt.Errorf("config: connectionParams: %q is not a setting's name", k)
		}
		// These are not session settings but who connects, to what and in
		// which protocol: that is the config's, or the dsn's, to say.
		switch strings.ToLower(k) {
		case "user", "database", "dbname", "replication":
			return fmt.Errorf("config: connectionParams.%s: not a session setting; who connects and to which database is set by host, database and user, or by the credential's dsn", k)
		}
		if c.Driver == driverMySQL && strings.ContainsAny(v, "\\\x00") {
			return fmt.Errorf("config: connectionParams.%s: a value may not hold a backslash", k)
		}
	}
	if t := c.ConnectTimeoutMs; t < 0 || t > maxConnectTimeoutMs {
		return fmt.Errorf("config: connectTimeoutMs is %d, want 0 to %d", t, maxConnectTimeoutMs)
	}
	return nil
}

func (c *config) checkMode() error {
	// Fields of another mode are refused when they say something: those
	// with a default (emit, batchSize, onConflict) are left alone, since a
	// form may write it.
	only := func(mode string, fields map[string]bool) error {
		for _, name := range []string{"query", "params", "args", "table", "columns", "keyColumns"} {
			if fields[name] {
				return fmt.Errorf("config: %s is not for mode %s", name, mode)
			}
		}
		return nil
	}
	hasTable := map[string]bool{"table": c.Table != "", "columns": len(c.Columns) > 0, "keyColumns": len(c.KeyColumns) > 0}
	switch c.Mode {
	case modeQuery, modeLookup:
		if strings.TrimSpace(c.Query) == "" {
			return fmt.Errorf("config: query is required in mode %s", c.Mode)
		}
		if c.Mode == modeQuery {
			hasTable["args"] = len(c.Args) > 0
		} else {
			hasTable["params"] = len(c.Params) > 0
		}
		if err := only(c.Mode, hasTable); err != nil {
			return err
		}
	case modeWrite:
		if err := only(c.Mode, map[string]bool{"query": c.Query != "", "params": len(c.Params) > 0, "args": len(c.Args) > 0}); err != nil {
			return err
		}
		return c.checkWrite()
	case "":
		return errors.New("config: mode is required: query, lookup or write")
	default:
		return fmt.Errorf("config: mode %q is not query, lookup or write", c.Mode)
	}
	for i, a := range c.Args {
		if slices.Contains(strings.Split(a, "."), "") {
			return fmt.Errorf("config: args[%d]: path %q is empty or has an empty step", i, a)
		}
	}
	switch c.Emit {
	case "":
		c.Emit = "rows"
	case "rows", "merged":
	default:
		return fmt.Errorf("config: emit %q is not rows or merged", c.Emit)
	}
	return nil
}

func (c *config) checkWrite() error {
	if c.Table == "" {
		return errors.New("config: table is required in mode write")
	}
	parts := strings.Split(c.Table, ".")
	if len(parts) > 2 {
		return fmt.Errorf("config: table %q is not table or schema.table", c.Table)
	}
	for _, p := range parts {
		if !identRE.MatchString(p) {
			return fmt.Errorf("config: table %q: %w", c.Table, errIdent(p))
		}
	}
	for _, l := range []struct {
		name string
		cols []string
	}{{"columns", c.Columns}, {"keyColumns", c.KeyColumns}} {
		if err := checkColumns(l.cols); err != nil {
			return fmt.Errorf("config: %s: %w", l.name, err)
		}
	}
	switch c.OnConflict {
	case "":
		c.OnConflict = conflictError
	case conflictError, conflictIgnore, conflictUpdate:
	default:
		return fmt.Errorf("config: onConflict %q is not error, ignore or update", c.OnConflict)
	}
	if c.OnConflict == conflictUpdate && len(c.KeyColumns) == 0 {
		return errors.New("config: keyColumns is required with onConflict update")
	}
	if c.OnConflict == conflictIgnore && len(c.KeyColumns) == 0 && c.Driver == driverSQLServer {
		return errors.New("config: keyColumns is required with onConflict ignore when the driver is sqlserver")
	}
	if c.OnConflict == conflictError && len(c.KeyColumns) > 0 {
		return errors.New("config: keyColumns is for onConflict ignore or update")
	}
	if len(c.Columns) > 0 {
		if err := checkKeys(c.KeyColumns, c.Columns); err != nil {
			return fmt.Errorf("config: %w", err)
		}
	}
	if c.BatchSize == 0 {
		c.BatchSize = defaultBatchSize
	}
	if c.BatchSize < 0 || c.BatchSize > maxBatchSize {
		return fmt.Errorf("config: batchSize is %d, want 1 to %d", c.BatchSize, maxBatchSize)
	}
	return nil
}

func errIdent(name string) error {
	return fmt.Errorf("%q is not a plain name (letters, digits, _ and $, not starting with a digit, at most 63)", name)
}

// checkColumns checks that every name is a plain identifier, none twice.
func checkColumns(cols []string) error {
	seen := map[string]bool{}
	for _, c := range cols {
		if !identRE.MatchString(c) {
			return errIdent(c)
		}
		if seen[c] {
			return fmt.Errorf("%q is given twice", c)
		}
		seen[c] = true
	}
	return nil
}

// checkKeys checks that every key column is one of the columns written.
func checkKeys(keys, cols []string) error {
	for _, k := range keys {
		if !slices.Contains(cols, k) {
			return fmt.Errorf("keyColumns: %q is not one of the columns written", k)
		}
	}
	return nil
}

func (c *config) connectTimeout() time.Duration {
	if c.ConnectTimeoutMs == 0 {
		return defaultConnectTimeout
	}
	return time.Duration(c.ConnectTimeoutMs) * time.Millisecond
}

// secrets are the credential's values: password or dsn, and ca if it has it.
type secrets struct {
	password string
	dsn      string
	ca       *x509.CertPool
	// The operator's yes to a login without TLS, and to one with TLS to a
	// server that is not checked.
	allowPlaintext, allowUnverifiedTLS bool
	// hosts are the servers a password is for. For a dsn they are read only
	// where they matter: when the config has a tlsServerName, and for SQL
	// Server, which can send a login on to another server; nil when the
	// credential has none.
	hosts *hostList
}

// readSecrets reads the credential's key password, or dsn when the config
// names no host. The password is for the servers in the key hosts only, and
// goes over weaker TLS than verify-full only when a key allows it; a dsn names
// its server itself, and what the config may change is checked where it is
// parsed.
// Errors name the file, never its content.
func (c *config) readSecrets(dir string, log func(string, ...any)) (secrets, error) {
	ca, err := readCA(dir, c.Credential)
	if err != nil {
		return secrets{}, err
	}
	sec := secrets{ca: ca}
	if sec.allowPlaintext, err = readYes(dir, c.Credential, "allowPlaintext"); err != nil {
		return secrets{}, err
	}
	if sec.allowUnverifiedTLS, err = readYes(dir, c.Credential, "allowUnverifiedTLS"); err != nil {
		return secrets{}, err
	}
	if c.Host == "" {
		if sec.dsn, err = readSecret(dir, c.Credential, "dsn"); err != nil {
			return secrets{}, fmt.Errorf("%w; without host in the config the connection comes from the key dsn", err)
		}
		if c.TLSServerName != "" || c.Driver == driverSQLServer {
			if sec.hosts, err = c.readHosts(dir); err != nil {
				return secrets{}, err
			}
			if sec.hosts != nil && sec.hosts.any && c.Driver == driverSQLServer {
				log("WARNING: the key hosts of the credential %s has *: the server in its dsn can send the login on to any other server", c.Credential)
			}
			if sec.hosts != nil && sec.hosts.any && c.TLSServerName != "" {
				log("WARNING: the key hosts of the credential %s has *: whoever edits the Pipeline can choose the name its server's certificate is checked for", c.Credential)
			}
		}
		return sec, nil
	}
	if sec.password, err = readSecret(dir, c.Credential, "password"); err != nil {
		return secrets{}, err
	}
	if sec.hosts, err = c.checkHosts(dir, log); err != nil {
		return secrets{}, err
	}
	if err := c.checkWeakTLS(sec); err != nil {
		return secrets{}, err
	}
	return sec, nil
}

// readSecret reads the credential file name/key, without its last line end.
func readSecret(dir, name, key string) (string, error) {
	b, err := os.ReadFile(filepath.Join(dir, name, key))
	if err != nil {
		var pe *os.PathError
		if errors.As(err, &pe) {
			err = pe.Err
		}
		return "", fmt.Errorf("credential file %s/%s: %v (does the node have the static credential %q?)", name, key, err, name)
	}
	s := strings.TrimRight(string(b), "\r\n")
	if s == "" || strings.ContainsAny(s, "\r\n") {
		return "", fmt.Errorf("credential file %s/%s is empty or holds more than one line", name, key)
	}
	return s, nil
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
	for _, v := range []string{secret, url.QueryEscape(secret), url.PathEscape(secret), url.UserPassword("", secret).String()[1:],
		quoted[1 : len(quoted)-1], string(j[1 : len(j)-1])} {
		if !slices.Contains(s.secrets, v) {
			s.secrets = append(s.secrets, v)
		}
	}
	// Longest first: a password inside the DSN must not break the DSN up.
	slices.SortFunc(s.secrets, func(a, b string) int { return len(b) - len(a) })
}

func (s *scrubber) scrub(text string) string {
	for _, v := range s.secrets {
		text = strings.ReplaceAll(text, v, "***")
	}
	return text
}
