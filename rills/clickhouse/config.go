package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"net/netip"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// The modes.
const (
	modeQuery = "query"
	modeWrite = "write"
)

// Values of tls.
const (
	tlsDisable    = "disable"
	tlsRequire    = "require"
	tlsVerifyFull = "verify-full"
)

// Defaults and bounds.
const (
	defaultPort           = 8443
	defaultPlainPort      = 8123
	defaultUser           = "default" // the server's own
	defaultConnectTimeout = 30_000
	maxConnectTimeoutMs   = 600_000
	maxStatementTimeoutMs = 86_400_000
	defaultBatchRows      = 100_000
	maxBatchRows          = 1_000_000 // a server makes one block of so many
	defaultBatchBytes     = 16 << 20
	maxBatchBytes         = 64 << 20
	maxRow                = 16 << 20 // bytes of an input row
	maxResultRow          = 64 << 20 // bytes of a row of a result
)

type config struct {
	Mode string `json:"mode"`

	Host       string `json:"host"`
	Port       int    `json:"port"` // 0: the default
	Database   string `json:"database"`
	User       string `json:"user"`
	Credential string `json:"credential"`
	TLS        string `json:"tls"`
	// TLSServerName is the name the server's certificate must have; "" is
	// the host.
	TLSServerName string `json:"tlsServerName"`

	SQL    string                     `json:"sql"`
	Params map[string]json.RawMessage `json:"params"`

	Table      string   `json:"table"`
	Columns    []string `json:"columns"`
	BatchRows  int      `json:"batchRows"`  // 0: the default
	BatchBytes int      `json:"batchBytes"` // 0: the default

	Settings map[string]json.RawMessage `json:"settings"`

	ConnectTimeoutMs   int `json:"connectTimeoutMs"`   // 0: the default
	StatementTimeoutMs int `json:"statementTimeoutMs"` // 0: none

	statement string            // the checked query or INSERT, as it is sent
	params    map[string]string // as the server reads them
	settings  map[string]string
}

var (
	// A credential's name is one path step.
	credRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,252}$`)
	hostRE = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.-]{0,252}$`)
	// identRE is what a database or table may be called: nothing that means
	// something between backticks.
	identRE = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_-]{0,127}$`)
	// columnRE also takes the columns of a Nested one: items.sku.
	columnRE  = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_-]*([.][A-Za-z0-9_-]+)*$`)
	paramRE   = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,62}$`)
	settingRE = regexp.MustCompile(`^[A-Za-z0-9_]{1,64}$`) // a value
)

// settingModes are the settings the config may make, and the mode each is
// for: how values are written and read, and nothing the rill relies on.
var settingModes = map[string]string{
	"date_time_output_format":                    modeQuery,
	"output_format_json_escape_forward_slashes":  modeQuery,
	"output_format_json_named_tuples_as_objects": modeQuery,
	"output_format_json_quote_64bit_floats":      modeQuery,
	"output_format_json_quote_64bit_integers":    modeQuery,
	"output_format_json_quote_decimals":          modeQuery,
	"output_format_json_quote_denormals":         modeQuery,
	"output_format_json_validate_utf8":           modeQuery,
	"date_time_input_format":                     modeWrite,
	"input_format_defaults_for_omitted_fields":   modeWrite,
	"input_format_null_as_default":               modeWrite,
	"input_format_skip_unknown_fields":           modeWrite,
}

// check validates c and fills in its defaults.
func (c *config) check() error {
	switch c.Mode {
	case modeQuery, modeWrite:
	case "":
		return errors.New("config: mode is required: query or write")
	default:
		return fmt.Errorf("config: mode %q is not query or write", c.Mode)
	}
	if err := c.checkConnection(); err != nil {
		return err
	}
	// Fields of the other mode are refused when they say something; a
	// default is left alone, since a form may write it.
	for _, f := range []struct {
		name, mode string
		set        bool
	}{
		{"sql", modeQuery, c.SQL != ""},
		{"params", modeQuery, len(c.Params) > 0},
		{"table", modeWrite, c.Table != ""},
		{"columns", modeWrite, len(c.Columns) > 0},
		{"batchRows", modeWrite, c.BatchRows != 0 && c.BatchRows != defaultBatchRows},
		{"batchBytes", modeWrite, c.BatchBytes != 0 && c.BatchBytes != defaultBatchBytes},
	} {
		if f.set && f.mode != c.Mode {
			return fmt.Errorf("config: %s is for mode %s", f.name, f.mode)
		}
	}
	if err := c.checkSettings(); err != nil {
		return err
	}
	if c.Mode == modeQuery {
		return c.checkQuery()
	}
	return c.checkWrite()
}

func (c *config) checkConnection() error {
	if c.Host == "" {
		return errors.New("config: host is required")
	}
	if !isHost(c.Host) {
		return errors.New("config: host is not a host name or address: leave out https:// and the port, which goes into port")
	}
	if c.Port < 0 || c.Port > math.MaxUint16 {
		return fmt.Errorf("config: port is %d, want 1 to 65535", c.Port)
	}
	switch c.TLS {
	case "":
		c.TLS = tlsVerifyFull
	case tlsDisable, tlsRequire, tlsVerifyFull:
	default:
		return fmt.Errorf("config: tls %q is not disable, require or verify-full", c.TLS)
	}
	if c.Port == 0 {
		c.Port = defaultPort
		if c.TLS == tlsDisable {
			c.Port = defaultPlainPort
		}
	}
	if c.TLSServerName != "" && !isHost(c.TLSServerName) {
		return errors.New("config: tlsServerName is not a host name or address")
	}
	if c.Database != "" && !identRE.MatchString(c.Database) {
		return fmt.Errorf("config: database: %w", errIdent(c.Database))
	}
	if !isHeader(c.User) {
		return errors.New("config: user has a control character or a space at an end")
	}
	if c.Credential != "" && !credRE.MatchString(c.Credential) {
		return fmt.Errorf("config: credential %q is not a credential name", c.Credential)
	}
	if t := c.ConnectTimeoutMs; t < 0 || t > maxConnectTimeoutMs {
		return fmt.Errorf("config: connectTimeoutMs is %d, want 0 to %d", t, maxConnectTimeoutMs)
	}
	if c.ConnectTimeoutMs == 0 {
		c.ConnectTimeoutMs = defaultConnectTimeout
	}
	if t := c.StatementTimeoutMs; t < 0 || t > maxStatementTimeoutMs {
		return fmt.Errorf("config: statementTimeoutMs is %d, want 0 to %d", t, maxStatementTimeoutMs)
	}
	return nil
}

func (c *config) checkSettings() error {
	c.settings = map[string]string{}
	for name, raw := range c.Settings {
		mode, ok := settingModes[name]
		if !ok {
			return fmt.Errorf("config: settings: %q is not one of those that can be set (see the docs); a query's other settings go into its own SETTINGS clause", name)
		}
		if mode != c.Mode {
			return fmt.Errorf("config: settings.%s is for mode %s", name, mode)
		}
		var v any
		_ = json.Unmarshal(raw, &v) // it was read once already
		text := string(raw)
		switch v := v.(type) {
		case string:
			text = v
		case bool:
			text = map[bool]string{false: "0", true: "1"}[v]
		}
		if !settingRE.MatchString(text) {
			return fmt.Errorf("config: settings.%s is not a boolean, a whole number or a word", name)
		}
		c.settings[name] = text
	}
	return nil
}

func (c *config) checkQuery() error {
	if strings.TrimSpace(c.SQL) == "" {
		return errors.New("config: sql is required in mode query")
	}
	text, err := selectText(c.SQL)
	if err != nil {
		return fmt.Errorf("config: sql: %w", err)
	}
	// On a line of its own: the query may end in a comment.
	c.statement = text + "\nFORMAT JSONEachRow"
	c.params = map[string]string{}
	for name, raw := range c.Params {
		if !paramRE.MatchString(name) || name == "_request_body" {
			return fmt.Errorf("config: params: %q is not a parameter's name (letters, digits and _, not starting with a digit)", name)
		}
		if c.params[name], err = paramText(raw); err != nil {
			return fmt.Errorf("config: params.%s: %w", name, err)
		}
	}
	return nil
}

func (c *config) checkWrite() error {
	if c.Table == "" {
		return errors.New("config: table is required in mode write")
	}
	parts := strings.Split(c.Table, ".")
	if len(parts) > 2 {
		return fmt.Errorf("config: table %q is not table or database.table", c.Table)
	}
	if len(parts) == 2 && c.Database != "" && parts[0] != c.Database {
		return errors.New("config: table names another database than database: give it in one of them")
	}
	for i, p := range parts {
		if !identRE.MatchString(p) {
			return fmt.Errorf("config: table: %w", errIdent(p))
		}
		parts[i] = "`" + p + "`"
	}
	cols := make([]string, len(c.Columns))
	for i, col := range c.Columns {
		if len(col) > 256 || !columnRE.MatchString(col) {
			return fmt.Errorf("config: columns: %w", errIdent(col))
		}
		if slices.Contains(c.Columns[:i], col) {
			return fmt.Errorf("config: columns: %q is given twice", col)
		}
		cols[i] = "`" + col + "`"
	}
	if len(parts) == 1 && c.Database != "" {
		parts = []string{"`" + c.Database + "`", parts[0]}
	}
	c.statement = "INSERT INTO " + strings.Join(parts, ".")
	if len(cols) > 0 {
		c.statement += " (" + strings.Join(cols, ", ") + ")"
	}
	c.statement += " FORMAT JSONEachRow"
	for _, n := range []struct {
		name     string
		v        *int
		def, max int
	}{{"batchRows", &c.BatchRows, defaultBatchRows, maxBatchRows}, {"batchBytes", &c.BatchBytes, defaultBatchBytes, maxBatchBytes}} {
		if *n.v < 0 || *n.v > n.max {
			return fmt.Errorf("config: %s is %d, want 1 to %d", n.name, *n.v, n.max)
		}
		if *n.v == 0 {
			*n.v = n.def
		}
	}
	return nil
}

func errIdent(name string) error {
	return fmt.Errorf("%q is not a plain name (letters, digits, _ and -, starting with a letter or _, at most 128)", name)
}

// base is the server's address without a path.
func (c *config) base() string {
	scheme := "https://"
	if c.TLS == tlsDisable {
		scheme = "http://"
	}
	return scheme + c.addr() + "/"
}

func (c *config) addr() string { return net.JoinHostPort(c.Host, strconv.Itoa(c.Port)) }

func (c *config) connectTimeout() time.Duration {
	return time.Duration(c.ConnectTimeoutMs) * time.Millisecond
}

func isHost(s string) bool {
	if ip, err := netip.ParseAddr(s); err == nil {
		return ip.Zone() == ""
	}
	return hostRE.MatchString(s)
}

// isHeader reports whether s arrives as it is in a header, from whose ends
// spaces are taken.
func isHeader(s string) bool {
	return s == strings.Trim(s, " \t") && !strings.ContainsFunc(s, func(r rune) bool { return r < ' ' || r == 0x7f })
}
