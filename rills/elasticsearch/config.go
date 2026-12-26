package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	modeSearch = "search"
	modeBulk   = "bulk"
)

// What a bulk request does with a document.
const (
	opIndex  = "index"
	opCreate = "create"
	opUpdate = "update"
	opDelete = "delete"
)

// The values of onError and onConflict.
const (
	fail = "fail"
	skip = "skip"
)

const refreshWaitFor = "wait_for"

// Defaults and bounds.
const (
	defaultConnectTimeoutMs = 30_000
	defaultRequestTimeoutMs = 60_000
	limitTimeoutMs          = 600_000
	defaultPageSize         = 1000
	limitPageSize           = 10_000 // the servers' own (index.max_result_window)
	defaultKeepAlive        = 5      // minutes
	limitKeepAlive          = 60
	defaultBatchRows        = 1000
	limitBatchRows          = 10_000
	defaultBatchBytes       = 5 << 20
	limitBatchBytes         = 32 << 20 // a server refuses requests over 100 MiB by default
	maxIndex                = 2000     // characters: a server takes a request line of 4 KiB
	maxRow                  = 16 << 20 // bytes of an input row
	maxID                   = 512      // bytes of a document's _id, the servers' limit
)

type config struct {
	Mode       string `json:"mode"`
	URL        string `json:"url"`
	Index      string `json:"index"`
	Credential string `json:"credential"`

	AllowPlaintextAuth bool  `json:"allowPlaintextAuth"`
	ConnectTimeoutMs   int64 `json:"connectTimeoutMs"` // 0: the default
	RequestTimeoutMs   int64 `json:"requestTimeoutMs"` // 0: the default
	TimeoutMs          int64 `json:"timeoutMs"`        // of the whole node; 0: none

	// Mode search.
	Query    json.RawMessage `json:"query"`
	Sort     json.RawMessage `json:"sort"`
	Source   []string        `json:"source"`
	PageSize int             `json:"pageSize"` // 0: the default
	MaxRows  int64           `json:"maxRows"`  // 0: none
	Limit    int64           `json:"limit"`    // 0: none
	Flatten  bool            `json:"flatten"`
	// ScrollKeepAliveMinutes is how long the server keeps the scroll between
	// two pages; 0: the default.
	ScrollKeepAliveMinutes int `json:"scrollKeepAliveMinutes"`

	// Mode bulk.
	Op            string          `json:"op"`
	IDField       string          `json:"idField"`
	RemoveIDField bool            `json:"removeIdField"`
	RoutingField  string          `json:"routingField"`
	Upsert        bool            `json:"upsert"`
	BatchRows     int             `json:"batchRows"`  // 0: the default
	BatchBytes    int             `json:"batchBytes"` // 0: the default
	OnError       string          `json:"onError"`
	OnConflict    string          `json:"onConflict"`
	Refresh       json.RawMessage `json:"refresh"` // false or "wait_for"

	base     string // the checked url, without a / at its end
	hostPort string // the server's, always with a port
	tls      bool
	waitFor  bool     // refresh is wait_for
	idPath   []string // of idField; nil: none
	routing  []string // of routingField; nil: none
}

var (
	// A credential's name is one path step.
	credRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,252}$`)
	hostRE = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9._-]{0,252}$`)
	pathRE = regexp.MustCompile(`^(/[A-Za-z0-9._~-]+)*$`)
	// An index begins with none of _ - +, so that it is never one of the
	// server's own endpoints, such as _all or _search, and has no character
	// that ends a path segment.
	indexRE = regexp.MustCompile(`^[A-Za-z0-9.][A-Za-z0-9._-]{0,254}$`)
	// A pattern may have wildcards, and - before it, which leaves out.
	patternRE = regexp.MustCompile(`^-?[A-Za-z0-9.*][A-Za-z0-9._*-]{0,254}$`)
)

func (c *config) check() error {
	switch c.Mode {
	case modeSearch, modeBulk:
	case "":
		return errors.New("config: mode is required: search or bulk")
	default:
		return fmt.Errorf("config: mode %q is not search or bulk", c.Mode)
	}
	if err := c.checkURL(); err != nil {
		return err
	}
	if err := c.checkIndex(); err != nil {
		return err
	}
	if c.Credential != "" && !credRE.MatchString(c.Credential) {
		return fmt.Errorf("config: credential %q is not a credential name", c.Credential)
	}
	for _, n := range []struct {
		name          string
		v             *int64
		def, min, max int64
	}{
		{"connectTimeoutMs", &c.ConnectTimeoutMs, defaultConnectTimeoutMs, 0, limitTimeoutMs},
		{"requestTimeoutMs", &c.RequestTimeoutMs, defaultRequestTimeoutMs, 0, limitTimeoutMs},
		{"timeoutMs", &c.TimeoutMs, 0, 0, int64(365 * 24 * time.Hour / time.Millisecond)},
		{"maxRows", &c.MaxRows, 0, 0, 1 << 53},
		{"limit", &c.Limit, 0, 0, 1 << 53},
	} {
		if *n.v < n.min || *n.v > n.max {
			return fmt.Errorf("config: %s is %d, want %d to %d", n.name, *n.v, n.min, n.max)
		}
		if *n.v == 0 {
			*n.v = n.def
		}
	}
	for _, n := range []struct {
		name     string
		v        *int
		def, max int
	}{
		{"pageSize", &c.PageSize, defaultPageSize, limitPageSize},
		{"scrollKeepAliveMinutes", &c.ScrollKeepAliveMinutes, defaultKeepAlive, limitKeepAlive},
		{"batchRows", &c.BatchRows, defaultBatchRows, limitBatchRows},
		{"batchBytes", &c.BatchBytes, defaultBatchBytes, limitBatchBytes},
	} {
		if *n.v < 0 || *n.v > n.max {
			return fmt.Errorf("config: %s is %d, want 1 to %d", n.name, *n.v, n.max)
		}
		if *n.v == 0 {
			*n.v = n.def
		}
	}
	if err := c.checkOtherMode(); err != nil {
		return err
	}
	if c.Mode == modeSearch {
		return c.checkSearch()
	}
	return c.checkBulk()
}

// checkOtherMode refuses fields of the mode that is not used. A default is
// left alone, since a form may write it.
func (c *config) checkOtherMode() error {
	for _, f := range []struct {
		name, mode string
		set        bool
	}{
		{"query", modeSearch, isSet(c.Query)},
		{"sort", modeSearch, isSet(c.Sort)},
		{"source", modeSearch, len(c.Source) > 0},
		{"pageSize", modeSearch, c.PageSize != defaultPageSize},
		{"maxRows", modeSearch, c.MaxRows != 0},
		{"limit", modeSearch, c.Limit != 0},
		{"flatten", modeSearch, c.Flatten},
		{"scrollKeepAliveMinutes", modeSearch, c.ScrollKeepAliveMinutes != defaultKeepAlive},
		{"op", modeBulk, c.Op != "" && c.Op != opIndex},
		{"idField", modeBulk, c.IDField != ""},
		{"removeIdField", modeBulk, c.RemoveIDField},
		{"routingField", modeBulk, c.RoutingField != ""},
		{"upsert", modeBulk, c.Upsert},
		{"batchRows", modeBulk, c.BatchRows != defaultBatchRows},
		{"batchBytes", modeBulk, c.BatchBytes != defaultBatchBytes},
		{"onError", modeBulk, c.OnError != "" && c.OnError != fail},
		{"onConflict", modeBulk, c.OnConflict != "" && c.OnConflict != fail},
		{"refresh", modeBulk, isSet(c.Refresh) && string(c.Refresh) != "false"},
	} {
		if f.set && f.mode != c.Mode {
			return fmt.Errorf("config: %s is for mode %s", f.name, f.mode)
		}
	}
	return nil
}

func isSet(raw json.RawMessage) bool { return len(raw) > 0 && string(raw) != "null" }

// checkURL does not quote the url in its errors: it may hold a password.
func (c *config) checkURL() error {
	if c.URL == "" {
		return errors.New("config: url is required, such as https://search.example.com:9200")
	}
	u, err := url.Parse(c.URL)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") {
		return errors.New("config: url is not an https:// or http:// URL")
	}
	if u.User != nil {
		return errors.New("config: url holds a login: put it into a static credential, whose name goes into credential")
	}
	if u.RawQuery != "" || u.ForceQuery || strings.Contains(c.URL, "#") {
		return errors.New("config: url has a query or a fragment: give the server only, and the index in index")
	}
	host, port := u.Hostname(), u.Port()
	c.tls = u.Scheme == "https"
	if port == "" {
		port = "80"
		if c.tls {
			port = "443"
		}
	}
	addr, ok := hostPort(net.JoinHostPort(host, port))
	if !ok {
		return errors.New("config: url has no host name or IP address with a port from 1 to 65535")
	}
	path := strings.TrimRight(u.EscapedPath(), "/")
	if !pathRE.MatchString(path) {
		return errors.New("config: the path of url may have letters, digits and . _ ~ - only")
	}
	for _, step := range strings.Split(path, "/") {
		if step == "." || step == ".." {
			return errors.New("config: the path of url has a step . or ..")
		}
	}
	c.hostPort = addr
	c.base = u.Scheme + "://" + addr + path
	return nil
}

// hostPort is s, a host:port, in one way of writing, to compare it.
func hostPort(s string) (string, bool) {
	host, port, err := net.SplitHostPort(s)
	n, perr := strconv.ParseUint(port, 10, 16)
	if err != nil || perr != nil || n == 0 {
		return "", false
	}
	if ip := net.ParseIP(host); ip != nil {
		host = ip.String()
	} else if !hostRE.MatchString(host) {
		return "", false
	}
	host = strings.ToLower(strings.TrimSuffix(host, "."))
	return net.JoinHostPort(host, strconv.FormatUint(n, 10)), true
}

func (c *config) checkIndex() error {
	if c.Index == "" {
		return errors.New("config: index is required")
	}
	if len(c.Index) > maxIndex {
		return fmt.Errorf("config: index has more than %d characters: use a pattern or an alias", maxIndex)
	}
	if c.Mode == modeBulk {
		if !indexRE.MatchString(c.Index) || isDots(c.Index) {
			return fmt.Errorf("config: index %q is not the name of one index, alias or data stream (letters, digits and . _ - only; mode bulk takes no pattern)", c.Index)
		}
		return nil
	}
	for i, p := range strings.Split(c.Index, ",") {
		if !patternRE.MatchString(p) || isDots(p) {
			return fmt.Errorf("config: index: %q is not an index name or pattern (letters, digits and . _ - * only, with commas and no spaces between several)", p)
		}
		if i == 0 && p[0] == '-' {
			return errors.New("config: index begins with a name to leave out: put what to search before it")
		}
	}
	return nil
}

func isDots(s string) bool { return s == "." || s == ".." }

func (c *config) checkSearch() error {
	c.Query = bytes.TrimSpace(c.Query)
	if !isSet(c.Query) {
		c.Query = json.RawMessage(`{"match_all":{}}`)
	}
	if c.Query[0] != '{' {
		return errors.New("config: query is not an object: give the query part of a search, such as {\"term\": {\"status\": \"open\"}}")
	}
	c.Sort = bytes.TrimSpace(c.Sort)
	if isSet(c.Sort) && c.Sort[0] != '[' {
		return errors.New("config: sort is not a list, such as [{\"created\": \"desc\"}]")
	}
	if !isSet(c.Sort) || len(bytes.TrimSpace(c.Sort[1:len(c.Sort)-1])) == 0 {
		c.Sort = nil
	}
	for i, s := range c.Source {
		if s == "" {
			return fmt.Errorf("config: source[%d] is empty", i)
		}
	}
	return nil
}

func (c *config) checkBulk() error {
	switch c.Op {
	case "":
		c.Op = opIndex
	case opIndex, opCreate, opUpdate, opDelete:
	default:
		return fmt.Errorf("config: op %q is not index, create, update or delete", c.Op)
	}
	for _, f := range []struct {
		name string
		v    *string
	}{{"onError", &c.OnError}, {"onConflict", &c.OnConflict}} {
		switch *f.v {
		case "":
			*f.v = fail
		case fail, skip:
		default:
			return fmt.Errorf("config: %s %q is not fail or skip", f.name, *f.v)
		}
	}
	var err error
	if c.idPath, err = fieldPath("idField", c.IDField); err != nil {
		return err
	}
	if c.routing, err = fieldPath("routingField", c.RoutingField); err != nil {
		return err
	}
	if c.idPath == nil {
		switch {
		case c.Op == opUpdate || c.Op == opDelete:
			return fmt.Errorf("config: idField is required with op %s: the field that holds the document's _id", c.Op)
		case c.RemoveIDField:
			return errors.New("config: removeIdField needs idField")
		case c.OnConflict == skip:
			return errors.New("config: onConflict: skip needs idField: without it every document gets a new _id and none exists already")
		}
	}
	if c.RemoveIDField && c.Op == opDelete {
		return errors.New("config: removeIdField is not for op delete, which sends no document")
	}
	if c.Upsert && c.Op != opUpdate {
		return errors.New("config: upsert is for op update (op index makes or replaces a document)")
	}
	if c.OnConflict == skip && c.Op != opCreate {
		return errors.New("config: onConflict: skip is for op create")
	}
	switch s := string(c.Refresh); {
	case !isSet(c.Refresh), s == "false":
	case s == strconv.Quote(refreshWaitFor):
		c.waitFor = true
	default:
		return errors.New("config: refresh is not false or wait_for")
	}
	return nil
}

func fieldPath(name, s string) ([]string, error) {
	if s == "" {
		return nil, nil
	}
	path := strings.Split(s, ".")
	for _, step := range path {
		if step == "" {
			return nil, fmt.Errorf("config: %s %q has an empty step", name, s)
		}
	}
	return path, nil
}

// repeatable tells whether a batch that was perhaps written may be sent
// again: the same documents under the same _ids then, not second ones.
func (c *config) repeatable() bool {
	return c.idPath != nil && (c.Op != opCreate || c.OnConflict == skip)
}
