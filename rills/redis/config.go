package main

import (
	"errors"
	"fmt"
	"math"
	"net"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"runnel.stream/runnel/rills/internal/rowtemplate"
)

// The modes.
const (
	modeScan    = "scan"
	modeGet     = "get"
	modeSet     = "set"
	modeDelete  = "delete"
	modePublish = "publish"
	modePush    = "push"
	modePop     = "pop"
)

var modes = []string{modeScan, modeGet, modeSet, modeDelete, modePublish, modePush, modePop}

// How a row holds a value.
const (
	formatText   = "text"
	formatJSON   = "json"
	formatBase64 = "base64"
)

// What get does with a row whose key is not there.
const (
	missingNull = "null"
	missingDrop = "drop"
	missingFail = "fail"
)

const (
	sideLeft  = "left"
	sideRight = "right"
)

// Defaults and bounds.
const (
	defaultConnectTimeout = 30 * time.Second
	maxConnectTimeoutMs   = 600_000
	// maxMillis keeps a time in milliseconds inside a time.Duration.
	maxMillis            = math.MaxInt64 / int64(time.Millisecond)
	defaultBatchSize     = 100
	limitBatchSize       = 10_000
	defaultMaxKeys       = 100_000
	limitMaxKeys         = 1_000_000 // their hashes are held in memory
	defaultMaxValueBytes = 1 << 20
	limitMaxValueBytes   = 16 << 20
	limitMaxItems        = 1_000_000
	limitTTLSeconds      = 3_153_600_000 // 100 years
	limitDB              = 1_000_000

	maxRow       = 8 << 20  // bytes of an input row
	maxField     = 1 << 20  // bytes of a field that a template reads
	maxKey       = 64 << 10 // bytes of a key or channel made of a template
	maxFields    = 10_000   // of a row written as a hash
	maxBatchHeld = 4 << 20  // bytes of rows after which a batch is sent
)

type config struct {
	Mode               string `json:"mode"`
	Host               string `json:"host"` // host:port
	DB                 int    `json:"db"`
	TLS                bool   `json:"tls"`
	AllowPlaintextAuth bool   `json:"allowPlaintextAuth"`
	Credential         string `json:"credential"`
	ConnectTimeoutMs   int64  `json:"connectTimeoutMs"` // 0: the default
	TimeoutMs          int64  `json:"timeoutMs"`        // the whole run; 0: no limit
	BatchSize          int    `json:"batchSize"`        // 0: the default

	Key     string `json:"key"`     // all but scan and publish; pop: no template
	Channel string `json:"channel"` // publish

	Match   string `json:"match"`   // scan
	Type    string `json:"type"`    // scan; "": all
	MaxKeys int    `json:"maxKeys"` // scan; 0: the default
	Values  *bool  `json:"values"`  // scan; nil: true

	ValueFormat   string `json:"valueFormat"`   // scan, get, pop
	MaxValueBytes int    `json:"maxValueBytes"` // scan, get, pop; 0: the default

	Into      string `json:"into"`      // get
	OnMissing string `json:"onMissing"` // get

	ValueField   string `json:"valueField"`   // set, publish, push; "": the whole row
	TTLSeconds   int64  `json:"ttlSeconds"`   // set; 0: none
	OnlyIfAbsent bool   `json:"onlyIfAbsent"` // set
	HashFields   bool   `json:"hashFields"`   // set

	Side      string `json:"side"`      // push, pop
	MaxLength int64  `json:"maxLength"` // push; 0: no limit
	MaxItems  int    `json:"maxItems"`  // pop

	target *rowtemplate.Template // key or channel, of the modes that read rows
}

// A credential's name is one path step.
var credRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,252}$`)

// hostRE is ASCII only: letters that fold to ASCII ones could make two
// different hosts look the same.
var hostRE = regexp.MustCompile(`^[A-Za-z0-9._:%-]+$`)

// check validates c and fills in its defaults.
func (c *config) check() error {
	if c.Mode == "" {
		return fmt.Errorf("config: mode is required: one of %s", strings.Join(modes, ", "))
	}
	if !slices.Contains(modes, c.Mode) {
		return fmt.Errorf("config: mode %q is not one of %s", c.Mode, strings.Join(modes, ", "))
	}
	// The host is not quoted: one written as a URL may hold a password.
	if c.Host == "" {
		return errors.New("config: host is required: the server, as host:port")
	}
	addr, ok := hostAddr(c.Host)
	if !ok {
		return errors.New("config: host is not host:port, such as redis.example.com:6379")
	}
	c.Host = addr // what is compared is what is connected to
	if c.Credential != "" && !credRE.MatchString(c.Credential) {
		return fmt.Errorf("config: credential %q is not a credential name", c.Credential)
	}
	if err := c.checkFields(); err != nil {
		return err
	}
	for _, e := range []struct {
		name string
		v    *string
		of   []string // the default first
	}{
		{"valueFormat", &c.ValueFormat, []string{formatText, formatJSON, formatBase64}},
		{"onMissing", &c.OnMissing, []string{missingNull, missingDrop, missingFail}},
		{"type", &c.Type, []string{"", "string", "hash", "list", "set", "zset", "stream"}},
	} {
		if *e.v == "" {
			*e.v = e.of[0]
		}
		if !slices.Contains(e.of, *e.v) {
			return fmt.Errorf("config: %s %q is not one of %s", e.name, *e.v, strings.TrimPrefix(strings.Join(e.of, ", "), ", "))
		}
	}
	// A list is a queue by default: push adds at the right, pop takes from
	// the left.
	if c.Side == "" {
		if c.Side = sideRight; c.Mode == modePop {
			c.Side = sideLeft
		}
	}
	if c.Side != sideLeft && c.Side != sideRight {
		return fmt.Errorf("config: side %q is not left or right", c.Side)
	}
	for _, n := range []struct {
		name   string
		v, max int64
	}{
		{"db", int64(c.DB), limitDB},
		{"connectTimeoutMs", c.ConnectTimeoutMs, maxConnectTimeoutMs},
		{"timeoutMs", c.TimeoutMs, maxMillis},
		{"batchSize", int64(c.BatchSize), limitBatchSize},
		{"maxKeys", int64(c.MaxKeys), limitMaxKeys},
		{"maxValueBytes", int64(c.MaxValueBytes), limitMaxValueBytes},
		{"ttlSeconds", c.TTLSeconds, limitTTLSeconds},
		{"maxLength", c.MaxLength, math.MaxInt64},
		{"maxItems", int64(c.MaxItems), limitMaxItems},
	} {
		if n.v < 0 || n.v > n.max {
			return fmt.Errorf("config: %s is %d, want 0 to %d", n.name, n.v, n.max)
		}
	}
	for _, d := range []struct {
		v   *int
		def int
	}{{&c.BatchSize, defaultBatchSize}, {&c.MaxKeys, defaultMaxKeys}, {&c.MaxValueBytes, defaultMaxValueBytes}} {
		if *d.v == 0 {
			*d.v = d.def
		}
	}
	if c.Into == "" {
		c.Into = "value"
	}
	return c.checkMode()
}

// checkFields refuses fields of other modes when they say something; those
// at their default are left alone, since a form may write it.
func (c *config) checkFields() error {
	for _, f := range []struct {
		name  string
		given bool
		modes []string
	}{
		{"key", c.Key != "", []string{modeGet, modeSet, modeDelete, modePush, modePop}},
		{"channel", c.Channel != "", []string{modePublish}},
		{"match", c.Match != "", []string{modeScan}},
		{"type", c.Type != "", []string{modeScan}},
		{"maxKeys", c.MaxKeys != 0 && c.MaxKeys != defaultMaxKeys, []string{modeScan}},
		{"values", c.Values != nil && !*c.Values, []string{modeScan}},
		{"valueFormat", c.ValueFormat != "" && c.ValueFormat != formatText, []string{modeScan, modeGet, modePop}},
		{"maxValueBytes", c.MaxValueBytes != 0 && c.MaxValueBytes != defaultMaxValueBytes, []string{modeScan, modeGet, modePop}},
		{"into", c.Into != "" && c.Into != "value", []string{modeGet}},
		{"onMissing", c.OnMissing != "" && c.OnMissing != missingNull, []string{modeGet}},
		{"valueField", c.ValueField != "", []string{modeSet, modePublish, modePush}},
		{"ttlSeconds", c.TTLSeconds != 0, []string{modeSet}},
		{"onlyIfAbsent", c.OnlyIfAbsent, []string{modeSet}},
		{"hashFields", c.HashFields, []string{modeSet}},
		{"side", c.Side != "", []string{modePush, modePop}},
		{"maxLength", c.MaxLength != 0, []string{modePush}},
		{"maxItems", c.MaxItems != 0, []string{modePop}},
	} {
		if f.given && !slices.Contains(f.modes, c.Mode) {
			return fmt.Errorf("config: %s is not for mode %s", f.name, c.Mode)
		}
	}
	return nil
}

func (c *config) checkMode() error {
	switch c.Mode {
	case modeScan:
		if c.Match == "" {
			return errors.New("config: match is required in mode scan: a pattern such as user:*, or * for every key of the database")
		}
		if strings.Contains(c.Match, "{{") {
			return errors.New("config: match is not a template in mode scan, which reads no rows: it has {{")
		}
		if !c.withValues() && (c.ValueFormat != formatText || c.MaxValueBytes != defaultMaxValueBytes) {
			return errors.New("config: valueFormat and maxValueBytes are not used with values: false: leave them out")
		}
		if c.Type == "stream" && c.withValues() {
			return errors.New("config: the values of streams cannot be read: set values: false with type stream")
		}
		return nil
	case modePop:
		if c.Key == "" {
			return errors.New("config: key is required in mode pop: the list to take items from")
		}
		if strings.Contains(c.Key, "{{") {
			return errors.New("config: key is not a template in mode pop, which reads no rows: it has {{")
		}
		if c.MaxItems == 0 {
			return fmt.Errorf("config: maxItems is required in mode pop: the most items to take, 1 to %d", limitMaxItems)
		}
		return nil
	case modeSet:
		if c.HashFields && c.ValueField != "" {
			return errors.New("config: hashFields writes the whole row: leave valueField out")
		}
		if c.HashFields && c.OnlyIfAbsent {
			return errors.New("config: onlyIfAbsent is not for hashes: leave it or hashFields out")
		}
	}
	name, text := "key", c.Key
	if c.Mode == modePublish {
		name, text = "channel", c.Channel
	}
	if text == "" {
		return fmt.Errorf("config: %s is required in mode %s", name, c.Mode)
	}
	var err error
	if c.target, err = rowtemplate.Parse(text); err != nil {
		return fmt.Errorf("config: %s %w", name, err)
	}
	return nil
}

func (c *config) withValues() bool { return c.Values == nil || *c.Values }

// targetName is what the mode's template makes: a key or a channel.
func (c *config) targetName() string {
	if c.Mode == modePublish {
		return "channel"
	}
	return "key"
}

func (c *config) connectTimeout() time.Duration {
	if c.ConnectTimeoutMs == 0 {
		return defaultConnectTimeout
	}
	return time.Duration(c.ConnectTimeoutMs) * time.Millisecond
}

func (c *config) ttl() time.Duration { return time.Duration(c.TTLSeconds) * time.Second }

// hostAddr is the server h, host:port, in one way of writing, to compare it.
func hostAddr(h string) (addr string, ok bool) {
	host, port, err := net.SplitHostPort(h)
	n, perr := strconv.ParseUint(port, 10, 16)
	if err != nil || perr != nil || n == 0 || host == "" || !hostRE.MatchString(host) {
		return "", false
	}
	return net.JoinHostPort(strings.ToLower(host), strconv.FormatUint(n, 10)), true
}
