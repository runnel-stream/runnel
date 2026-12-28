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
)

// The modes.
const (
	modeConsume = "consume"
	modeProduce = "produce"
)

// How the client logs in.
const (
	saslNone     = "none"
	saslPlain    = "plain"
	saslScram256 = "scram-sha-256"
	saslScram512 = "scram-sha-512"
)

// Where a group without a committed offset starts.
const (
	fromEarliest = "earliest"
	fromLatest   = "latest"
)

// How a row holds the bytes of a message.
const (
	formatJSON   = "json"
	formatText   = "text"
	formatBase64 = "base64"
)

const (
	acksAll    = "all"
	acksLeader = "leader"
)

// Defaults and bounds of the config.
const (
	defaultConnectTimeout = 30 * time.Second
	maxConnectTimeoutMs   = 600_000
	maxGroup              = 255
	// maxMillis keeps a time in milliseconds inside a time.Duration.
	maxMillis = math.MaxInt64 / int64(time.Millisecond)
)

type config struct {
	Mode    string   `json:"mode"`
	Brokers []string `json:"brokers"` // host:port
	Topic   string   `json:"topic"`

	TLS                bool   `json:"tls"`
	SASL               string `json:"sasl"`
	AllowPlaintextSASL bool   `json:"allowPlaintextSasl"`
	Credential         string `json:"credential"`

	TimeoutMs        int64 `json:"timeoutMs"`        // the whole run; 0: no limit
	ConnectTimeoutMs int64 `json:"connectTimeoutMs"` // 0: the default

	Group       string `json:"group"`       // consume
	StartFrom   string `json:"startFrom"`   // consume
	MaxMessages int64  `json:"maxMessages"` // consume; 0: no limit
	MaxWaitMs   int64  `json:"maxWaitMs"`   // consume; 0: no limit
	ValueFormat string `json:"valueFormat"` // consume
	KeyFormat   string `json:"keyFormat"`   // consume

	ValueField string            `json:"valueField"` // produce; "": the whole row
	KeyField   string            `json:"keyField"`   // produce; "": no key
	Headers    map[string]string `json:"headers"`    // produce
	Acks       string            `json:"acks"`       // produce
}

var (
	// A credential's name is one path step.
	credRE  = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,252}$`)
	topicRE = regexp.MustCompile(`^[A-Za-z0-9._-]{1,249}$`)
)

// check validates c and fills in its defaults.
func (c *config) check() error {
	switch c.Mode {
	case modeConsume, modeProduce:
	case "":
		return errors.New("config: mode is required: consume or produce")
	default:
		return fmt.Errorf("config: mode %q is not consume or produce", c.Mode)
	}
	if err := checkBrokers(c.Brokers); err != nil {
		return err
	}
	if c.Topic == "" {
		return errors.New("config: topic is required")
	}
	if !topicRE.MatchString(c.Topic) || c.Topic == "." || c.Topic == ".." {
		return fmt.Errorf("config: topic %q is not a topic's name: letters, digits, . _ and -, at most 249", c.Topic)
	}
	for _, e := range []struct {
		name string
		v    *string
		of   []string // the default first
	}{
		{"sasl", &c.SASL, []string{saslNone, saslPlain, saslScram256, saslScram512}},
		{"startFrom", &c.StartFrom, []string{fromEarliest, fromLatest}},
		{"valueFormat", &c.ValueFormat, []string{formatJSON, formatText, formatBase64}},
		{"keyFormat", &c.KeyFormat, []string{formatText, formatBase64}},
		{"acks", &c.Acks, []string{acksAll, acksLeader}},
	} {
		if *e.v == "" {
			*e.v = e.of[0]
		}
		if !slices.Contains(e.of, *e.v) {
			return fmt.Errorf("config: %s %q is not one of %s", e.name, *e.v, strings.Join(e.of, ", "))
		}
	}
	for _, n := range []struct {
		name   string
		v, max int64
	}{
		{"timeoutMs", c.TimeoutMs, maxMillis},
		{"connectTimeoutMs", c.ConnectTimeoutMs, maxConnectTimeoutMs},
		{"maxMessages", c.MaxMessages, math.MaxInt64},
		{"maxWaitMs", c.MaxWaitMs, maxMillis},
	} {
		if n.v < 0 || n.v > n.max {
			return fmt.Errorf("config: %s is %d, want 0 to %d", n.name, n.v, n.max)
		}
	}
	if err := c.checkLogin(); err != nil {
		return err
	}
	return c.checkMode()
}

// checkBrokers does not quote an entry: one written as a URL may hold a
// password.
func checkBrokers(brokers []string) error {
	if len(brokers) == 0 {
		return errors.New("config: brokers is required: a list of host:port")
	}
	for i, b := range brokers {
		if _, ok := brokerAddr(b); !ok {
			return fmt.Errorf("config: brokers[%d] is not host:port, such as kafka.example.com:9092", i)
		}
	}
	return nil
}

// brokerAddr is the broker b in one way of writing, to compare it.
func brokerAddr(b string) (addr string, ok bool) {
	host, port, err := net.SplitHostPort(b)
	n, perr := strconv.ParseUint(port, 10, 16)
	if err != nil || perr != nil || n == 0 || host == "" || strings.ContainsAny(host, " \t\r\n,/@") {
		return "", false
	}
	return net.JoinHostPort(strings.ToLower(host), strconv.FormatUint(n, 10)), true
}

func (c *config) checkLogin() error {
	if c.Credential != "" && !credRE.MatchString(c.Credential) {
		return fmt.Errorf("config: credential %q is not a credential name", c.Credential)
	}
	if c.SASL != saslNone {
		if c.Credential == "" {
			return fmt.Errorf("config: credential is required with sasl %s: the static credential with the keys username and password", c.SASL)
		}
		if !c.TLS && !c.AllowPlaintextSASL {
			return fmt.Errorf("config: sasl %s without tls sends the login over a connection anyone in the network path can read: set tls: true; or, if it is meant, allowPlaintextSasl: true, for which the credential needs the key allowPlaintext with the text true", c.SASL)
		}
		return nil
	}
	if c.Credential != "" && !c.TLS {
		return errors.New("config: credential is given but would not be used: set sasl, tls or both")
	}
	return nil
}

func (c *config) checkMode() error {
	// Fields of the other mode are refused when they say something; those
	// at their default are left alone, since a form may write it.
	for _, f := range []struct {
		name, mode string
		given      bool
	}{
		{"group", modeConsume, c.Group != ""},
		{"startFrom", modeConsume, c.StartFrom != fromEarliest},
		{"maxMessages", modeConsume, c.MaxMessages != 0},
		{"maxWaitMs", modeConsume, c.MaxWaitMs != 0},
		{"valueFormat", modeConsume, c.ValueFormat != formatJSON},
		{"keyFormat", modeConsume, c.KeyFormat != formatText},
		{"valueField", modeProduce, c.ValueField != ""},
		{"keyField", modeProduce, c.KeyField != ""},
		{"headers", modeProduce, len(c.Headers) != 0},
		{"acks", modeProduce, c.Acks != acksAll},
	} {
		if f.given && f.mode != c.Mode {
			return fmt.Errorf("config: %s is not for mode %s", f.name, c.Mode)
		}
	}
	if c.Mode == modeProduce {
		return nil
	}
	if c.Group == "" {
		return errors.New("config: group is required in mode consume: the consumer group whose offsets say what was read")
	}
	if len(c.Group) > maxGroup {
		return fmt.Errorf("config: group has %d bytes, want at most %d", len(c.Group), maxGroup)
	}
	return nil
}

func (c *config) connectTimeout() time.Duration {
	if c.ConnectTimeoutMs == 0 {
		return defaultConnectTimeout
	}
	return time.Duration(c.ConnectTimeoutMs) * time.Millisecond
}
