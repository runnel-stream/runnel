package main

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"
)

// The modes.
const (
	modePull    = "pull"
	modePublish = "publish"
)

// How a row holds the bytes of a message.
const (
	formatText   = "text"
	formatJSON   = "json"
	formatBase64 = "base64"
)

// Defaults and bounds of the config. The ack ID of every message is held to
// the end and renewed in time, which bounds maxMessages.
const (
	mostMessages       = 100_000
	defaultEmptyPulls  = 3
	mostEmptyPulls     = 1000
	maxMillis          = math.MaxInt64 / int64(time.Millisecond)
	maxSeconds         = math.MaxInt64 / int64(time.Second)
	maxAttributes      = 100
	maxAttributeName   = 256
	maxAttributeValue  = 1024
	maxOrderingKey     = 1024
	reservedAttributes = "goog"
)

type config struct {
	Mode         string `json:"mode"`
	Project      string `json:"project"`
	Subscription string `json:"subscription"` // pull
	Topic        string `json:"topic"`        // publish
	Region       string `json:"region"`       // "": the global endpoint
	TimeoutMs    int64  `json:"timeoutMs"`    // the whole run; 0: no limit

	Format      string `json:"format"`      // pull
	MaxMessages int    `json:"maxMessages"` // pull; 0: mostMessages
	MaxSeconds  int64  `json:"maxSeconds"`  // pull; 0: no limit
	EmptyPulls  int    `json:"emptyPulls"`  // pull; 0: the default

	DataField        string            `json:"dataField"`        // publish; "": the whole row
	DataFormat       string            `json:"dataFormat"`       // publish
	Attributes       map[string]string `json:"attributes"`       // publish; name to dot path
	OrderingKeyField string            `json:"orderingKeyField"` // publish; "": no key

	resource string // projects/P/subscriptions/S or projects/P/topics/T
	dataPath []string
	keyPath  []string
	attrs    []attribute // by name
}

// attribute is an attribute of every message and where the row has its value.
type attribute struct {
	name string
	path []string
}

var (
	// A project ID, of an old project with its domain before it.
	projectRE = regexp.MustCompile(`^([a-z0-9][a-z0-9.-]*\.[a-z]+:)?[a-z][a-z0-9-]{4,28}[a-z0-9]$`)
	nameRE    = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9._~+%-]{2,254}$`)
	regionRE  = regexp.MustCompile(`^[a-z]{2,20}-[a-z]{2,20}[0-9]{1,2}$`)
)

// check validates c and fills in its defaults.
func (c *config) check() error {
	switch c.Mode {
	case modePull, modePublish:
	case "":
		return errors.New("config: mode is required: pull or publish")
	default:
		return fmt.Errorf("config: mode %q is not pull or publish", c.Mode)
	}
	for _, e := range []struct {
		name string
		v    *string
		of   []string // the default first
	}{
		{"format", &c.Format, []string{formatText, formatJSON, formatBase64}},
		{"dataFormat", &c.DataFormat, []string{formatText, formatBase64}},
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
		{"maxMessages", int64(c.MaxMessages), mostMessages},
		{"maxSeconds", c.MaxSeconds, maxSeconds},
		{"emptyPulls", int64(c.EmptyPulls), mostEmptyPulls},
	} {
		if n.v < 0 || n.v > n.max {
			return fmt.Errorf("config: %s is %d, want 0 to %d", n.name, n.v, n.max)
		}
	}
	// Fields of the other mode are refused when they say something; those at
	// their default are left alone, since a form may write it.
	for _, f := range []struct {
		name, mode string
		given      bool
	}{
		{"subscription", modePull, c.Subscription != ""},
		{"format", modePull, c.Format != formatText},
		{"maxMessages", modePull, c.MaxMessages != 0 && c.MaxMessages != mostMessages},
		{"maxSeconds", modePull, c.MaxSeconds != 0},
		{"emptyPulls", modePull, c.EmptyPulls != 0 && c.EmptyPulls != defaultEmptyPulls},
		{"topic", modePublish, c.Topic != ""},
		{"dataField", modePublish, c.DataField != ""},
		{"dataFormat", modePublish, c.DataFormat != formatText},
		{"attributes", modePublish, len(c.Attributes) != 0},
		{"orderingKeyField", modePublish, c.OrderingKeyField != ""},
	} {
		if f.given && f.mode != c.Mode {
			return fmt.Errorf("config: %s is not for mode %s", f.name, c.Mode)
		}
	}
	if c.MaxMessages == 0 {
		c.MaxMessages = mostMessages
	}
	if c.EmptyPulls == 0 {
		c.EmptyPulls = defaultEmptyPulls
	}
	if c.Region != "" && !regionRE.MatchString(c.Region) {
		return fmt.Errorf("config: region %q is not a region such as europe-west1", c.Region)
	}
	var err error
	if c.Mode == modePull {
		c.resource, err = c.name("subscription", "subscriptions", c.Subscription)
		return err
	}
	if c.resource, err = c.name("topic", "topics", c.Topic); err != nil {
		return err
	}
	return c.checkFields()
}

// name checks the subscription or topic v and gives its full name.
func (c *config) name(field, kind, v string) (string, error) {
	if v == "" {
		return "", fmt.Errorf("config: %s is required in mode %s", field, c.Mode)
	}
	project := c.Project
	if strings.Contains(v, "/") {
		parts := strings.Split(v, "/")
		if len(parts) != 4 || parts[0] != "projects" || parts[2] != kind {
			return "", fmt.Errorf("config: %s %q is not a name or projects/PROJECT/%s/NAME", field, v, kind)
		}
		if project != "" && project != parts[1] {
			return "", fmt.Errorf("config: %s is of the project %q, and project is %q: leave project out", field, parts[1], project)
		}
		project, v = parts[1], parts[3]
	}
	if project == "" {
		return "", fmt.Errorf("config: project is required, unless %s is written projects/PROJECT/%s/NAME", field, kind)
	}
	if !projectRE.MatchString(project) {
		return "", fmt.Errorf("config: project %q is not a project ID (6 to 30 lower-case letters, digits and hyphens, a letter first; not the project's name or number)", project)
	}
	if !nameRE.MatchString(v) {
		return "", fmt.Errorf("config: %s %q is not a name: 3 to 255 letters, digits and - . _ ~ + %%, a letter first", field, v)
	}
	return "projects/" + project + "/" + kind + "/" + v, nil
}

// checkFields reads the paths of mode publish.
func (c *config) checkFields() error {
	var err error
	if c.DataField != "" {
		if c.dataPath, err = parsePath(c.DataField); err != nil {
			return fmt.Errorf("config: dataField: %w", err)
		}
	} else if c.DataFormat != formatText {
		return errors.New("config: dataFormat base64 needs dataField: the field that has the base64 text")
	}
	if c.OrderingKeyField != "" {
		if c.keyPath, err = parsePath(c.OrderingKeyField); err != nil {
			return fmt.Errorf("config: orderingKeyField: %w", err)
		}
	}
	if len(c.Attributes) > maxAttributes {
		return fmt.Errorf("config: attributes has %d, and a message may have %d", len(c.Attributes), maxAttributes)
	}
	for _, name := range slices.Sorted(maps.Keys(c.Attributes)) {
		if name == "" || len(name) > maxAttributeName || strings.HasPrefix(name, reservedAttributes) {
			return fmt.Errorf("config: attributes: %q is not a name Pub/Sub takes: 1 to %d bytes, and not beginning with goog", name, maxAttributeName)
		}
		path, err := parsePath(c.Attributes[name])
		if err != nil {
			return fmt.Errorf("config: attributes: %s: %w", name, err)
		}
		c.attrs = append(c.attrs, attribute{name, path})
	}
	return nil
}

func parsePath(p string) ([]string, error) {
	parts := strings.Split(p, ".")
	if slices.Contains(parts, "") {
		return nil, fmt.Errorf("path %q has an empty step", p)
	}
	return parts, nil
}

// endpoint is the server of Google that c names.
func (c *config) endpoint() string {
	if c.Region != "" {
		return "https://" + c.Region + "-pubsub.googleapis.com"
	}
	return "https://pubsub.googleapis.com"
}

// path is the path of a method of the config's subscription or topic.
func (c *config) path(method string) string {
	steps := strings.Split(c.resource, "/")
	for i, s := range steps {
		steps[i] = url.PathEscape(s)
	}
	return "/v1/" + strings.Join(steps, "/") + ":" + method
}
