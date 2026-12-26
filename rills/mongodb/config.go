package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// The modes.
const (
	modeFind      = "find"
	modeAggregate = "aggregate"
	modeInsert    = "insert"
	modeUpsert    = "upsert"
	modeDelete    = "delete"
)

var modes = []string{modeFind, modeAggregate, modeInsert, modeUpsert, modeDelete}

// What mode insert does with a row whose key the collection has already.
const (
	duplicateFail = "fail"
	duplicateSkip = "skip"
)

const (
	defaultAuthSource = "admin"
	// externalSource is where users live that a certificate names.
	externalSource = "$external"
)

// Defaults and bounds of the config.
const (
	defaultConnectTimeout = 30 * time.Second
	maxConnectTimeoutMs   = 600_000
	// defaultBatchSize is for reading too: what a server gives by itself, up
	// to 16 MiB, can take a slow node so long that the cursor is dropped.
	defaultBatchSize = 1000
	maxBatchSize     = 100_000 // the most writes a server takes at once
	maxDatabase      = 63
	maxCollection    = 255
	maxKeyFields     = 32
	// maxMillis keeps a time in milliseconds inside a time.Duration.
	maxMillis = math.MaxInt64 / int64(time.Millisecond)
)

type config struct {
	Mode       string   `json:"mode"`
	Hosts      []string `json:"hosts"` // host:port, or with srv one name
	SRV        bool     `json:"srv"`
	ReplicaSet string   `json:"replicaSet"`
	Database   string   `json:"database"`
	Collection string   `json:"collection"`

	TLS                bool   `json:"tls"`
	Credential         string `json:"credential"`
	AuthSource         string `json:"authSource"`
	AllowPlaintextAuth bool   `json:"allowPlaintextAuth"`

	ConnectTimeoutMs int64 `json:"connectTimeoutMs"` // 0: the default
	TimeoutMs        int64 `json:"timeoutMs"`        // the whole run; 0: no limit
	BatchSize        int64 `json:"batchSize"`        // 0: the default

	Filter     json.RawMessage `json:"filter"`     // find
	Projection json.RawMessage `json:"projection"` // find
	Sort       json.RawMessage `json:"sort"`       // find
	Limit      int64           `json:"limit"`      // find; 0: no limit
	Pipeline   json.RawMessage `json:"pipeline"`   // aggregate
	AllowWrite bool            `json:"allowWrite"` // aggregate
	MaxRows    int64           `json:"maxRows"`    // find, aggregate; 0: no limit

	OnDuplicate string   `json:"onDuplicate"` // insert
	KeyFields   []string `json:"keyFields"`   // upsert, delete
	Merge       bool     `json:"merge"`       // upsert

	// What check makes of the fields above.
	filter, projection, sort bson.Raw   // nil: none
	pipeline                 []bson.Raw // aggregate
	keys                     [][]string // the steps of each of KeyFields
}

var (
	// A credential's name is one path step.
	credRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,252}$`)
	// An SRV name becomes part of a connection string, so it may hold
	// nothing that means something there.
	srvRE = regexp.MustCompile(`^[A-Za-z0-9_-]{1,63}(\.[A-Za-z0-9_-]{1,63})+$`)
)

// reads tells whether the mode writes documents and takes no rows.
func (c *config) reads() bool { return c.Mode == modeFind || c.Mode == modeAggregate }

// check validates c and fills in its defaults.
func (c *config) check() error {
	if c.Mode == "" {
		return errors.New("config: mode is required: " + strings.Join(modes, ", "))
	}
	if !slices.Contains(modes, c.Mode) {
		return fmt.Errorf("config: mode %q is not one of %s", c.Mode, strings.Join(modes, ", "))
	}
	if err := c.checkHosts(); err != nil {
		return err
	}
	if c.SRV {
		c.TLS = true
	}
	switch {
	case c.Database == "":
		return errors.New("config: database is required")
	case len(c.Database) > maxDatabase || strings.ContainsAny(c.Database, "/\\. \"$*<>:|?\x00"):
		return fmt.Errorf("config: database %q is not a database's name", c.Database)
	case c.Collection == "":
		return errors.New("config: collection is required")
	case len(c.Collection) > maxCollection || strings.ContainsAny(c.Collection, "$\x00") ||
		strings.HasPrefix(c.Collection, ".") || strings.HasSuffix(c.Collection, "."):
		return fmt.Errorf("config: collection %q is not a collection's name", c.Collection)
	case c.Credential != "" && !credRE.MatchString(c.Credential):
		return fmt.Errorf("config: credential %q is not a credential name", c.Credential)
	}
	if c.AuthSource == "" {
		c.AuthSource = defaultAuthSource
	}
	if c.AuthSource != defaultAuthSource && c.Credential == "" {
		return errors.New("config: authSource is given without a credential: there is no login")
	}
	if c.OnDuplicate == "" {
		c.OnDuplicate = duplicateFail
	}
	if c.OnDuplicate != duplicateFail && c.OnDuplicate != duplicateSkip {
		return fmt.Errorf("config: onDuplicate %q is not fail or skip", c.OnDuplicate)
	}
	for _, n := range []struct {
		name   string
		v, max int64
	}{
		{"connectTimeoutMs", c.ConnectTimeoutMs, maxConnectTimeoutMs},
		{"timeoutMs", c.TimeoutMs, maxMillis},
		{"batchSize", c.BatchSize, maxBatchSize},
		{"limit", c.Limit, math.MaxInt64},
		{"maxRows", c.MaxRows, math.MaxInt64 - 1},
	} {
		if n.v < 0 || n.v > n.max {
			return fmt.Errorf("config: %s is %d, want 0 to %d", n.name, n.v, n.max)
		}
	}
	return c.checkMode()
}

// checkHosts does not quote an entry: one written as a URL may hold a
// password.
func (c *config) checkHosts() error {
	if c.SRV {
		if len(c.Hosts) != 1 || !srvRE.MatchString(c.Hosts[0]) || len(c.Hosts[0]) > 253 {
			return errors.New("config: with srv, hosts is one name without a port, such as cluster0.abcde.mongodb.net")
		}
		c.Hosts = []string{strings.ToLower(c.Hosts[0])}
		return nil
	}
	if len(c.Hosts) == 0 {
		return errors.New("config: hosts is required: a list of host:port")
	}
	hosts := make([]string, len(c.Hosts))
	for i, h := range c.Hosts {
		var ok bool
		if hosts[i], ok = hostAddr(h); !ok {
			return fmt.Errorf("config: hosts[%d] is not host:port, such as mongo.example.com:27017 (a mongodb+srv name needs srv: true)", i)
		}
	}
	c.Hosts = hosts
	return nil
}

// hostAddr is the server h in one way of writing, to compare it.
func hostAddr(h string) (addr string, ok bool) {
	host, port, err := net.SplitHostPort(h)
	n, perr := strconv.ParseUint(port, 10, 16)
	if err != nil || perr != nil || n == 0 || host == "" || strings.ContainsAny(host, " \t\r\n\x00,/\\@?#%*") {
		return "", false
	}
	return net.JoinHostPort(strings.ToLower(host), strconv.FormatUint(n, 10)), true
}

func (c *config) checkMode() error {
	// Fields of another mode are refused when they say something; those at
	// their default are left alone, since a form may write it.
	for _, f := range []struct {
		name  string
		given bool
		modes []string
	}{
		{"filter", !blank(c.Filter), []string{modeFind}},
		{"projection", !blank(c.Projection), []string{modeFind}},
		{"sort", !blank(c.Sort), []string{modeFind}},
		{"limit", c.Limit != 0, []string{modeFind}},
		{"pipeline", !blank(c.Pipeline), []string{modeAggregate}},
		{"allowWrite", c.AllowWrite, []string{modeAggregate}},
		{"maxRows", c.MaxRows != 0, []string{modeFind, modeAggregate}},
		{"onDuplicate", c.OnDuplicate != duplicateFail, []string{modeInsert}},
		{"keyFields", len(c.KeyFields) != 0, []string{modeUpsert, modeDelete}},
		{"merge", c.Merge, []string{modeUpsert}},
	} {
		if f.given && !slices.Contains(f.modes, c.Mode) {
			return fmt.Errorf("config: %s is not for mode %s", f.name, c.Mode)
		}
	}
	switch c.Mode {
	case modeFind:
		return c.checkFind()
	case modeAggregate:
		return c.checkPipeline()
	case modeUpsert, modeDelete:
		return c.checkKeys()
	}
	return nil
}

// blank tells whether a field of the config says nothing.
func blank(raw json.RawMessage) bool {
	var b bytes.Buffer
	if len(raw) == 0 || json.Compact(&b, raw) != nil {
		return len(raw) == 0
	}
	return slices.Contains([]string{"null", "{}", "[]", `""`}, b.String())
}

func (c *config) checkFind() error {
	var err error
	if c.filter, err = document("filter", c.Filter); err != nil {
		return err
	}
	if c.projection, err = document("projection", c.Projection); err != nil {
		return err
	}
	c.sort, err = sortOrder(c.Sort)
	return err
}

// document is the field name of the config as BSON; nil when it is absent or
// null. Nothing else stands for "all documents": an empty text or list is
// more likely a param that was not filled in.
func document(name string, raw json.RawMessage) (bson.Raw, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	doc, err := toBSON(raw)
	if err != nil {
		return nil, fmt.Errorf("config: %s: %w", name, err)
	}
	return doc, nil
}

// sortOrder is the config's sort: an object of one field, or an array of
// such objects. An object of several is refused, because Runnel keeps no
// order of an object's keys and the wrong one would sort differently
// without a word.
func sortOrder(raw json.RawMessage) (bson.Raw, error) {
	if blank(raw) {
		return nil, nil
	}
	list := []json.RawMessage{raw}
	if bytes.HasPrefix(bytes.TrimSpace(raw), []byte("[")) {
		if err := json.Unmarshal(raw, &list); err != nil {
			return nil, fmt.Errorf("config: sort: %w", err)
		}
	}
	var order bson.D
	for _, one := range list {
		doc, err := toBSON(one)
		if err != nil {
			return nil, fmt.Errorf("config: sort: %w", err)
		}
		es, err := doc.Elements()
		if err != nil || len(es) != 1 {
			return nil, errors.New("config: sort: an object with several fields has no order here: write a list with one field each, such as [{country: 1}, {age: -1}]")
		}
		order = append(order, bson.E{Key: es[0].Key(), Value: es[0].Value()})
	}
	return bson.Marshal(order)
}

// checkPipeline reads the pipeline: an array of stages, or a text with one,
// which keeps the order of the keys.
func (c *config) checkPipeline() error {
	if blank(c.Pipeline) {
		return errors.New("config: pipeline is required in mode aggregate: a list of stages")
	}
	raw, ordered := []byte(c.Pipeline), false
	if raw[0] == '"' {
		var text string
		if err := json.Unmarshal(raw, &text); err != nil {
			return fmt.Errorf("config: pipeline: %w", err)
		}
		raw, ordered = []byte(text), true
	}
	if raw = bytes.TrimSpace(raw); !bytes.HasPrefix(raw, []byte("[")) || !json.Valid(raw) {
		return errors.New("config: pipeline is not a JSON array of stages, or a text that holds one")
	}
	doc, err := toBSON(slices.Concat([]byte(`{"p":`), raw, []byte("}")))
	if err != nil {
		return fmt.Errorf("config: pipeline: %w", err)
	}
	stages, err := doc.Lookup("p").Array().Values()
	if err != nil {
		return fmt.Errorf("config: pipeline: %w", err)
	}
	if len(stages) == 0 {
		return errors.New("config: pipeline has no stages")
	}
	for i, s := range stages {
		stage, ok := s.DocumentOK()
		if !ok {
			return fmt.Errorf("config: pipeline: stage %d is not an object", i+1)
		}
		if err := c.checkStage(s, ordered); err != nil {
			return fmt.Errorf("config: pipeline: stage %d: %w", i+1, err)
		}
		c.pipeline = append(c.pipeline, stage)
	}
	return nil
}

// checkStage goes through everything in a stage, since a stage may hold
// pipelines of its own ($lookup, $facet, $unionWith).
func (c *config) checkStage(v bson.RawValue, ordered bool) error {
	var in bson.Raw
	switch v.Type {
	case bson.TypeEmbeddedDocument:
		in = v.Document()
	case bson.TypeArray:
		in = bson.Raw(v.Array())
	default:
		return nil
	}
	es, err := in.Elements()
	if err != nil {
		return err
	}
	for _, e := range es {
		key, val := e.Key(), e.Value()
		if (key == "$out" || key == "$merge") && !c.AllowWrite {
			return fmt.Errorf("%s writes to a collection: set allowWrite: true if that is meant", key)
		}
		order, name := val, key
		if key == "$search" || key == "$searchMeta" {
			// Elsewhere sort may be a field's name.
			if in, ok := val.DocumentOK(); ok {
				order, name = in.Lookup("sort"), key+" with a sort"
			}
		} else if key != "$sort" && key != "sortBy" {
			order = bson.RawValue{}
		}
		if doc, ok := order.DocumentOK(); ok && !ordered {
			if fields, err := doc.Elements(); err != nil || len(fields) > 1 {
				return fmt.Errorf("%s of several fields has no order here: write the whole pipeline as a text (pipeline: '[{\"$sort\": …}]')", name)
			}
		}
		if err := c.checkStage(val, ordered); err != nil {
			return err
		}
	}
	return nil
}

func (c *config) checkKeys() error {
	if len(c.KeyFields) == 0 {
		return fmt.Errorf("config: keyFields is required in mode %s: the fields that say which document a row is about", c.Mode)
	}
	if len(c.KeyFields) > maxKeyFields {
		return fmt.Errorf("config: keyFields has %d fields, want at most %d", len(c.KeyFields), maxKeyFields)
	}
	for i, k := range c.KeyFields {
		steps := strings.Split(k, ".")
		if slices.ContainsFunc(steps, func(s string) bool {
			return s == "" || strings.HasPrefix(s, "$") || strings.ContainsRune(s, 0)
		}) {
			return fmt.Errorf("config: keyFields[%d] %q is not a field, or a path such as customer.id", i, k)
		}
		if slices.Contains(c.KeyFields[:i], k) {
			return fmt.Errorf("config: keyFields: %q is given twice", k)
		}
		c.keys = append(c.keys, steps)
	}
	return nil
}

func (c *config) batchSize() int {
	if c.BatchSize == 0 {
		return defaultBatchSize
	}
	return int(c.BatchSize)
}

func (c *config) connectTimeout() time.Duration {
	if c.ConnectTimeoutMs == 0 {
		return defaultConnectTimeout
	}
	return time.Duration(c.ConnectTimeoutMs) * time.Millisecond
}
