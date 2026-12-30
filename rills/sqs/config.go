package main

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"regexp"
	"slices"
	"strings"
	"time"
)

// The modes.
const (
	modeReceive = "receive"
	modeSend    = "send"
)

// How a row holds a message's body.
const (
	formatText = "text"
	formatJSON = "json"
)

// When received messages are deleted.
const (
	deleteEnd   = "end"   // after all rows were written
	deleteBatch = "batch" // each batch, after its rows were written
	deleteNever = "never"
)

// Defaults and bounds of the config.
const (
	defaultMessages   = 10_000
	maxMessages       = 100_000 // below the 120,000 in flight a queue allows
	defaultSeconds    = 300
	maxSeconds        = 36_000 // with handTime, below SQS's 12 hours
	defaultEmptyPolls = 2
	maxEmptyPolls     = 100
	maxDelaySeconds   = 900 // SQS's
	maxAttributes     = 10  // SQS's
	// maxMillis keeps a time in milliseconds inside a time.Duration.
	maxMillis = math.MaxInt64 / int64(time.Millisecond)
)

type config struct {
	Mode      string `json:"mode"`
	QueueURL  string `json:"queueUrl"`  // or queue
	Queue     string `json:"queue"`     // a name, in region
	AccountID string `json:"accountId"` // of queue; "": the credential's
	Region    string `json:"region"`
	TimeoutMs int64  `json:"timeoutMs"` // the whole run; 0: no limit

	MaxMessages int64  `json:"maxMessages"` // receive
	MaxSeconds  int64  `json:"maxSeconds"`  // receive
	EmptyPolls  int64  `json:"emptyPolls"`  // receive
	Format      string `json:"format"`      // receive
	Delete      string `json:"delete"`      // receive

	BodyField            string            `json:"bodyField"`            // send; "": the whole row
	GroupIDField         string            `json:"groupIdField"`         // send
	DeduplicationIDField string            `json:"deduplicationIdField"` // send
	DelaySeconds         int64             `json:"delaySeconds"`         // send; 0: the queue's
	Attributes           map[string]string `json:"attributes"`           // send; name to dot path

	at place
}

var (
	queueRE   = regexp.MustCompile(`^([A-Za-z0-9_-]{1,80}|[A-Za-z0-9_-]{1,75}\.fifo)$`)
	accountRE = regexp.MustCompile(`^[0-9]{12}$`)
	attrRE    = regexp.MustCompile(`^[A-Za-z0-9_-]+(\.[A-Za-z0-9_-]+)*$`)
	attrOwnRE = regexp.MustCompile(`(?i)^(aws|amazon)\.`)
)

// check validates c and fills in its defaults.
func (c *config) check() error {
	switch c.Mode {
	case modeReceive, modeSend:
	case "":
		return errors.New("config: mode is required: receive or send")
	default:
		return fmt.Errorf("config: mode %q is not receive or send", c.Mode)
	}
	if err := c.checkQueue(); err != nil {
		return err
	}
	for _, e := range []struct {
		name string
		v    *string
		of   []string // the default first
	}{
		{"format", &c.Format, []string{formatText, formatJSON}},
		{"delete", &c.Delete, []string{deleteEnd, deleteBatch, deleteNever}},
	} {
		if *e.v == "" {
			*e.v = e.of[0]
		}
		if !slices.Contains(e.of, *e.v) {
			return fmt.Errorf("config: %s %q is not one of %s", e.name, *e.v, strings.Join(e.of, ", "))
		}
	}
	for _, n := range []struct {
		name     string
		v        *int64
		def, max int64
	}{
		{"timeoutMs", &c.TimeoutMs, 0, maxMillis},
		{"maxMessages", &c.MaxMessages, defaultMessages, maxMessages},
		{"maxSeconds", &c.MaxSeconds, defaultSeconds, maxSeconds},
		{"emptyPolls", &c.EmptyPolls, defaultEmptyPolls, maxEmptyPolls},
		{"delaySeconds", &c.DelaySeconds, 0, maxDelaySeconds},
	} {
		if *n.v < 0 || *n.v > n.max {
			return fmt.Errorf("config: %s is %d, want 0 to %d", n.name, *n.v, n.max)
		}
		if *n.v == 0 {
			*n.v = n.def
		}
	}
	return c.checkMode()
}

// checkQueue finds out where the queue is.
func (c *config) checkQueue() (err error) {
	switch {
	case c.QueueURL != "" && c.Queue != "":
		return errors.New("config: give one of queueUrl and queue")
	case c.QueueURL != "":
		if c.AccountID != "" {
			return errors.New("config: accountId is for queue; queueUrl has the account in it")
		}
		c.at, err = placeOfURL(c.QueueURL)
		if err != nil {
			return err
		}
		if c.Region != "" && c.Region != c.at.region {
			return fmt.Errorf("config: region is %q, and queueUrl is in %s", c.Region, c.at.region)
		}
		return nil
	case c.Queue == "":
		return errors.New("config: queueUrl or queue is required")
	case !queueRE.MatchString(c.Queue):
		return fmt.Errorf("config: queue %q is not a queue's name: letters, digits, _ and -, at most 80, with .fifo at the end for a FIFO queue", c.Queue)
	case c.AccountID != "" && !accountRE.MatchString(c.AccountID):
		return fmt.Errorf("config: accountId %q is not 12 digits", c.AccountID)
	case c.Region == "":
		return errors.New("config: region is required with queue (or set AWS_REGION)")
	}
	c.at, err = placeOfName(c.Queue, c.Region)
	return err
}

func (c *config) checkMode() error {
	// Fields of the other mode are refused when they say something; those
	// at their default are left alone, since a form may write it.
	for _, f := range []struct {
		name, mode string
		given      bool
	}{
		{"maxMessages", modeReceive, c.MaxMessages != defaultMessages},
		{"maxSeconds", modeReceive, c.MaxSeconds != defaultSeconds},
		{"emptyPolls", modeReceive, c.EmptyPolls != defaultEmptyPolls},
		{"format", modeReceive, c.Format != formatText},
		{"delete", modeReceive, c.Delete != deleteEnd},
		{"bodyField", modeSend, c.BodyField != ""},
		{"groupIdField", modeSend, c.GroupIDField != ""},
		{"deduplicationIdField", modeSend, c.DeduplicationIDField != ""},
		{"delaySeconds", modeSend, c.DelaySeconds != 0},
		{"attributes", modeSend, len(c.Attributes) != 0},
	} {
		if f.given && f.mode != c.Mode {
			return fmt.Errorf("config: %s is not for mode %s", f.name, c.Mode)
		}
	}
	if c.Mode == modeReceive {
		return nil
	}
	switch {
	case c.at.fifo && c.GroupIDField == "":
		return fmt.Errorf("config: groupIdField is required to send to %s: a FIFO queue takes no message without a group id", c.at.name)
	case c.at.fifo && c.DelaySeconds != 0:
		return fmt.Errorf("config: delaySeconds cannot be set for the messages of a FIFO queue such as %s, only on the queue itself", c.at.name)
	case !c.at.fifo && c.DeduplicationIDField != "":
		return fmt.Errorf("config: deduplicationIdField is for FIFO queues, and %s is none", c.at.name)
	}
	for _, f := range []struct{ name, path string }{
		{"bodyField", c.BodyField}, {"groupIdField", c.GroupIDField}, {"deduplicationIdField", c.DeduplicationIDField},
	} {
		if f.path != "" && slices.Contains(strings.Split(f.path, "."), "") {
			return fmt.Errorf("config: %s %q has an empty step", f.name, f.path)
		}
	}
	if len(c.Attributes) > maxAttributes {
		return fmt.Errorf("config: attributes has %d names, and a message at most %d", len(c.Attributes), maxAttributes)
	}
	for _, name := range slices.Sorted(maps.Keys(c.Attributes)) {
		if len(name) > 256 || !attrRE.MatchString(name) || attrOwnRE.MatchString(name) {
			return fmt.Errorf("config: attributes: %q is not a name SQS takes: letters, digits, _ and -, with single dots between them, at most 256, and AWS. or Amazon. not at the start", name)
		}
		if slices.Contains(strings.Split(c.Attributes[name], "."), "") {
			return fmt.Errorf("config: attributes.%s: the path %q is empty or has an empty step", name, c.Attributes[name])
		}
	}
	return nil
}
