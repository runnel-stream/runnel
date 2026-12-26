package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"runnel.stream/runnel/rills/internal/fetch"
	"runnel.stream/runnel/rills/internal/rill"
)

// The databases.
const (
	typePostgres = "postgres"
	typeBigQuery = "bigquery"
)

const (
	defaultName    = "runnel"
	defaultPort    = 5432
	defaultThreads = 4
	maxThreads     = 256
	sslVerifyFull  = "verify-full"
	// maxTimeoutMs, 365 days, keeps the timeout within a time.Duration.
	maxTimeoutMs = 365 * 24 * 60 * 60 * 1000
)

type config struct {
	Project     project         `json:"project"`
	Target      target          `json:"target"`
	Credential  string          `json:"credential"` // the static one: password, ca, gitToken
	Command     string          `json:"command"`
	Select      []string        `json:"select"`
	Exclude     []string        `json:"exclude"`
	Vars        json.RawMessage `json:"vars"`
	FullRefresh bool            `json:"fullRefresh"`
	FailFast    bool            `json:"failFast"`
	Deps        *bool           `json:"deps"` // nil: when the project names packages
	TimeoutMs   int64           `json:"timeoutMs"`
}

// project says where the dbt project is: Bucket or Git.
type project struct {
	Bucket string   `json:"bucket"`
	Region string   `json:"region"` // for S3
	Git    *gitRepo `json:"git"`
}

type gitRepo struct {
	URL    string `json:"url"`
	Ref    string `json:"ref"`
	Subdir string `json:"subdir"`
}

type target struct {
	Type    string `json:"type"`
	Name    string `json:"name"` // the project's target.name
	Threads int    `json:"threads"`

	// PostgreSQL's.
	Host     string `json:"host"`
	Port     int    `json:"port"`
	Database string `json:"database"`
	User     string `json:"user"`
	Schema   string `json:"schema"`
	SSLMode  string `json:"sslmode"`

	// BigQuery's.
	Project            string `json:"project"`
	Dataset            string `json:"dataset"`
	Location           string `json:"location"`
	MaximumBytesBilled int64  `json:"maximumBytesBilled"`
	Priority           string `json:"priority"`
}

var (
	// A credential's name is one path step.
	credRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,252}$`)
	nameRE = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_-]{0,62}$`)
	// A branch, tag or commit: nothing git reads as an option or a refspec.
	refRE      = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_./@#+-]{0,254}$`)
	projectRE  = regexp.MustCompile(`^([a-z0-9][a-z0-9.-]*\.[a-z]+:)?[a-z][a-z0-9-]{4,28}[a-z0-9]$`)
	datasetRE  = regexp.MustCompile(`^[A-Za-z0-9_]+$`)
	locationRE = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9-]{0,62}$`)
)

// readConfig reads and checks the config and fills in its defaults.
func readConfig(path string) (config, error) {
	var c config
	if err := rill.ReadConfig(path, &c); err != nil {
		return config{}, err
	}
	if err := c.check(); err != nil {
		return config{}, err
	}
	return c, nil
}

func (c *config) check() error {
	if err := c.Project.check(); err != nil {
		return err
	}
	if err := c.Target.check(); err != nil {
		return err
	}
	switch {
	case c.Credential != "" && !credRE.MatchString(c.Credential):
		return fmt.Errorf("config: credential %q is not a credential name", c.Credential)
	case c.Credential == "" && c.Target.Type == typePostgres:
		return errors.New("config: credential is required for postgres: the static credential with the key password")
	case c.Credential != "" && c.Target.Type == typeBigQuery && c.Project.Git == nil:
		return errors.New("config: credential is for postgres and for a private git repository: BigQuery takes the node's gcp credential")
	}
	switch c.Command {
	case "":
		c.Command = "run"
	case "run", "build", "seed", "compile":
	case "test", "snapshot":
		if c.FullRefresh {
			return fmt.Errorf("config: fullRefresh is not for the command %s", c.Command)
		}
	default:
		return fmt.Errorf("config: command %q is not run, build, test, seed, snapshot or compile", c.Command)
	}
	for _, l := range []struct {
		name      string
		selectors []string
	}{{"select", c.Select}, {"exclude", c.Exclude}} {
		for i, s := range l.selectors {
			if strings.TrimSpace(s) == "" || strings.HasPrefix(s, "-") || strings.Contains(s, "\x00") {
				return fmt.Errorf("config: %s[%d] is empty, starts with - or holds a zero byte", l.name, i)
			}
		}
	}
	if err := c.checkVars(); err != nil {
		return err
	}
	if c.TimeoutMs < 0 || c.TimeoutMs > maxTimeoutMs {
		return fmt.Errorf("config: timeoutMs must be from 0 (no timeout) to %d", int64(maxTimeoutMs))
	}
	return nil
}

// checkVars leaves in Vars one line of JSON, or nothing.
func (c *config) checkVars() error {
	if len(c.Vars) == 0 || string(c.Vars) == "null" {
		c.Vars = nil
		return nil
	}
	if c.Vars[0] != '{' {
		return errors.New("config: vars must be an object")
	}
	var b bytes.Buffer
	if err := json.Compact(&b, c.Vars); err != nil {
		return errors.New("config: vars is not JSON")
	}
	c.Vars = b.Bytes()
	if b.Len() == len("{}") {
		c.Vars = nil
	}
	return nil
}

func (p *project) check() error {
	switch {
	case p.Bucket != "" && p.Git != nil:
		return errors.New("config: project.bucket and project.git are both set: give one")
	case p.Git != nil:
		if p.Region != "" {
			return errors.New("config: project.region is for project.bucket")
		}
		return p.Git.check()
	case p.Bucket != "":
		_, err := fetch.ParsePackage("project.bucket", p.Bucket)
		return err
	}
	return errors.New("config: one of project.bucket and project.git is required")
}

// check never shows the URL: it may hold a password.
func (g *gitRepo) check() error {
	u, err := url.Parse(g.URL)
	switch {
	case err != nil || !strings.HasPrefix(g.URL, "https://") || u.Host == "" || strings.Trim(u.Path, "/") == "":
		return errors.New("config: project.git.url must be the https:// URL of a repository; ssh, git and file URLs and local paths are refused")
	case u.User != nil:
		return errors.New("config: project.git.url holds a user or a password: put the token in the key gitToken of the static credential")
	case u.RawQuery != "" || u.ForceQuery || u.Fragment != "":
		return errors.New("config: project.git.url may not have a ? or # part")
	}
	switch {
	case g.Ref == "":
		return errors.New("config: project.git.ref is required: a branch, a tag or a commit")
	case !refRE.MatchString(g.Ref) || strings.Contains(g.Ref, ".."):
		return errors.New("config: project.git.ref is not the name of a branch or tag, or a commit")
	}
	if g.Subdir != "" && !filepath.IsLocal(g.Subdir) {
		return errors.New("config: project.git.subdir must be a folder inside the repository")
	}
	return nil
}

func (t *target) check() error {
	postgres := map[string]bool{"host": t.Host != "", "port": t.Port != 0, "database": t.Database != "", "user": t.User != "", "schema": t.Schema != ""}
	bigquery := map[string]bool{"project": t.Project != "", "dataset": t.Dataset != "", "location": t.Location != "", "maximumBytesBilled": t.MaximumBytesBilled != 0}
	// Fields of the other type are refused when they say something: those
	// with a default (sslmode, priority) are left alone, since a form may
	// write it.
	only := func(others map[string]bool) error {
		for _, name := range []string{"host", "port", "database", "user", "schema", "project", "dataset", "location", "maximumBytesBilled"} {
			if others[name] {
				return fmt.Errorf("config: target.%s is not for type %s", name, t.Type)
			}
		}
		return nil
	}
	if t.Name == "" {
		t.Name = defaultName
	}
	if !nameRE.MatchString(t.Name) {
		return fmt.Errorf("config: target.name %q is not letters, digits, _ and -", t.Name)
	}
	if t.Threads == 0 {
		t.Threads = defaultThreads
	}
	if t.Threads < 0 || t.Threads > maxThreads {
		return fmt.Errorf("config: target.threads is %d, want 1 to %d", t.Threads, maxThreads)
	}
	switch t.Type {
	case typePostgres:
		if err := only(bigquery); err != nil {
			return err
		}
		return t.checkPostgres()
	case typeBigQuery:
		if err := only(postgres); err != nil {
			return err
		}
		return t.checkBigQuery()
	case "":
		return errors.New("config: target.type is required: postgres or bigquery")
	}
	return fmt.Errorf("config: target.type %q is not postgres or bigquery", t.Type)
}

func (t *target) checkPostgres() error {
	for _, f := range []struct{ name, value string }{{"host", t.Host}, {"database", t.Database}, {"user", t.User}, {"schema", t.Schema}} {
		if f.value == "" {
			return fmt.Errorf("config: target.%s is required for postgres", f.name)
		}
		// dbt reads a profile's values as templates.
		if strings.Contains(f.value, "{{") || strings.Contains(f.value, "{%") || strings.Contains(f.value, "{#") ||
			strings.ContainsFunc(f.value, func(r rune) bool { return r < ' ' || r == 0x7f }) {
			return fmt.Errorf("config: target.%s holds a template ({{, {%%, {#) or a control character", f.name)
		}
	}
	if strings.ContainsAny(t.Host, " ,/") {
		return fmt.Errorf("config: target.host %q is not a host name or address", t.Host)
	}
	if t.Port == 0 {
		t.Port = defaultPort
	}
	if t.Port < 0 || t.Port > math.MaxUint16 {
		return fmt.Errorf("config: target.port is %d, want 1 to 65535", t.Port)
	}
	if t.SSLMode == "" {
		t.SSLMode = sslVerifyFull
	}
	if !slices.Contains([]string{"disable", "require", sslVerifyFull}, t.SSLMode) {
		return fmt.Errorf("config: target.sslmode %q is not disable, require or verify-full", t.SSLMode)
	}
	return nil
}

func (t *target) checkBigQuery() error {
	switch {
	case !projectRE.MatchString(t.Project):
		return errors.New("config: target.project is required for bigquery: the ID of a Google Cloud project")
	case !datasetRE.MatchString(t.Dataset):
		return errors.New("config: target.dataset is required for bigquery: letters, digits and _")
	case t.Location != "" && !locationRE.MatchString(t.Location):
		return fmt.Errorf("config: target.location %q is not a location, such as EU or europe-west1", t.Location)
	case t.MaximumBytesBilled < 0:
		return errors.New("config: target.maximumBytesBilled must be at least 1")
	}
	switch t.Priority {
	case "":
		t.Priority = "interactive"
	case "interactive", "batch":
	default:
		return fmt.Errorf("config: target.priority %q is not interactive or batch", t.Priority)
	}
	return nil
}
