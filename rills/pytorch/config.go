package main

import (
	"errors"
	"path/filepath"
	"slices"
	"strings"

	"runnel.stream/runnel/rills/internal/bucket"
	"runnel.stream/runnel/rills/internal/fetch"
	"runnel.stream/runnel/rills/internal/rill"
)

type config struct {
	Code       string      `json:"code"`    // the program, or
	Package    string      `json:"package"` // where it is
	Entry      string      `json:"entry"`   // the file of the package to run
	Args       []string    `json:"args"`
	Packages   []string    `json:"packages"` // for pip
	Checkpoint *checkpoint `json:"checkpoint"`
	Region     string      `json:"region"` // for S3
}

type checkpoint struct {
	URL         string `json:"url"`
	SyncSeconds *int   `json:"syncSeconds"`
}

const (
	defaultEntry       = "main.py"
	defaultSyncSeconds = 60
	minSyncSeconds     = 10
)

// readConfig reads and checks the config and fills in its defaults. Its
// errors never show the program.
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
	hasCode := strings.TrimSpace(c.Code) != ""
	switch {
	case hasCode && c.Package != "":
		return errors.New("config: code and package are both set: give one")
	case !hasCode && c.Package == "":
		return errors.New("config: one of code and package is required")
	case hasCode && c.Entry != "":
		return errors.New("config: entry needs package")
	}
	if c.Package != "" {
		if _, err := fetch.ParsePackage("package", c.Package); err != nil {
			return err
		}
	}
	if c.Entry == "" {
		c.Entry = defaultEntry
	}
	if !filepath.IsLocal(c.Entry) || filepath.Clean(c.Entry) == "." {
		return errors.New("config: entry must be a file inside the package")
	}
	if err := checkPackages(c.Packages); err != nil {
		return err
	}
	if c.Checkpoint == nil {
		return nil
	}
	u, err := bucket.Parse(c.Checkpoint.URL)
	if err != nil || !fetch.IsPrefix(u) {
		return errors.New("config: checkpoint.url must be a gs:// or s3:// prefix ending in /")
	}
	if err := fetch.CheckKey("checkpoint.url", u, c.Checkpoint.URL); err != nil {
		return err
	}
	if c.Checkpoint.SyncSeconds == nil {
		n := defaultSyncSeconds
		c.Checkpoint.SyncSeconds = &n
	}
	if *c.Checkpoint.SyncSeconds < minSyncSeconds {
		return errors.New("config: checkpoint.syncSeconds must be at least 10")
	}
	return nil
}

// childEnv is the environment of the program. boto3 reads only
// AWS_DEFAULT_REGION and the SDK for Go only AWS_REGION, so the config's
// region goes to both, unless the node has set either.
func childEnv(environ []string, region, checkpointDir string) []string {
	env := slices.Clone(environ)
	set := slices.ContainsFunc(environ, func(kv string) bool {
		k, v, _ := strings.Cut(kv, "=")
		return v != "" && (k == "AWS_REGION" || k == "AWS_DEFAULT_REGION")
	})
	if region != "" && !set {
		env = append(env, "AWS_REGION="+region, "AWS_DEFAULT_REGION="+region)
	}
	if checkpointDir != "" {
		env = append(env, "RUNNEL_CHECKPOINT_DIR="+checkpointDir)
	}
	return env
}
