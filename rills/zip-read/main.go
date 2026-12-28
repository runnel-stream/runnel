// Command zip-read is the zip-read rill: a source that writes the content
// of files of a zip archive on an HTTP server, one after another, read by
// range requests, decompressed and checked.
package main

import (
	"archive/zip"
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"runnel.stream/runnel/rills/internal/rill"
	"runnel.stream/runnel/rills/internal/zipremote"
)

type config struct {
	URL     string            `json:"url"`
	Auth    *zipremote.Auth   `json:"auth"`
	Headers map[string]string `json:"headers"`
	Member  *string           `json:"member"`
	Members []string          `json:"members"`
}

type options struct {
	configPath     string
	credentialsDir string
	retryWait      time.Duration     // the first wait before a retry; doubles
	transport      http.RoundTripper // nil: http.DefaultTransport
}

func main() {
	rill.CleanStart()
	ctx, stop := rill.SignalContext()
	defer stop()
	os.Exit(run(ctx, options{configPath: rill.ConfigPath, credentialsDir: zipremote.CredentialsDir, retryWait: time.Second},
		os.Stdout, os.Stderr))
}

func run(ctx context.Context, o options, stdout, stderr io.Writer) int {
	if err := read(ctx, o, stdout, stderr); err != nil {
		if ctx.Err() != nil {
			return 0 // stopped
		}
		fmt.Fprintf(stderr, "zip-read: %v\n", err)
		return 1
	}
	return 0
}

// names checks that exactly one of member and members is given and returns
// the names to read, in order.
func (c config) names() ([]string, error) {
	switch {
	case c.Member != nil && c.Members != nil:
		return nil, errors.New("config: give one of member and members, not both")
	case c.Member != nil:
		if *c.Member == "" {
			return nil, errors.New("config: member is empty")
		}
		return []string{*c.Member}, nil
	case c.Members != nil:
		if len(c.Members) == 0 {
			return nil, errors.New("config: members is empty")
		}
		for i, n := range c.Members {
			if n == "" {
				return nil, fmt.Errorf("config: members[%d] is empty", i)
			}
		}
		return c.Members, nil
	}
	return nil, errors.New("config: give one of member and members")
}

func read(ctx context.Context, o options, stdout, stderr io.Writer) error {
	var cfg config
	if err := rill.ReadConfig(o.configPath, &cfg); err != nil {
		return err
	}
	if cfg.URL == "" {
		return errors.New("config: url is required")
	}
	names, err := cfg.names()
	if err != nil {
		return err
	}
	zo := zipremote.Options{URL: cfg.URL, Auth: cfg.Auth, Headers: cfg.Headers,
		CredentialsDir: o.credentialsDir, Transport: o.transport, RetryWait: o.retryWait,
		Log: stderr, Name: "zip-read"}
	if err := zo.Validate(); err != nil {
		return err
	}
	u, _ := url.Parse(cfg.URL) // Validate parsed it
	a, err := zipremote.Open(ctx, zo)
	if err != nil {
		return err
	}
	// Every name is looked up before the first byte is written.
	files, err := lookup(a.Files(), names)
	if err != nil {
		return err
	}
	w := bufio.NewWriterSize(stdout, 64<<10)
	var total int64
	for _, f := range files {
		n, err := a.Read(ctx, f, w)
		total += n
		if err != nil {
			_ = w.Flush()
			return err
		}
		fmt.Fprintf(stderr, "zip-read: %s: %d bytes\n", f.Name, n)
	}
	if err := w.Flush(); err != nil {
		return fmt.Errorf("writing: %w", err)
	}
	req, got := a.Stats()
	fmt.Fprintf(stderr, "zip-read: %d files, %d bytes from %s (%d requests, %d bytes read)\n",
		len(files), total, zipremote.SafeURL(u), req, got)
	return nil
}

// lookup finds each name among the archive's files (the first of a name
// given twice in the index) and refuses what Read cannot read.
func lookup(all []*zip.File, names []string) ([]*zip.File, error) {
	byName := make(map[string]*zip.File, len(all))
	for _, f := range all {
		if _, ok := byName[f.Name]; !ok {
			byName[f.Name] = f
		}
	}
	files := make([]*zip.File, len(names))
	for i, n := range names {
		f, ok := byName[n]
		switch {
		case !ok:
			return nil, fmt.Errorf("%s: no such file in the zip", n)
		case strings.HasSuffix(n, "/"):
			return nil, fmt.Errorf("%s is a directory", n)
		case f.Flags&1 != 0:
			return nil, fmt.Errorf("%s is encrypted, which is not supported", n)
		case f.Method != zip.Store && f.Method != zip.Deflate:
			return nil, fmt.Errorf("%s uses compression method %s; only store and deflate are supported", n, zipremote.Method(f))
		}
		files[i] = f
	}
	return files, nil
}
