// Command zip-list is the zip-list rill: a source that writes one JSON row
// per file of a zip archive on an HTTP server, reading only the archive's
// index by range requests.
package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"time"

	"runnel.stream/runnel/rills/internal/rill"
	"runnel.stream/runnel/rills/internal/zipremote"
)

type config struct {
	URL     string            `json:"url"`
	Auth    *zipremote.Auth   `json:"auth"`
	Headers map[string]string `json:"headers"`
	Match   string            `json:"match"`
}

// row is one file of the archive.
type row struct {
	URL            string `json:"url"`
	Name           string `json:"name"`
	Size           uint64 `json:"size"`
	CompressedSize uint64 `json:"compressedSize"`
	Method         string `json:"method"`
	CRC32          string `json:"crc32"`
	Modified       string `json:"modified"`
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
	if err := list(ctx, o, stdout, stderr); err != nil {
		if ctx.Err() != nil {
			return 0 // stopped
		}
		fmt.Fprintf(stderr, "zip-list: %v\n", err)
		return 1
	}
	return 0
}

func list(ctx context.Context, o options, stdout, stderr io.Writer) error {
	var cfg config
	if err := rill.ReadConfig(o.configPath, &cfg); err != nil {
		return err
	}
	if cfg.URL == "" {
		return errors.New("config: url is required")
	}
	if cfg.Match != "" {
		if _, err := path.Match(cfg.Match, ""); err != nil {
			return fmt.Errorf("config: match %q is not a valid pattern", cfg.Match)
		}
	}
	zo := zipremote.Options{URL: cfg.URL, Auth: cfg.Auth, Headers: cfg.Headers,
		CredentialsDir: o.credentialsDir, Transport: o.transport, RetryWait: o.retryWait,
		Log: stderr, Name: "zip-list"}
	if err := zo.Validate(); err != nil {
		return err
	}
	u, _ := url.Parse(cfg.URL) // Validate parsed it
	a, err := zipremote.Open(ctx, zo)
	if err != nil {
		return err
	}
	w := bufio.NewWriterSize(stdout, 64<<10)
	n := 0
	for _, f := range a.Files() {
		if f.FileInfo().IsDir() {
			continue
		}
		if cfg.Match != "" {
			if ok, _ := path.Match(cfg.Match, f.Name); !ok {
				continue
			}
		}
		b, err := rill.Marshal(row{URL: cfg.URL, Name: f.Name, Size: f.UncompressedSize64,
			CompressedSize: f.CompressedSize64, Method: zipremote.Method(f),
			CRC32: fmt.Sprintf("%08x", f.CRC32), Modified: f.Modified.UTC().Format(time.RFC3339)})
		if err != nil {
			return err
		}
		w.Write(b)
		if err := w.WriteByte('\n'); err != nil {
			return fmt.Errorf("writing: %w", err)
		}
		n++
	}
	if err := w.Flush(); err != nil {
		return fmt.Errorf("writing: %w", err)
	}
	req, read := a.Stats()
	fmt.Fprintf(stderr, "zip-list: %d rows from %s (%d requests, %d bytes read)\n", n, zipremote.SafeURL(u), req, read)
	return nil
}
