//go:build cgo

package main

import (
	"compress/gzip"
	"context"
	"database/sql"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"time"

	duckdb "github.com/duckdb/duckdb-go/v2"
)

// extensionRepo is DuckDB's own extension repository, the one INSTALL
// reads.
const extensionRepo = "https://extensions.duckdb.org"

// maxExtensionBytes bounds one unpacked extension file.
const maxExtensionBytes = 512 << 20

// platformRE is a DuckDB platform name, such as linux_amd64.
var platformRE = regexp.MustCompile(`^[a-z0-9]+(_[a-z0-9]+)+$`)

// fetchExtensions downloads httpfs for this binary's DuckDB version and
// the platform given (such as linux_amd64) from repo into dir, laid out as
// INSTALL lays it out: <dir>/<version>/<platform>/httpfs.duckdb_extension.
// It is what the image's build stage runs, with a binary built for the
// build machine: the image may be for another platform, where its own
// binary cannot run there, and DuckDB itself installs only for the
// platform it runs on.
// DuckDB checks the file's signature when it loads it. When platform is
// this binary's own, the extension is loaded as a check.
func fetchExtensions(ctx context.Context, client *http.Client, repo, dir, platform string) error {
	if !platformRE.MatchString(platform) {
		return fmt.Errorf("platform %q is not a DuckDB platform name such as linux_amd64", platform)
	}
	c, err := duckdb.NewConnector("?"+url.Values{"extension_directory": {dir}}.Encode(), nil)
	if err != nil {
		return err
	}
	db := sql.OpenDB(c)
	defer db.Close()
	var version, own string
	if err := db.QueryRowContext(ctx, "SELECT library_version FROM pragma_version()").Scan(&version); err != nil {
		return fmt.Errorf("DuckDB's version: %w", err)
	}
	if err := db.QueryRowContext(ctx, "PRAGMA platform").Scan(&own); err != nil {
		return fmt.Errorf("DuckDB's platform: %w", err)
	}
	const name = "httpfs.duckdb_extension"
	target := filepath.Join(dir, version, platform, name)
	if err := download(ctx, client, repo+"/"+version+"/"+platform+"/"+name+".gz", target); err != nil {
		return err
	}
	if platform != own {
		return nil
	}
	if _, err := db.ExecContext(ctx, "LOAD httpfs"); err != nil {
		return fmt.Errorf("LOAD httpfs: %w", err)
	}
	return nil
}

// download writes the gunzipped body of u to path, through a temporary
// file beside it.
func download(ctx context.Context, client *http.Client, u, path string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s: %s", u, resp.Status)
	}
	zr, err := gzip.NewReader(resp.Body)
	if err != nil {
		return fmt.Errorf("GET %s: not gzip: %w", u, err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".fetch-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	n, err := io.Copy(tmp, io.LimitReader(zr, maxExtensionBytes+1))
	if cerr := tmp.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return fmt.Errorf("GET %s: %w", u, err)
	}
	if n > maxExtensionBytes {
		return fmt.Errorf("GET %s: more than %d bytes unpacked", u, maxExtensionBytes)
	}
	if n == 0 {
		return fmt.Errorf("GET %s: empty file", u)
	}
	if err := os.Chmod(tmp.Name(), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}

// fetchClient is the build stage's HTTP client.
func fetchClient() *http.Client { return &http.Client{Timeout: 5 * time.Minute} }
