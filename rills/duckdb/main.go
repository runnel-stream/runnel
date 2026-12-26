//go:build cgo

// Command duckdb is the duckdb rill: a source that runs one DuckDB SQL
// query and writes its result as NDJSON or CSV. Credentials for S3 and
// GCS come from the node's aws and gcp credentials, served by the shim,
// as DuckDB secrets made before the query and made again before each
// credential expires.
package main

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	duckdb "github.com/duckdb/duckdb-go/v2"
	"k8s.io/utils/clock"

	"runnel.stream/runnel/rills/internal/rill"
)

type config struct {
	SQL    string `json:"sql"`
	Format string `json:"format"` // ndjson (default) or csv
	// Region is the S3 region of the aws secret; "" takes AWS_REGION or
	// AWS_DEFAULT_REGION.
	Region string `json:"region"`
}

// env is what the rill reads of its pod; tests replace it.
type env struct {
	getenv    func(string) string
	tokensDir string // the shim's token files, /runnel/tokens/<kind>
	extDir    string // DuckDB's extension directory, httpfs installed in it
	tempDir   string // where DuckDB spills
	clk       clock.Clock
	http      *http.Client
}

// extensionDir is where the image installs httpfs at build time
// (rills/Dockerfile); DUCKDB_EXTENSION_DIRECTORY overrides it.
const extensionDir = "/usr/local/lib/duckdb/extensions"

func defaultEnv() env {
	ext := os.Getenv("DUCKDB_EXTENSION_DIRECTORY")
	if ext == "" {
		ext = extensionDir
	}
	return env{
		getenv:    os.Getenv,
		tokensDir: "/runnel/tokens",
		extDir:    ext,
		tempDir:   filepath.Join(os.TempDir(), "duckdb"),
		clk:       clock.RealClock{},
	}
}

func main() {
	if len(os.Args) == 4 && os.Args[1] == "fetch-extensions" {
		// The image's build stage: this binary, built for the build
		// machine, downloads httpfs for the image's platform into the
		// directory given (fetch.go).
		if err := fetchExtensions(context.Background(), fetchClient(), extensionRepo, os.Args[2], os.Args[3]); err != nil {
			fmt.Fprintf(os.Stderr, "duckdb: %v\n", err)
			os.Exit(1)
		}
		return
	}
	ctx, stop := rill.SignalContext()
	defer stop()
	os.Exit(runWith(ctx, rill.ConfigPath, os.Stdout, os.Stderr, defaultEnv()))
}

func runWith(ctx context.Context, configPath string, stdout, stderr io.Writer, e env) int {
	if err := query(ctx, configPath, stdout, stderr, e); err != nil {
		if ctx.Err() != nil {
			return 0 // stopped
		}
		fmt.Fprintf(stderr, "duckdb: %v\n", err)
		return 1
	}
	return 0
}

func query(ctx context.Context, configPath string, stdout, stderr io.Writer, e env) error {
	var cfg config
	if err := rill.ReadConfig(configPath, &cfg); err != nil {
		return err
	}
	cfg.SQL = strings.TrimSpace(cfg.SQL)
	if cfg.SQL == "" {
		return errors.New("config: sql is required")
	}
	switch cfg.Format {
	case "":
		cfg.Format = "ndjson"
	case "ndjson", "csv":
	default:
		return fmt.Errorf("config: format %q is not ndjson or csv", cfg.Format)
	}

	db, err := open(e)
	if err != nil {
		return err
	}
	defer db.Close()

	r, next, err := setup(ctx, db, e, cfg.Region, stderr)
	if err != nil {
		return err
	}
	rctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); r.loop(rctx, next) }()
	defer func() { cancel(); <-done }()

	rows, err := db.QueryContext(ctx, cfg.SQL)
	if err != nil {
		return err
	}
	defer rows.Close()
	w := bufio.NewWriterSize(stdout, 256<<10)
	if cfg.Format == "csv" {
		err = writeCSV(rows, w)
	} else {
		err = writeNDJSON(rows, w)
	}
	if ferr := w.Flush(); err == nil && ferr != nil {
		err = fmt.Errorf("writing: %w", ferr)
	}
	return err
}

// setup loads httpfs when the node has credentials, makes their secrets,
// and then locks DuckDB's configuration, so that the query cannot turn on
// extension downloads or change where extensions come from. Secrets can
// still be replaced after the lock. It returns the refresher and when it
// is next due.
func setup(ctx context.Context, db *sql.DB, e env, region string, stderr io.Writer) (*refresher, time.Time, error) {
	exec := func(ctx context.Context, stmt string, _ []string) error {
		_, err := db.ExecContext(ctx, stmt)
		return err
	}
	r := newRefresher(e, region, stderr, exec)
	if len(r.sources) > 0 {
		// The secret types come with httpfs, installed in the image.
		if _, err := db.ExecContext(ctx, "LOAD httpfs"); err != nil {
			fmt.Fprintf(stderr, "credential %s: the httpfs extension does not load, so no secret is made: %v\n", r.kinds(), err)
			r.sources = nil
		}
	}
	next := r.refresh(ctx)
	if _, err := db.ExecContext(ctx, "SET lock_configuration = true"); err != nil {
		return nil, time.Time{}, fmt.Errorf("locking the configuration: %w", err)
	}
	return r, next, nil
}

// open opens an in-memory DuckDB that loads extensions only from e.extDir
// and never downloads one.
func open(e env) (*sql.DB, error) {
	q := url.Values{}
	q.Set("extension_directory", e.extDir)
	q.Set("autoinstall_known_extensions", "false")
	q.Set("autoload_known_extensions", "true")
	q.Set("allow_community_extensions", "false")
	q.Set("temp_directory", e.tempDir)
	c, err := duckdb.NewConnector("?"+q.Encode(), nil)
	if err != nil {
		return nil, fmt.Errorf("opening DuckDB: %w", err)
	}
	return sql.OpenDB(c), nil
}

// scanRows calls f with each row's values, normalised for JSON.
func scanRows(rows *sql.Rows, f func(vals []any) error) error {
	types, err := rows.ColumnTypes()
	if err != nil {
		return err
	}
	vals := make([]any, len(types))
	ptrs := make([]any, len(types))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return err
		}
		out := make([]any, len(vals))
		for i, v := range vals {
			out[i] = normalize(v, types[i].DatabaseTypeName())
		}
		if err := f(out); err != nil {
			return fmt.Errorf("writing: %w", err)
		}
	}
	return rows.Err()
}

func writeNDJSON(rows *sql.Rows, w io.Writer) error {
	cols, err := rows.Columns()
	if err != nil {
		return err
	}
	keys := make([][]byte, len(cols))
	for i, c := range cols {
		if keys[i], err = rill.Marshal(c); err != nil {
			return err
		}
	}
	var line []byte
	return scanRows(rows, func(vals []any) error {
		line = append(line[:0], '{')
		for i, v := range vals {
			if i > 0 {
				line = append(line, ',')
			}
			line = append(line, keys[i]...)
			line = append(line, ':')
			b, err := rill.Marshal(v)
			if err != nil {
				return fmt.Errorf("column %s: %w", cols[i], err)
			}
			line = append(line, b...)
		}
		line = append(line, '}', '\n')
		_, err := w.Write(line)
		return err
	})
}

func writeCSV(rows *sql.Rows, w io.Writer) error {
	cols, err := rows.Columns()
	if err != nil {
		return err
	}
	cw := csv.NewWriter(w)
	if err := cw.Write(cols); err != nil {
		return err
	}
	rec := make([]string, len(cols))
	err = scanRows(rows, func(vals []any) error {
		for i, v := range vals {
			s, err := csvField(v)
			if err != nil {
				return fmt.Errorf("column %s: %w", cols[i], err)
			}
			rec[i] = s
		}
		return cw.Write(rec)
	})
	cw.Flush()
	if err == nil {
		err = cw.Error()
	}
	return err
}

// csvField is v as a CSV field: NULL empty, scalars as they print, lists,
// structs and maps as compact JSON.
func csvField(v any) (string, error) {
	switch x := v.(type) {
	case nil:
		return "", nil
	case string:
		return x, nil
	case json.Number:
		return string(x), nil
	case bool:
		return strconv.FormatBool(x), nil
	case int64, int32, int16, int8, int, uint64, uint32, uint16, uint8, uint:
		return fmt.Sprint(x), nil
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64), nil
	case float32:
		return strconv.FormatFloat(float64(x), 'g', -1, 32), nil
	}
	b, err := rill.Marshal(v)
	return string(b), err
}

// normalize makes a value DuckDB's driver scans fit for JSON: dates and
// times as ISO 8601 strings, decimals and huge integers as exact numbers,
// UUIDs as their text, blobs as base64, maps with string keys, NaN and
// infinities as strings, unions as their value. dbType is the column's
// DuckDB type name ("" inside lists, structs and maps).
func normalize(v any, dbType string) any {
	switch x := v.(type) {
	case nil:
		return nil
	case time.Time:
		switch {
		case dbType == "DATE":
			return x.Format(time.DateOnly)
		case dbType == "TIME":
			return x.Format("15:04:05.999999")
		}
		return x.Format(time.RFC3339Nano)
	case []byte:
		if dbType == "UUID" && len(x) == 16 {
			u := duckdb.UUID(x)
			return u.String()
		}
		return base64.StdEncoding.EncodeToString(x)
	case duckdb.UUID:
		return x.String()
	case duckdb.Decimal:
		return json.Number(x.String())
	case *big.Int:
		return json.Number(x.String())
	case float64:
		return finite(x)
	case float32:
		return finite(float64(x))
	case duckdb.Union:
		return normalize(x.Value, "")
	case duckdb.Map:
		m := make(map[string]any, len(x))
		for k, val := range x {
			ks, ok := normalize(k, "").(string)
			if !ok {
				b, _ := rill.Marshal(normalize(k, ""))
				ks = string(b)
			}
			m[ks] = normalize(val, "")
		}
		return m
	case map[string]any:
		m := make(map[string]any, len(x))
		for k, val := range x {
			m[k] = normalize(val, "")
		}
		return m
	case []any:
		l := make([]any, len(x))
		for i, val := range x {
			l[i] = normalize(val, "")
		}
		return l
	}
	return v
}

// finite is f, or its name when JSON has no number for it.
func finite(f float64) any {
	switch {
	case math.IsNaN(f):
		return "NaN"
	case math.IsInf(f, 1):
		return "Infinity"
	case math.IsInf(f, -1):
		return "-Infinity"
	}
	return f
}
