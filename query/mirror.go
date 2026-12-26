// Package query is runnel-query, the sidecar of the console that answers
// read-only SQL over the run history. It mirrors history/runs/,
// history/mints/ and history/cost/ from the coordinator's read API (the
// routes /read/v1/history/list and /read/v1/history/object, which allow
// the console's service account only) into a local cache, and DuckDB reads
// the cache through the views runs, run_records, mints and cost.
//
// It is its own Go module: DuckDB needs cgo, and the root module stays
// CGO-free. The layout it mirrors is internal/history's (keys.go and
// parquet.go there), copied here as the few patterns it needs, since an
// internal package of another module cannot be imported.
package query

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"
)

// The read API's history routes (internal/readapi/history.go).
const (
	listPath   = "/read/v1/history/list"
	objectPath = "/read/v1/history/object"
)

const (
	// QuickInterval is how often today's and yesterday's folders are
	// listed; FullInterval how often all of history/runs/,
	// history/mints/ and history/cost/ are (catching compaction of older
	// days and deletions under them).
	QuickInterval = 5 * time.Second
	FullInterval  = 5 * time.Minute

	// fetchers is how many objects are read at once: the object route
	// reads at most 4 at once for everyone, past which it answers 503.
	fetchers = 4
	// maxTries bounds the reads of one object answered 503 in one sync.
	maxTries = 8
	// maxKeyFailures is how many syncs may fail to read one object (an
	// error other than 404 and 422, or 503 maxTries times) before it is
	// given up and logged, to be tried again by a full sync after
	// GiveUpRetry (unlike a 422, which is never asked again). Between them
	// it waits keyRetry (QuickInterval), doubling, at most maxKeyWait.
	maxKeyFailures = 8
	maxKeyWait     = 5 * time.Minute
	// GiveUpRetry is how long a key given up waits before a full sync
	// tries it again (a 422 is never tried again).
	GiveUpRetry = 30 * time.Minute
	// callTimeout bounds one call of the read API.
	callTimeout = 2 * time.Minute
	// maxListing bounds the answer of one listing page (1000 keys).
	maxListing = 4 << 20
	// maxObject is the most the object route serves (72 MiB).
	maxObject = 72 << 20
	// maxError of an error answer is logged.
	maxError = 512
)

// Kinds of mirrored object, as their keys tell.
type kind int

const (
	kindNone     kind = iota
	kindRunJSON       // history/runs/day=D/<uid>/<nanos %020d>.json
	kindRunPart       // history/runs/compact/day=D/hour=HH-part-<n>.parquet
	kindMintJSON      // history/mints/day=D/<coordinator>-<seq>.ndjson
	kindMintPart      // history/mints/compact/day=D/hour=HH-part-<n>.parquet
	kindCostJSON      // history/cost/day=D/<coordinator>-<seq>.ndjson
	kindCostPart      // history/cost/compact/day=D/hour=HH-part-<n>.parquet
)

const (
	dayRE  = `day=\d{4}-\d{2}-\d{2}`
	nameRE = `[A-Za-z0-9][A-Za-z0-9._-]*`
	partRE = `hour=\d{2}-part-\d+\.parquet`
)

var (
	runJSONRE  = regexp.MustCompile(`^history/runs/` + dayRE + `/` + nameRE + `/\d{20}\.json$`)
	runPartRE  = regexp.MustCompile(`^history/runs/compact/` + dayRE + `/` + partRE + `$`)
	mintJSONRE = regexp.MustCompile(`^history/mints/` + dayRE + `/` + nameRE + `\.ndjson$`)
	mintPartRE = regexp.MustCompile(`^history/mints/compact/` + dayRE + `/` + partRE + `$`)
	costJSONRE = regexp.MustCompile(`^history/cost/` + dayRE + `/` + nameRE + `\.ndjson$`)
	costPartRE = regexp.MustCompile(`^history/cost/compact/` + dayRE + `/` + partRE + `$`)
)

// kindOf tells what key is; kindNone for anything not mirrored (the
// index, keys of another shape). A key of a kind has no "." or ".."
// element, so it is safe to join to the cache directory.
func kindOf(key string) kind {
	switch {
	case runJSONRE.MatchString(key):
		return kindRunJSON
	case runPartRE.MatchString(key):
		return kindRunPart
	case mintJSONRE.MatchString(key):
		return kindMintJSON
	case mintPartRE.MatchString(key):
		return kindMintPart
	case costJSONRE.MatchString(key):
		return kindCostJSON
	case costPartRE.MatchString(key):
		return kindCostPart
	}
	return kindNone
}

func (k kind) part() bool { return k == kindRunPart || k == kindMintPart || k == kindCostPart }

// cachePath is where key is kept under the cache directory dir.
func cachePath(dir, key string) string { return filepath.Join(dir, filepath.FromSlash(key)) }

// Client reads the history routes of the coordinator's read API as the
// console: a projected token of the coordinator's audience, read from its
// file before every request (the kubelet rotates it), and the CA bundle
// in its file, read for every new connection (the operator renews it).
type Client struct {
	base      string
	tokenFile string
	hc        *http.Client
}

// NewClient returns a Client of the coordinator at baseURL (https, or
// http for one without TLS), with the token in tokenFile, trusting the CA
// bundle in caFile (empty: the system's roots). Neither file is read here.
func NewClient(baseURL, tokenFile, caFile string) (*Client, error) {
	u, err := url.Parse(baseURL)
	if err != nil {
		return nil, fmt.Errorf("coordinator URL %q: %w", baseURL, err)
	}
	if (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" || strings.Trim(u.Path, "/") != "" ||
		u.RawQuery != "" || u.Fragment != "" || u.User != nil {
		return nil, fmt.Errorf("coordinator URL %q is not http(s)://host:port", baseURL)
	}
	if tokenFile == "" {
		return nil, errors.New("the coordinator token file is required")
	}
	host := u.Hostname()
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.Proxy = nil
	tr.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		cfg := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: host}
		if caFile != "" {
			b, err := os.ReadFile(caFile)
			if err != nil {
				return nil, fmt.Errorf("the coordinator's CA bundle: %w", err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(b) {
				return nil, fmt.Errorf("the coordinator's CA bundle %s holds no PEM certificate", caFile)
			}
			cfg.RootCAs = pool
		}
		return (&tls.Dialer{Config: cfg}).DialContext(ctx, network, addr)
	}
	hc := &http.Client{Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return &Client{base: u.Scheme + "://" + u.Host, tokenFile: tokenFile, hc: hc}, nil
}

// statusError is an answer of the read API other than 200.
type statusError struct {
	code int
	msg  string
}

func (e *statusError) Error() string { return fmt.Sprintf("read API answered %d: %s", e.code, e.msg) }

func statusOf(err error) int {
	var se *statusError
	if errors.As(err, &se) {
		return se.code
	}
	return 0
}

// get reads path?query, at most limit bytes of its answer.
func (c *Client) get(ctx context.Context, path string, q url.Values, limit int64) ([]byte, error) {
	b, err := os.ReadFile(c.tokenFile)
	if err != nil {
		return nil, fmt.Errorf("reading the coordinator token: %w", err)
	}
	tok := string(bytes.TrimSpace(b))
	if tok == "" {
		return nil, fmt.Errorf("the coordinator token file %s is empty", c.tokenFile)
	}
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+path+"?"+q.Encode(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	resp, err := c.hc.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, maxError))
		return nil, &statusError{code: resp.StatusCode, msg: strings.TrimSpace(string(msg))}
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("%s: answer longer than %d bytes", path, limit)
	}
	return data, nil
}

// List returns every key under prefix (relative to the store prefix,
// history/…), following the pages.
func (c *Client) List(ctx context.Context, prefix string) ([]string, error) {
	var keys []string
	after := ""
	for {
		q := url.Values{"prefix": {prefix}}
		if after != "" {
			q.Set("after", after)
		}
		data, err := c.get(ctx, listPath, q, maxListing)
		if err != nil {
			return nil, fmt.Errorf("listing %s: %w", prefix, err)
		}
		var page struct {
			Objects []struct {
				Key string `json:"key"`
			} `json:"objects"`
			Next string `json:"next"`
		}
		if err := json.Unmarshal(data, &page); err != nil {
			return nil, fmt.Errorf("listing %s: %w", prefix, err)
		}
		for _, o := range page.Objects {
			keys = append(keys, o.Key)
		}
		if page.Next == "" {
			return keys, nil
		}
		if page.Next <= after {
			return nil, fmt.Errorf("listing %s: page after %q does not advance", prefix, after)
		}
		after = page.Next
	}
}

// Get returns the bytes of key.
func (c *Client) Get(ctx context.Context, key string) ([]byte, error) {
	return c.get(ctx, objectPath, url.Values{"key": {key}}, maxObject)
}

// Mirror keeps the run records, mint audits and cost points of the
// history in Dir, each object at its key's path. Objects are immutable:
// each is read once. Objects gone from a listing (JSON deleted by
// compaction) are removed after Apply has been told. A restart reads
// everything again.
type Mirror struct {
	Client *Client
	Dir    string
	// Apply is told, after the new objects are written to Dir and before
	// the gone ones are removed from it, the keys added and removed. When
	// it fails the sync fails: the added are dropped again, and the
	// removed kept, so that the next sync tells them again.
	Apply func(added, removed []string) error
	// Now is the clock that names today and yesterday (UTC).
	Now func() time.Time
	// Log is where failures are logged; nil: slog.Default().
	Log *slog.Logger

	retryBase time.Duration // first wait after a 503 (default 200ms)
	keyRetry  time.Duration // first wait after a failed sync of a key (default QuickInterval)
	giveUp    time.Duration // wait of a given-up key (default GiveUpRetry)

	mu      sync.Mutex
	have    map[string]bool      // keys in Dir
	skipped map[string]bool      // keys refused (422): never asked again
	failing map[string]*failure  // keys whose reads failed, not given up yet
	givenUp map[string]time.Time // keys given up → when a full sync tries them again
	synced  bool
}

// failure is how often a key failed and when it is read again.
type failure struct {
	fails   int
	retryAt time.Time
}

// errFetch is a sync whose listings were all read but some objects not.
var errFetch = errors.New("objects could not be read")

// Path is where key is kept.
func (m *Mirror) Path(key string) string { return cachePath(m.Dir, key) }

// Synced reports whether a full sync has finished: every listing read and
// every key in it tried once (some may have failed; see Failing).
func (m *Mirror) Synced() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.synced
}

// Failing is how many keys failed to be read and are retried soon, and
// how many are skipped: refused as too large (for good), or given up
// (tried again by a full sync after GiveUpRetry).
func (m *Mirror) Failing() (failing, skipped int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.failing), len(m.skipped) + len(m.givenUp)
}

func (m *Mirror) log() *slog.Logger {
	if m.Log != nil {
		return m.Log
	}
	return slog.Default()
}

// scopes are the prefixes a sync lists: all of history/runs/,
// history/mints/ and history/cost/ when full, else the folders of today
// and yesterday. The JSON folders come first: compaction writes a Parquet
// part before it deletes the JSON, so JSON gone from a listing is in a
// part the later listing of the compact folders shows.
func (m *Mirror) scopes(full bool) []string {
	if full {
		return []string{"history/runs/", "history/mints/", "history/cost/"}
	}
	now := time.Now
	if m.Now != nil {
		now = m.Now
	}
	t := now().UTC()
	days := []string{t.Format("2006-01-02"), t.AddDate(0, 0, -1).Format("2006-01-02")}
	var out []string
	for _, sub := range []string{"runs/", "mints/", "cost/", "runs/compact/", "mints/compact/", "cost/compact/"} {
		for _, d := range days {
			out = append(out, "history/"+sub+"day="+d+"/")
		}
	}
	return out
}

// Sync lists the scopes (see scopes), reads the objects not in Dir yet
// (but those failing and waiting for their retry), tells Apply, and
// removes the objects gone from the listings. A full sync whose listings
// were all read marks the mirror synced, even when some objects failed
// (errFetch): they are retried, then given up (maxKeyFailures), and a
// given-up key is tried again by a full sync after GiveUpRetry. While a
// Parquet part is failing or given up, no JSON is removed: it may be what
// the part holds.
func (m *Mirror) Sync(ctx context.Context, full bool) error {
	m.mu.Lock()
	if m.have == nil {
		m.have, m.skipped, m.failing = map[string]bool{}, map[string]bool{}, map[string]*failure{}
		m.givenUp = map[string]time.Time{}
	}
	m.mu.Unlock()

	scopes := m.scopes(full)
	listed := map[string]bool{}
	for _, p := range scopes {
		keys, err := m.Client.List(ctx, p)
		if err != nil {
			return err
		}
		for _, k := range keys {
			if kindOf(k) != kindNone {
				listed[k] = true
			}
		}
	}

	m.mu.Lock()
	var todo []string
	now := time.Now()
	for k := range m.failing {
		if !listed[k] && underAny(k, scopes) {
			delete(m.failing, k) // gone upstream
		}
	}
	for k := range m.givenUp {
		if !listed[k] && underAny(k, scopes) {
			delete(m.givenUp, k)
		}
	}
	for k := range listed {
		if f := m.failing[k]; f != nil && now.Before(f.retryAt) {
			continue
		}
		if at, ok := m.givenUp[k]; ok && (!full || now.Before(at)) {
			continue
		}
		if !m.have[k] && !m.skipped[k] {
			todo = append(todo, k)
		}
	}
	m.mu.Unlock()

	added, failed := m.fetchAll(ctx, todo)
	var removed []string
	m.mu.Lock()
	partFailed := false
	for k := range m.failing {
		partFailed = partFailed || kindOf(k).part()
	}
	for k := range m.givenUp {
		partFailed = partFailed || kindOf(k).part()
	}
	for k := range m.have {
		if listed[k] || !underAny(k, scopes) {
			continue
		}
		if partFailed && !kindOf(k).part() {
			continue
		}
		removed = append(removed, k)
	}
	m.mu.Unlock()

	if len(added) > 0 || len(removed) > 0 {
		if err := m.Apply(added, removed); err != nil {
			for _, k := range added {
				_ = os.Remove(m.Path(k))
			}
			return fmt.Errorf("applying the mirrored changes: %w", err)
		}
	}
	m.mu.Lock()
	for _, k := range added {
		m.have[k] = true
	}
	for _, k := range removed {
		delete(m.have, k)
	}
	m.mu.Unlock()
	for _, k := range removed {
		if err := os.Remove(m.Path(k)); err != nil && !errors.Is(err, os.ErrNotExist) {
			m.log().Warn("removing a mirrored object", "key", k, "err", err)
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if full {
		m.mu.Lock()
		m.synced = true
		m.mu.Unlock()
	}
	if failed > 0 {
		return fmt.Errorf("%d of %d %w", failed, len(todo), errFetch)
	}
	return nil
}

func underAny(key string, prefixes []string) bool {
	for _, p := range prefixes {
		if strings.HasPrefix(key, p) {
			return true
		}
	}
	return false
}

// fetchAll reads keys into Dir, fetchers at once. It returns the keys
// written and how many failed. An object gone meanwhile (404) or refused
// as too large (422, logged, never asked again) is no failure. A failed
// key is recorded in failing, to be read again after a doubling wait, and
// given up after maxKeyFailures.
func (m *Mirror) fetchAll(ctx context.Context, keys []string) (added []string, failed int) {
	var mu sync.Mutex
	work := make(chan string)
	var wg sync.WaitGroup
	for range min(fetchers, len(keys)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for k := range work {
				err := m.fetch(ctx, k)
				mu.Lock()
				m.mu.Lock()
				switch code := statusOf(err); {
				case err == nil:
					added = append(added, k)
					delete(m.failing, k)
					delete(m.givenUp, k)
				case code == http.StatusNotFound:
					delete(m.failing, k)
					delete(m.givenUp, k)
				case code == http.StatusUnprocessableEntity:
					m.log().Warn("the read API refuses a history object as too large; skipped", "key", k, "err", err)
					m.skipped[k] = true
					delete(m.failing, k)
					delete(m.givenUp, k)
				case ctx.Err() != nil:
					failed++ // stopping: not the object's fault
				default:
					failed++
					if _, ok := m.givenUp[k]; ok {
						m.givenUp[k] = time.Now().Add(m.giveUpWait())
						m.log().Error("a given-up history object still fails; tried again later",
							"key", k, "retryIn", m.giveUpWait(), "err", err)
						break
					}
					f := m.failing[k]
					if f == nil {
						f = &failure{}
						m.failing[k] = f
					}
					f.fails++
					if f.fails >= maxKeyFailures {
						m.log().Error("giving up a history object after repeated failures; tried again later",
							"key", k, "failures", f.fails, "retryIn", m.giveUpWait(), "err", err)
						m.givenUp[k] = time.Now().Add(m.giveUpWait())
						delete(m.failing, k)
						break
					}
					base := m.keyRetry
					if base == 0 {
						base = QuickInterval
					}
					wait := min(base<<(f.fails-1), maxKeyWait)
					f.retryAt = time.Now().Add(wait)
					m.log().Warn("reading a history object; retried later", "key", k,
						"failures", f.fails, "retryIn", wait, "err", err)
				}
				m.mu.Unlock()
				mu.Unlock()
			}
		}()
	}
	for _, k := range keys {
		work <- k
	}
	close(work)
	wg.Wait()
	return added, failed
}

func (m *Mirror) giveUpWait() time.Duration {
	if m.giveUp == 0 {
		return GiveUpRetry
	}
	return m.giveUp
}

// fetch reads key into its path (written whole, then renamed), reading
// again after a 503 with a doubling wait.
func (m *Mirror) fetch(ctx context.Context, key string) error {
	wait := m.retryBase
	if wait == 0 {
		wait = 200 * time.Millisecond
	}
	var data []byte
	var err error
	for try := 1; ; try++ {
		data, err = m.Client.Get(ctx, key)
		if statusOf(err) != http.StatusServiceUnavailable || try == maxTries {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
		wait = min(2*wait, 5*time.Second)
	}
	if err != nil {
		return err
	}
	p := m.Path(key)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return err
	}
	tmpDir := filepath.Join(m.Dir, ".tmp")
	if err := os.MkdirAll(tmpDir, 0o755); err != nil {
		return err
	}
	f, err := os.CreateTemp(tmpDir, "obj-*")
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		os.Remove(f.Name())
		return err
	}
	if err := f.Close(); err != nil {
		os.Remove(f.Name())
		return err
	}
	if err := os.Rename(f.Name(), p); err != nil {
		os.Remove(f.Name())
		return err
	}
	return nil
}

// Run syncs until ctx ends: a full sync first and every FullInterval
// (and again after one whose listings failed, until they are read), a
// quick one every QuickInterval between them.
func (m *Mirror) Run(ctx context.Context) {
	lastFull := time.Time{}
	fullOK := false
	t := time.NewTicker(QuickInterval)
	defer t.Stop()
	for {
		full := !fullOK || time.Since(lastFull) >= FullInterval
		start := time.Now()
		err := m.Sync(ctx, full)
		if ctx.Err() != nil {
			return
		}
		if full {
			lastFull, fullOK = start, err == nil || errors.Is(err, errFetch)
		}
		if err != nil {
			m.log().Warn("history sync", "full", full, "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
