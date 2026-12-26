package api

// Samples and byte ranges of a run's streams and pushes to a queue,
// through the coordinator's read API (package readapi) and queue API
// (package queueapi, whose client this uses), as the console's own
// service account.
// The console authenticates with a projected token of the coordinator's
// audience, read from its file before every request (the kubelet rotates
// it), and trusts the CA bundle in its file, read for every new connection
// (the operator renews it). The coordinator authorises the console as it
// does anyone: get runs/streams and create queues/items in the namespace,
// which the RoleBindings names.ConsoleBinding(names.StreamReaderRole) and
// names.ConsoleBinding(names.QueuePusherRole) (runnel-stream-reader.runnel-console
// and runnel-queue-pusher.runnel-console) the project controller makes in
// each environment grant it.

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"runnel.stream/runnel/internal/coordapi"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/queue"
	"runnel.stream/runnel/internal/queueapi"
)

const (
	// A stream sample: at most maxSampleRecords records (defaultSampleRecords
	// when the request names none) of at most maxSampleBytes in all, as
	// encoded; one read of the coordinator, of at most sampleWindow bytes.
	defaultSampleRecords = 20
	maxSampleRecords     = 200
	maxSampleBytes       = 256 << 10
	// sampleWindow holds maxSampleBytes of records, their newlines and one
	// byte more: a head read that comes back full has more behind it, a
	// tail read begins one byte early so that its first piece is never a
	// whole record.
	sampleWindow = maxSampleBytes + maxSampleRecords + 1
	// binaryPrefix starts a record that is not valid UTF-8, base64 after.
	binaryPrefix = "base64:"

	// A byte range: defaultRangeBytes when the request names no limit,
	// at most maxRangeBytes.
	defaultRangeBytes = 256 << 10
	maxRangeBytes     = 1 << 20

	// A download reads its port in ranges of downloadRangeBytes and writes
	// them in pieces of downloadPieceBytes; at most maxDownloads run at
	// once per console.
	downloadRangeBytes = 1 << 20
	downloadPieceBytes = 64 << 10
	maxDownloads       = 2

	// A push: at most maxPushItems items in a body of at most maxPushBody.
	maxPushItems = 100
	maxPushBody  = 1 << 20

	// coordTimeout bounds one call of the coordinator; maxListingBytes the
	// stream listing read.
	coordTimeout    = 30 * time.Second
	maxListingBytes = 4 << 20
	// maxErrorBytes of a coordinator's error answer are shown, of at most
	// errorBodyBytes read.
	maxErrorBytes  = 512
	errorBodyBytes = 4 << 10
)

// Coordinator reaches the coordinator's APIs as the console.
type Coordinator struct {
	base      string // without a trailing slash
	tokenFile string
	hc        *http.Client
	// progress reads a run's progress (live.go), with the same token and
	// TLS.
	progress coordapi.ProgressClient
}

// NewCoordinator returns a Coordinator at baseURL (https, or http for a
// coordinator run without TLS), authenticating with the token in
// tokenFile and trusting the CA bundle in caFile (empty: the system's
// roots) for the name of baseURL's host. Neither file is read here: a
// missing one fails each request until it appears.
func NewCoordinator(baseURL, tokenFile, caFile string) (*Coordinator, error) {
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
	tlsConfig := func() (*tls.Config, error) {
		cfg := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: host}
		if caFile == "" {
			return cfg, nil
		}
		b, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("the coordinator's CA bundle: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(b) {
			return nil, fmt.Errorf("the coordinator's CA bundle %s holds no PEM certificate", caFile)
		}
		cfg.RootCAs = pool
		return cfg, nil
	}
	c := &Coordinator{base: u.Scheme + "://" + u.Host, tokenFile: tokenFile, hc: queueapi.HTTPClient(tlsConfig)}
	c.progress = coordapi.NewProgressClient(c.base, c.token, tlsConfig)
	return c, nil
}

// token reads the console's token, afresh for every request.
func (c *Coordinator) token() (string, error) {
	b, err := os.ReadFile(c.tokenFile)
	if err != nil {
		return "", fmt.Errorf("reading the console's coordinator token: %w", err)
	}
	tok := string(bytes.TrimSpace(b))
	if tok == "" {
		return "", fmt.Errorf("the console's coordinator token file %s is empty", c.tokenFile)
	}
	return tok, nil
}

// coordError is a coordinator call's failure as the console answers it.
type coordError struct {
	code       int
	msg        string
	retryAfter string
	trimmed    *uint64 // a read below the trim point: where the stream begins now
	detail     string  // of a 403: the coordinator's own message
}

func (e *coordError) Error() string { return e.msg }

func gateway(format string, a ...any) *coordError {
	return &coordError{code: http.StatusBadGateway, msg: fmt.Sprintf(format, a...)}
}

// get reads path from the read API, at most limit bytes of its answer.
func (c *Coordinator) get(ctx context.Context, path string, limit int64) ([]byte, http.Header, error) {
	tok, err := c.token()
	if err != nil {
		return nil, nil, gateway("%v", err)
	}
	ctx, cancel := context.WithTimeout(ctx, coordTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+path, nil)
	if err != nil {
		return nil, nil, gateway("the coordinator: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	resp, err := c.hc.Do(req)
	if err != nil {
		return nil, nil, gateway("the coordinator: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	// An error answer is read whole up to errorBodyBytes, whatever limit.
	body, err := io.ReadAll(io.LimitReader(resp.Body, max(limit, errorBodyBytes)+1))
	if err != nil {
		return nil, nil, gateway("the coordinator: reading its answer: %v", err)
	}
	if resp.StatusCode == http.StatusOK {
		if int64(len(body)) > limit {
			return nil, nil, gateway("the coordinator answered more than %d bytes", limit)
		}
		return body, resp.Header, nil
	}
	return nil, nil, readError(resp, body)
}

// errorField is the "error" field of a JSON error body, cut at
// maxErrorBytes (not inside a rune), else msg.
func errorField(body []byte, msg string) string {
	var e struct {
		Error string `json:"error"`
	}
	if json.Unmarshal(body, &e) == nil && e.Error != "" {
		if len(e.Error) <= maxErrorBytes {
			return e.Error
		}
		i := maxErrorBytes
		for i > 0 && !utf8.RuneStart(e.Error[i]) {
			i--
		}
		return e.Error[:i]
	}
	return msg
}

// readError is the console's answer to a read API's error answer.
func readError(resp *http.Response, body []byte) *coordError {
	msg := strings.TrimSpace(string(body[:min(len(body), maxErrorBytes)]))
	switch resp.StatusCode {
	case http.StatusGone:
		var g struct {
			Trimmed *uint64 `json:"trimmed"`
		}
		if json.Unmarshal(body, &g) == nil && g.Trimmed != nil {
			return &coordError{code: http.StatusGone, msg: msg, trimmed: g.Trimmed}
		}
	case http.StatusUnauthorized:
		return gateway("the coordinator refused the console's token: %s", msg)
	case http.StatusForbidden:
		return &coordError{code: http.StatusForbidden, detail: errorField(body, msg),
			msg: "the coordinator does not let the console read this run's streams (its RoleBinding " +
				names.ConsoleBinding(names.StreamReaderRole) + " in the environment is missing?): " + msg}
	case http.StatusNotFound, http.StatusBadRequest, http.StatusRequestedRangeNotSatisfiable:
		return &coordError{code: resp.StatusCode, msg: "the coordinator: " + msg}
	case http.StatusServiceUnavailable:
		return &coordError{code: http.StatusServiceUnavailable, msg: "the coordinator is busy: " + msg,
			retryAfter: retryAfterOf(resp.Header.Get("Retry-After"))}
	}
	return gateway("the coordinator: %s: %s", resp.Status, msg)
}

// retryAfterOf is a Retry-After of whole seconds, "1" when it is not one.
func retryAfterOf(h string) string {
	if n, err := strconv.Atoi(strings.TrimSpace(h)); err == nil && n > 0 {
		return strconv.Itoa(n)
	}
	return "1"
}

// streamInfo is one stream of the read API's listing.
type streamInfo struct {
	Node     string `json:"node"`
	Port     string `json:"port"`
	Released uint64 `json:"released"`
	Trimmed  uint64 `json:"trimmed"`
}

func runPath(namespace, run string) string {
	return names.ReadAPIPrefix + "/namespaces/" + url.PathEscape(namespace) + "/runs/" + url.PathEscape(run)
}

// streams lists the streams of run in namespace.
func (c *Coordinator) streams(ctx context.Context, namespace, run string) ([]streamInfo, error) {
	body, _, err := c.get(ctx, runPath(namespace, run)+"/streams", maxListingBytes)
	if err != nil {
		return nil, err
	}
	var l struct {
		Streams []streamInfo `json:"streams"`
	}
	if err := json.Unmarshal(body, &l); err != nil {
		return nil, gateway("the coordinator's stream listing: %v", err)
	}
	return l.Streams, nil
}

// read reads at most limit bytes of node's port from offset.
func (c *Coordinator) read(ctx context.Context, namespace, run, node, port string, offset, limit uint64) ([]byte, error) {
	q := url.Values{"offset": {strconv.FormatUint(offset, 10)}, "limit": {strconv.FormatUint(limit, 10)}}
	path := runPath(namespace, run) + "/streams/" + url.PathEscape(node) + "/" + url.PathEscape(port) + "?" + q.Encode()
	body, _, err := c.get(ctx, path, int64(limit))
	return body, err
}

// streamRange is one read of a stream: its bytes, and the stream's
// released end and whether it is sealed as the read API answered them.
type streamRange struct {
	data     []byte
	released uint64
	sealed   bool
}

// readRange reads at most limit bytes of node's port from offset, with
// the stream's released end and sealed flag from the answer's headers.
func (c *Coordinator) readRange(ctx context.Context, namespace, run, node, port string, offset, limit uint64) (streamRange, error) {
	q := url.Values{"offset": {strconv.FormatUint(offset, 10)}, "limit": {strconv.FormatUint(limit, 10)}}
	path := runPath(namespace, run) + "/streams/" + url.PathEscape(node) + "/" + url.PathEscape(port) + "?" + q.Encode()
	body, h, err := c.get(ctx, path, int64(limit))
	if err != nil {
		return streamRange{}, err
	}
	released, err := strconv.ParseUint(h.Get(names.HeaderReleased), 10, 64)
	if err != nil {
		return streamRange{}, gateway("the coordinator's %s header %q is not a number", names.HeaderReleased, h.Get(names.HeaderReleased))
	}
	sealed, err := strconv.ParseBool(h.Get(names.HeaderSealed))
	if err != nil {
		return streamRange{}, gateway("the coordinator's %s header %q is not a boolean", names.HeaderSealed, h.Get(names.HeaderSealed))
	}
	return streamRange{data: body, released: released, sealed: sealed}, nil
}

// stream is node's port in run's stream listing, 404 when it has none.
func (c *Coordinator) stream(ctx context.Context, namespace, run, node, port string) (streamInfo, error) {
	list, err := c.streams(ctx, namespace, run)
	if err != nil {
		return streamInfo{}, err
	}
	for _, s := range list {
		if s.Node == node && s.Port == port {
			return s, nil
		}
	}
	return streamInfo{}, &coordError{code: http.StatusNotFound, msg: fmt.Sprintf("run %s has no stream %s/%s", run, node, port)}
}

// sample is a stream sample: the first (head) or last (tail) records of a
// port, at most n of them and maxSampleBytes in all, whether the stream
// holds more than those (a record cut counts), and, of a head sample,
// whether the records are the stream's kept head (retention.recordBytes)
// and what followed it was trimmed: the read API does not list where a
// kept head ends, so a head sample reads from offset 0, and a short answer
// below the trim point followed by 410 at its end is the head's end.
func (c *Coordinator) sample(ctx context.Context, namespace, run, node, port string, tail bool, n int) ([]string, bool, bool, error) {
	s, err := c.stream(ctx, namespace, run, node, port)
	if err != nil {
		return nil, false, false, err
	}
	trimmed, released := s.Trimmed, max(s.Released, s.Trimmed)
	if !tail && trimmed > 0 {
		data, err := c.read(ctx, namespace, run, node, port, 0, sampleWindow)
		var ce *coordError
		switch {
		case errors.As(err, &ce) && ce.trimmed != nil:
			// No kept head: the stream begins at its trim point.
			trimmed, released = max(trimmed, *ce.trimmed), max(released, *ce.trimmed)
		case err != nil:
			return nil, false, false, err
		case len(data) == sampleWindow:
			recs, more := headRecords(data, true, n)
			return recs, more, false, nil
		default:
			// Short: the head ended. A read at its end is 410 when what
			// followed it was trimmed.
			_, perr := c.read(ctx, namespace, run, node, port, uint64(len(data)), 1)
			if errors.As(perr, &ce) && ce.code == http.StatusGone {
				recs, _ := headRecords(data, false, n)
				return recs, true, true, nil
			}
			if perr != nil {
				return nil, false, false, perr
			}
			recs, more := headRecords(data, false, n)
			return recs, more || uint64(len(data)) < released, false, nil
		}
	}
	// One more try after a trim moved the stream's start since the listing.
	for try := 0; ; try++ {
		offset := trimmed
		if tail && released-trimmed > sampleWindow {
			offset = released - sampleWindow
		}
		data, err := c.read(ctx, namespace, run, node, port, offset, sampleWindow)
		var ce *coordError
		if errors.As(err, &ce) && ce.trimmed != nil && try == 0 {
			trimmed, released = *ce.trimmed, max(released, *ce.trimmed)
			continue
		}
		if err != nil {
			return nil, false, false, err
		}
		if tail {
			recs, more := tailRecords(data, offset > trimmed, n)
			return recs, more, false, nil
		}
		recs, more := headRecords(data, len(data) == sampleWindow, n)
		return recs, more, false, nil
	}
}

// headRecords are the first records of data, the stream's bytes from its
// start; full tells that data is cut (the stream holds more). The record
// that would pass maxSampleBytes is shown cut to what is left, its start.
func headRecords(data []byte, full bool, n int) ([]string, bool) {
	pieces := bytes.Split(data, []byte{'\n'})
	lastCut := full // the last piece is cut by the read, or else whole
	if len(pieces[len(pieces)-1]) == 0 {
		pieces = pieces[:len(pieces)-1] // data ended with a newline
		lastCut = false
	}
	out, total := []string{}, 0
	for i, p := range pieces {
		if len(out) == n {
			return out, true
		}
		cutHere := lastCut && i == len(pieces)-1
		if cutHere {
			p = trimRuneEnd(p)
		}
		s, size, cut := fit(p, maxSampleBytes-total, false)
		if cut || cutHere {
			if s != "" {
				out = append(out, s) // its start, filling the bound
			}
			return out, true
		}
		out, total = append(out, s), total+size
	}
	return out, full
}

// tailRecords are the last records of data, the stream's bytes up to its
// released end; begunEarly tells that data begins one byte before the
// window, inside or at the end of a record that is not shown. The record
// that would pass maxSampleBytes is shown cut to what is left, its end.
func tailRecords(data []byte, begunEarly bool, n int) ([]string, bool) {
	pieces := bytes.Split(data, []byte{'\n'})
	if len(pieces[len(pieces)-1]) == 0 {
		pieces = pieces[:len(pieces)-1] // data ended with a newline
	}
	if len(pieces) == 0 {
		return []string{}, false
	}
	var first []byte // the piece the window began inside
	if begunEarly {
		first, pieces = pieces[0], pieces[1:]
	}
	if len(pieces) == 0 {
		// One record wider than the window: its end, cut.
		s, _, _ := fit(trimRuneStart(first), maxSampleBytes, true)
		return []string{s}, true
	}
	out, total := []string{}, 0
	for i := len(pieces) - 1; i >= 0; i-- {
		if len(out) == n {
			return reverse(out), true
		}
		s, size, cut := fit(pieces[i], maxSampleBytes-total, true)
		if cut {
			if s != "" {
				out = append(out, s) // its end, filling the bound
			}
			return reverse(out), true
		}
		out, total = append(out, s), total+size
	}
	return reverse(out), begunEarly
}

func reverse(s []string) []string {
	for i, j := 0, len(s)-1; i < j; i, j = i+1, j-1 {
		s[i], s[j] = s[j], s[i]
	}
	return s
}

// fit is record r as shown: a string when it is valid UTF-8, else
// binaryPrefix and its base64, cut (keeping its start, or its end when
// fromEnd) so that its size as a JSON string (escapes counted, quotes
// not) is at most room; that size, and whether it was cut.
func fit(r []byte, room int, fromEnd bool) (string, int, bool) {
	room = max(room, 0)
	if utf8.Valid(r) {
		size := 0
		for i := 0; i < len(r); {
			c, n := utf8.DecodeRune(r[i:])
			size += escapedSize(c, n)
			i += n
		}
		if size <= room {
			return string(r), size, false
		}
		// Whole runes, from the kept end, while they fit.
		size = 0
		if fromEnd {
			i := len(r)
			for i > 0 {
				c, n := utf8.DecodeLastRune(r[:i])
				if size+escapedSize(c, n) > room {
					break
				}
				size += escapedSize(c, n)
				i -= n
			}
			return string(r[i:]), size, true
		}
		i := 0
		for i < len(r) {
			c, n := utf8.DecodeRune(r[i:])
			if size+escapedSize(c, n) > room {
				break
			}
			size += escapedSize(c, n)
			i += n
		}
		return string(r[:i]), size, true
	}
	// Base64 and its prefix hold no character JSON escapes.
	raw := max(room-len(binaryPrefix), 0) / 4 * 3
	if len(r) <= raw {
		s := binaryPrefix + base64.StdEncoding.EncodeToString(r)
		return s, len(s), false
	}
	if raw == 0 {
		return "", 0, true
	}
	if fromEnd {
		r = r[len(r)-raw:]
	} else {
		r = r[:raw]
	}
	s := binaryPrefix + base64.StdEncoding.EncodeToString(r)
	return s, len(s), true
}

// escapedSize bounds the size of rune c (n bytes of valid UTF-8) in a
// string encoding/json writes, HTML escaping on (as writeJSON's encoder
// does): exact but for \b and \f, counted as \u0008 and \u000c.
func escapedSize(c rune, n int) int {
	switch {
	case c == '"' || c == '\\' || c == '\n' || c == '\r' || c == '\t':
		return 2
	case c < 0x20 || c == '<' || c == '>' || c == '&' || c == '\u2028' || c == '\u2029':
		return 6 // \u00XX
	}
	return n
}

// trimRuneEnd drops an incomplete UTF-8 sequence a cut left at the end of
// p, when that makes p valid; trimRuneStart drops the continuation bytes a
// cut left at its start.
func trimRuneEnd(p []byte) []byte {
	for i := 1; i <= utf8.UTFMax-1 && i <= len(p); i++ {
		if utf8.Valid(p[:len(p)-i]) && !utf8.Valid(p) {
			return p[:len(p)-i]
		}
	}
	return p
}

func trimRuneStart(p []byte) []byte {
	for i := 1; i <= utf8.UTFMax-1 && i <= len(p); i++ {
		if utf8.Valid(p[i:]) && !utf8.Valid(p) {
			return p[i:]
		}
	}
	return p
}

// push pushes items to queue in namespace through the queue API's client.
func (c *Coordinator) push(ctx context.Context, namespace, queueName string, items []queue.PushItem) ([]queue.PushResult, error) {
	if _, err := c.token(); err != nil {
		return nil, gateway("%v", err)
	}
	ctx, cancel := context.WithTimeout(ctx, coordTimeout)
	defer cancel()
	results, err := queueapi.NewClientWith(c.hc, c.base, namespace, queueName, c.token).Push(ctx, items)
	var busy *queueapi.BusyError
	switch {
	case err == nil:
		return results, nil
	case errors.As(err, &busy):
		return nil, &coordError{code: http.StatusServiceUnavailable, msg: "the coordinator is busy; retry",
			retryAfter: strconv.Itoa(max(int(busy.RetryAfter/time.Second), 1))}
	case errors.Is(err, queueapi.ErrNoQueue):
		return nil, &coordError{code: http.StatusNotFound, msg: fmt.Sprintf("no queue %s: %v", queueName, err)}
	case errors.Is(err, queueapi.ErrForbidden):
		return nil, &coordError{code: http.StatusForbidden,
			msg: "the coordinator does not let the console push to this queue (its RoleBinding " +
				names.ConsoleBinding(names.QueuePusherRole) + " in the environment is missing?): " + err.Error()}
	case errors.Is(err, queueapi.ErrUnauthenticated):
		return nil, gateway("the coordinator refused the console's token: %v", err)
	}
	return nil, gateway("%v", err)
}

// --- routes ---

// writeCoordError answers err, a coordinator call's failure.
func writeCoordError(w http.ResponseWriter, err error) {
	var ce *coordError
	if !errors.As(err, &ce) {
		writeError(w, http.StatusBadGateway, "%v", err)
		return
	}
	if ce.retryAfter != "" {
		w.Header().Set("Retry-After", ce.retryAfter)
	}
	code := ce.code
	if code == http.StatusGone {
		code = http.StatusServiceUnavailable // trimmed twice under one sample
		w.Header().Set("Retry-After", "1")
	}
	writeError(w, code, "%s", ce.msg)
}

// noCoordinator answers a coordinator route of a console run without one.
func (a *api) noCoordinator(w http.ResponseWriter) bool {
	if a.Coordinator == nil {
		writeError(w, http.StatusServiceUnavailable, "this console has no coordinator configured")
		return true
	}
	return false
}

// sampleBody is a stream sample; KeptHeadEnds, of a head sample, tells
// that its records are the stream's kept head and that what followed the
// head was trimmed: the end of the data still there from the start.
type sampleBody struct {
	Records      []string `json:"records"`
	Truncated    bool     `json:"truncated"`
	KeptHeadEnds bool     `json:"keptHeadEnds,omitempty"`
}

// streamSample answers GET .../runs/{run}/streams/{node}/{port}?mode=&records=.
func (a *api) streamSample(w http.ResponseWriter, r *http.Request) {
	if a.noCoordinator(w) {
		return
	}
	if !isSubdomain(r.PathValue("run")) {
		writeError(w, http.StatusNotFound, "no run %q", r.PathValue("run"))
		return
	}
	node, port := r.PathValue("node"), r.PathValue("port")
	q := r.URL.Query()
	var tail bool
	switch q.Get("mode") {
	case "", "head":
	case "tail":
		tail = true
	default:
		writeError(w, http.StatusBadRequest, "mode %q is neither head nor tail", q.Get("mode"))
		return
	}
	n := defaultSampleRecords
	if v := q.Get("records"); v != "" {
		var err error
		if n, err = strconv.Atoi(v); err != nil || n < 1 {
			writeError(w, http.StatusBadRequest, "records %q is not a positive number", v)
			return
		}
		n = min(n, maxSampleRecords)
	}
	ns, run, _, ok := a.streamRun(w, r)
	if !ok {
		return
	}
	recs, more, headEnds, err := a.Coordinator.sample(r.Context(), ns, run, node, port, tail, n)
	if err != nil {
		writeCoordError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, sampleBody{Records: recs, Truncated: more, KeptHeadEnds: headEnds})
}

// streamRun is the namespace of the request's run and the name the
// coordinator knows it by, or answers that there is none. With a run
// history, the run is found as a run's view finds it (its Run, else its
// record, its environment removed or not) and named to the coordinator by
// its UID, so that a name reused since is not read; without, by name in
// its Ready environment. name is the run's name, whether the request named
// it by name or by UID.
func (a *api) streamRun(w http.ResponseWriter, r *http.Request) (ns, run, name string, ok bool) {
	run = r.PathValue("run")
	if !isSubdomain(run) {
		writeError(w, http.StatusNotFound, "no run %q", run)
		return "", "", "", false
	}
	if a.History != nil {
		ref, ok := a.findRun(w, r)
		if !ok {
			return "", "", "", false
		}
		return ref.namespace(), ref.uid(), ref.name(), true
	}
	s, ok := a.resolve(w, r, false)
	if !ok {
		return "", "", "", false
	}
	return s.Namespace, run, run, true
}

// streamBytes answers GET .../runs/{run}/streams/{node}/{port}/bytes?offset=&limit=
// with the stream's bytes from offset (default 0), at most limit
// (default defaultRangeBytes, cut to maxRangeBytes), as they are. An
// answer shorter than limit that ends below the released end ended at
// the end of a kept head (the read API ends one early only there):
// names.HeaderHeadEnd says where. A read below the trim point is 410
// with the trim point.
func (a *api) streamBytes(w http.ResponseWriter, r *http.Request) {
	if a.noCoordinator(w) {
		return
	}
	q := r.URL.Query()
	offset, limit := uint64(0), uint64(defaultRangeBytes)
	for _, p := range []struct {
		name string
		v    *uint64
	}{{"offset", &offset}, {"limit", &limit}} {
		if s := q.Get(p.name); s != "" {
			n, err := strconv.ParseUint(s, 10, 64)
			if err != nil {
				writeError(w, http.StatusBadRequest, "%s %q is not a non-negative number", p.name, s)
				return
			}
			*p.v = n
		}
	}
	limit = min(limit, maxRangeBytes)
	ns, run, _, ok := a.streamRun(w, r)
	if !ok {
		return
	}
	rng, err := a.Coordinator.readRange(r.Context(), ns, run, r.PathValue("node"), r.PathValue("port"), offset, limit)
	var ce *coordError
	if errors.As(err, &ce) && ce.trimmed != nil {
		writeJSON(w, http.StatusGone, struct {
			Error   string `json:"error"`
			Trimmed uint64 `json:"trimmed"`
		}{fmt.Sprintf("offset %d was trimmed: the stream begins at %d", offset, *ce.trimmed), *ce.trimmed})
		return
	}
	if err != nil {
		writeCoordError(w, err)
		return
	}
	n := uint64(len(rng.data))
	h := w.Header()
	h.Set("Content-Type", "application/octet-stream")
	h.Set("Cache-Control", "no-store")
	h.Set(names.HeaderReleased, strconv.FormatUint(rng.released, 10))
	h.Set(names.HeaderSealed, strconv.FormatBool(rng.sealed))
	if n < limit && offset+n < rng.released {
		h.Set(names.HeaderHeadEnd, strconv.FormatUint(offset+n, 10))
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(rng.data)
}

// streamDownload answers GET .../runs/{run}/streams/{node}/{port}/download
// with the whole port as a file, read in ranges of downloadRangeBytes from
// the stream's start (its trim point when trimmed) to the released end the
// first read reports: a live stream is downloaded as far as it was when
// the download began. After a kept head the download goes on from the trim
// point, the gap not marked. The first range is read before any header is
// written, so that the run's or port's absence and the coordinator's
// refusals answer as errors; a failure after that (a trim that overtakes
// the download among them) breaks the response, so that a download that
// did not finish never looks complete. The stream's trim point from its
// listing, taken first, tells the two apart: a 410 below it is the end of
// the kept head, one at or above it a trim that overtook the download.
func (a *api) streamDownload(w http.ResponseWriter, r *http.Request) {
	if a.noCoordinator(w) {
		return
	}
	ns, run, name, ok := a.streamRun(w, r)
	if !ok {
		return
	}
	select {
	case a.downloads <- struct{}{}:
		defer func() { <-a.downloads }()
	default:
		w.Header().Set("Retry-After", "5")
		writeError(w, http.StatusTooManyRequests, "too many downloads at once; try again shortly")
		return
	}
	ctx, node, port := r.Context(), r.PathValue("node"), r.PathValue("port")
	info, err := a.Coordinator.stream(ctx, ns, run, node, port)
	if err != nil {
		writeCoordError(w, err)
		return
	}
	read := func(offset uint64) (streamRange, error) {
		return a.Coordinator.readRange(ctx, ns, run, node, port, offset, downloadRangeBytes)
	}
	// From the start; trimmed, from the trim point, once more if it moved.
	var offset uint64
	rng, err := read(offset)
	for range 2 {
		t, ok := trimmedAt(err)
		if !ok {
			break
		}
		offset = t
		rng, err = read(offset)
	}
	if err != nil {
		writeCoordError(w, err) // a 410 still: 503, try again
		return
	}
	end := max(rng.released, offset)

	h := w.Header()
	h.Set("Content-Type", "application/x-ndjson")
	// Named by the run found, not by the URL: the console asks by UID.
	cd := mime.FormatMediaType("attachment", map[string]string{
		"filename": name + "-" + node + "-" + port + ".ndjson"})
	if cd == "" {
		cd = "attachment"
	}
	h.Set("Content-Disposition", cd)
	h.Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	rc := http.NewResponseController(w)
	// Written in pieces of downloadPieceBytes, each with its write and
	// flush within the write deadline: a client that makes no progress for
	// that long is cut, so that it does not hold a download slot forever,
	// while a slow one that keeps reading is not.
	write := func(b []byte) {
		for len(b) > 0 {
			n := min(len(b), downloadPieceBytes)
			if err := rc.SetWriteDeadline(time.Now().Add(a.downloadWriteTimeout)); err != nil && !errors.Is(err, http.ErrNotSupported) {
				panic(http.ErrAbortHandler)
			}
			if _, err := w.Write(b[:n]); err != nil {
				panic(http.ErrAbortHandler)
			}
			if err := rc.Flush(); err != nil {
				panic(http.ErrAbortHandler)
			}
			b = b[n:]
		}
	}
	skipped := false // past the kept head's gap
	for {
		data := rng.data[:min(uint64(len(rng.data)), end-offset)]
		if len(data) > 0 {
			write(data)
		}
		offset += uint64(len(data))
		if offset >= end {
			return
		}
		if len(rng.data) == 0 {
			panic(http.ErrAbortHandler) // no progress below the end: broken
		}
		rng, err = read(offset)
		if t, ok := trimmedAt(err); ok && !skipped && offset < info.Trimmed && t > offset {
			// The kept head ended: the rest begins at the trim point.
			skipped = true
			offset = t
			if offset >= end {
				return
			}
			rng, err = read(offset)
		}
		if err != nil {
			panic(http.ErrAbortHandler)
		}
	}
}

// trimmedAt is the trim point of err, a read below it.
func trimmedAt(err error) (uint64, bool) {
	var ce *coordError
	if errors.As(err, &ce) && ce.trimmed != nil {
		return *ce.trimmed, true
	}
	return 0, false
}

type pushItemBody struct {
	Key  string          `json:"key"`
	Data json.RawMessage `json:"data"`
}

// pushItems answers POST .../queues/{queue}/items with the queue API's
// result for each item, in order.
func (a *api) pushItems(w http.ResponseWriter, r *http.Request) {
	if a.noCoordinator(w) {
		return
	}
	name := r.PathValue("queue")
	if !isSubdomain(name) {
		writeError(w, http.StatusNotFound, "no queue %q", name)
		return
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxPushBody))
	if err != nil {
		var mb *http.MaxBytesError
		if errors.As(err, &mb) {
			writeError(w, http.StatusRequestEntityTooLarge, "a push body is at most %d bytes", maxPushBody)
			return
		}
		writeError(w, http.StatusBadRequest, "reading the body: %v", err)
		return
	}
	var body struct {
		Items []pushItemBody `json:"items"`
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	err = dec.Decode(&body)
	if err == nil {
		if _, terr := dec.Token(); terr != io.EOF {
			err = errors.New("data after the JSON value")
		}
	}
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: %v", err)
		return
	}
	if len(body.Items) == 0 || len(body.Items) > maxPushItems {
		writeError(w, http.StatusBadRequest, "a push has 1 to %d items, not %d", maxPushItems, len(body.Items))
		return
	}
	items := make([]queue.PushItem, len(body.Items))
	for i, it := range body.Items {
		if len(it.Data) == 0 || string(it.Data) == "null" {
			writeError(w, http.StatusBadRequest, "item %d has no data", i)
			return
		}
		items[i] = queue.PushItem{Key: it.Key, Params: it.Data}
	}
	s, ok := a.resolve(w, r, true)
	if !ok {
		return
	}
	results, err := a.Coordinator.push(r.Context(), s.Namespace, name, items)
	if err != nil {
		writeCoordError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, struct {
		Results []queue.PushResult `json:"results"`
	}{results})
}
