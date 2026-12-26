package readapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
)

// HistoryAuthorizer decides whether the bearer of token may read the run
// history kept in the bucket (all of it: the console reads it as itself,
// for everyone with console access). It returns nil, ErrUnauthenticated,
// ErrForbidden, ErrBusy, or an error wrapping coord.ErrUnavailable. It
// decides by the identity the token authenticates as, never by anything
// else of the request.
type HistoryAuthorizer func(ctx context.Context, token string) error

// historyPrefix is where the history routes are, under the read API.
const historyPrefix = names.ReadAPIPrefix + "/history/"

// historyDir is the store folder, below the store prefix, that the
// history routes reach; nothing outside it.
const historyDir = "history/"

// historyPage is how many keys a page of the list route holds.
const historyPage = 1000

// historySlots is the namespace key under which history requests take
// their slots (8 at once per handler, with 32 in all): no namespace is
// named "".
const historySlots = ""

// historyObjectMax is the longest object the object route serves: a
// merged LOG or SAMPLE object is at most history.MergeMaxBytes +
// history.MergeMaxChunk, a compacted hour of run records far less.
const historyObjectMax = history.MergeMaxBytes + history.MergeMaxChunk

// historyObjectReads is how many objects the object route reads at once.
const historyObjectReads = 4

// historyRoute is a parsed history path.
type historyRoute struct {
	kind          string // list, object, logs, samples, spans
	ns, uid, node string // logs and samples; ns and uid of spans
}

// serveHistory serves, all GET, under names.ReadAPIPrefix + /history/:
//
//	/list?prefix=P&after=K  → {"objects":[{key,size}],"next":K}: the keys under
//	                          <prefix>/P, after <prefix>/K when given, at most
//	                          1000, each relative to the store prefix
//	                          (history/…); next is the last key when more may
//	                          follow, else ""
//	/object?key=K           → the bytes of <prefix>/K; 404 when absent, 422
//	                          past historyObjectMax (72 MiB), 503 when 4 are
//	                          being read
//	/logs/{ns}/{uid}/{node}?attempt=A&slot=S&after=N&limit=M
//	                        → {"lines":[…],"next":N}: history.ReadLogs of
//	                          attempt A (0), slot S (history.PlainSlot), the
//	                          lines after sequence N (0), at most M
//	                          (history.DefaultReadLimit, cut to MaxReadLimit)
//	/samples/{ns}/{uid}/{node}?attempt=A&slot=S&after=N&limit=M
//	                        → {"samples":[…],"next":N}, alike
//	/spans/{ns}/{uid}       → {"spans":[…],"truncated":T}: history.ReadSpans
//	                          of the run, at most history.MaxReadSpans, the
//	                          leading ones within 8 MiB of JSON
//
// P and K must lie under history/ of the store prefix: they begin with
// "history/", no element of them is empty, "." or "..", and a key does not
// end with "/" (a prefix may); anything else is 400 before the store is
// asked. The names of the logs, samples and spans routes are checked
// with coord.SafeName. Checks run in this order: a malformed path (404 for
// an unknown route) or name (400), another method (405), no bearer token
// (401), hist (401, 403 or 503), a malformed parameter (400), 8 history
// requests already doing store work in this handler, or 32 requests in
// all (503 with Retry-After: 1). Store errors are 500, logged.
func (h *handler) serveHistory(w http.ResponseWriter, r *http.Request) {
	rt, herr := parseHistory(r)
	if herr == nil && r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		herr = fail(http.StatusMethodNotAllowed, "only GET")
	}
	if herr == nil {
		herr = checkToken(r, h.history)
	}
	var serve func() *httpError
	if herr == nil {
		serve, herr = h.historyAnswer(w, r, rt)
	}
	if herr != nil {
		h.writeError(w, r, herr)
		return
	}
	if !h.acquire(historySlots) {
		h.writeError(w, r, busy("too many read requests"))
		return
	}
	defer h.release(historySlots)
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(h.writeTimeout))
	if herr := serve(); herr != nil {
		h.writeError(w, r, herr)
	}
}

// parseHistory reads the route and the names of a history path, from the
// escaped path, so that an escaped slash stays inside its name.
func parseHistory(r *http.Request) (historyRoute, *httpError) {
	rest := strings.TrimPrefix(r.URL.EscapedPath(), historyPrefix)
	parts := strings.Split(rest, "/")
	switch {
	case len(parts) == 1 && (parts[0] == "list" || parts[0] == "object"):
		return historyRoute{kind: parts[0]}, nil
	case len(parts) == 4 && (parts[0] == "logs" || parts[0] == "samples"):
		rt := historyRoute{kind: parts[0]}
		var herr *httpError
		if rt.ns, herr = name("namespace", parts[1]); herr != nil {
			return rt, herr
		}
		if rt.uid, herr = name("uid", parts[2]); herr != nil {
			return rt, herr
		}
		if rt.node, herr = name("node", parts[3]); herr != nil {
			return rt, herr
		}
		return rt, nil
	case len(parts) == 3 && parts[0] == "spans":
		rt := historyRoute{kind: parts[0]}
		var herr *httpError
		if rt.ns, herr = name("namespace", parts[1]); herr != nil {
			return rt, herr
		}
		if rt.uid, herr = name("uid", parts[2]); herr != nil {
			return rt, herr
		}
		return rt, nil
	}
	return historyRoute{}, fail(http.StatusNotFound, "not found")
}

// historyAnswer checks the parameters of the request and returns what
// serves it, which does the store work.
func (h *handler) historyAnswer(w http.ResponseWriter, r *http.Request, rt historyRoute) (func() *httpError, *httpError) {
	q := r.URL.Query()
	switch rt.kind {
	case "list":
		p, herr := single(q, "prefix", true)
		if herr != nil {
			return nil, herr
		}
		if !underHistory(p, true) {
			return nil, fail(http.StatusBadRequest, "prefix %q is not under %s", p, historyDir)
		}
		after, herr := single(q, "after", false)
		if herr != nil {
			return nil, herr
		}
		if after != "" && !underHistory(after, false) {
			return nil, fail(http.StatusBadRequest, "after %q is not a key under %s", after, historyDir)
		}
		return func() *httpError { return h.historyList(w, r, p, after) }, nil
	case "object":
		key, herr := single(q, "key", true)
		if herr != nil {
			return nil, herr
		}
		if !underHistory(key, false) {
			return nil, fail(http.StatusBadRequest, "key %q is not a key under %s", key, historyDir)
		}
		return func() *httpError { return h.historyObject(w, r, key) }, nil
	case "spans":
		return func() *httpError { return h.historySpans(w, r, rt.ns, rt.uid) }, nil
	}
	attempt, herr := query(q, "attempt", 0)
	if herr != nil {
		return nil, herr
	}
	if attempt > math.MaxInt32 {
		return nil, fail(http.StatusBadRequest, "attempt %d is too large", attempt)
	}
	slot, herr := single(q, "slot", false)
	if herr != nil {
		return nil, herr
	}
	if slot == "" {
		slot = history.PlainSlot
	}
	if !coord.SafeName(slot) {
		return nil, fail(http.StatusBadRequest, "invalid slot %q", slot)
	}
	after, herr := query(q, "after", 0)
	if herr != nil {
		return nil, herr
	}
	if after > math.MaxInt64 {
		return nil, fail(http.StatusBadRequest, "after %d is too large", after)
	}
	limit, herr := query(q, "limit", 0)
	if herr != nil {
		return nil, herr
	}
	lim := int(min(limit, history.MaxReadLimit))
	return func() *httpError {
		ctx := r.Context()
		if rt.kind == "logs" {
			lines, next, err := history.ReadLogs(ctx, h.store, h.prefix, rt.ns, rt.uid, rt.node, int32(attempt), slot, int64(after), lim)
			if err != nil {
				return historyError(err)
			}
			if lines == nil {
				lines = []history.LogLine{}
			}
			return writeJSON(w, struct {
				Lines []history.LogLine `json:"lines"`
				Next  int64             `json:"next"`
			}{lines, next})
		}
		samples, next, err := history.ReadSamples(ctx, h.store, h.prefix, rt.ns, rt.uid, rt.node, int32(attempt), slot, int64(after), lim)
		if err != nil {
			return historyError(err)
		}
		if samples == nil {
			samples = []history.Sample{}
		}
		return writeJSON(w, struct {
			Samples []history.Sample `json:"samples"`
			Next    int64            `json:"next"`
		}{samples, next})
	}, nil
}

// historyError is 400 for a request history refuses, else a store error.
func historyError(err error) *httpError {
	if errors.Is(err, history.ErrInvalid) {
		return fail(http.StatusBadRequest, "%s", err.Error())
	}
	return storeError(err)
}

// single reads the string param of q: "" when absent (400 when required),
// 400 when given more than once.
func single(q url.Values, param string, required bool) (string, *httpError) {
	vs, ok := q[param]
	switch {
	case !ok && required:
		return "", fail(http.StatusBadRequest, "%s is required", param)
	case !ok:
		return "", nil
	case len(vs) != 1:
		return "", fail(http.StatusBadRequest, "%s given %d times", param, len(vs))
	}
	return vs[0], nil
}

// underHistory reports whether p, a key (dir false) or a prefix (dir
// true) relative to the store prefix, lies under history/: it begins with
// "history/", and no element is empty, "." or "..", nor holds a NUL, but
// for the last element of a prefix, which may be empty (a prefix ending in
// "/"). A key has at least one element after "history".
func underHistory(p string, dir bool) bool {
	if !strings.HasPrefix(p, historyDir) || strings.ContainsRune(p, 0) {
		return false
	}
	elems := strings.Split(p, "/")
	for i, e := range elems {
		last := i == len(elems)-1
		if e == "" && last && dir {
			continue
		}
		if e == "" || e == "." || e == ".." {
			return false
		}
	}
	return true
}

// historyList answers a page of the keys under prefix p, after key after.
func (h *handler) historyList(w http.ResponseWriter, r *http.Request, p, after string) *httpError {
	type object struct {
		Key  string `json:"key"`
		Size int64  `json:"size"`
	}
	base := h.prefix + "/"
	from := ""
	if after != "" {
		from = base + after
	}
	objects := []object{}
	more := false
	err := h.store.ListPages(r.Context(), base+p, from, func(page []objstore.ObjectInfo) error {
		for _, o := range page {
			if len(objects) == historyPage {
				more = true
				return errFound
			}
			objects = append(objects, object{Key: strings.TrimPrefix(o.Key, base), Size: o.Size})
		}
		return nil
	})
	if err != nil && !errors.Is(err, errFound) {
		return storeError(err)
	}
	next := ""
	if more {
		next = objects[len(objects)-1].Key
	}
	return writeJSON(w, struct {
		Objects []object `json:"objects"`
		Next    string   `json:"next"`
	}{objects, next})
}

// historyObject answers the bytes of key.
func (h *handler) historyObject(w http.ResponseWriter, r *http.Request, key string) *httpError {
	// The store has no reader for part of an object (Get checks the
	// CRC-32C of all of it), so an object is read whole: one at most
	// historyObjectMax long, and at most historyObjectReads at once, so
	// these reads hold historyObjectReads × historyObjectMax at most.
	size, _, err := h.store.Head(r.Context(), h.prefix+"/"+key)
	switch {
	case errors.Is(err, objstore.ErrNotFound):
		return fail(http.StatusNotFound, "%s not found", key)
	case err != nil:
		return storeError(err)
	case size > historyObjectMax:
		return fail(http.StatusUnprocessableEntity, "%s is %d bytes, more than the %d this route serves", key, size, historyObjectMax)
	}
	select {
	case h.objectReads <- struct{}{}:
		defer func() { <-h.objectReads }()
	default:
		return busy("history object reads busy")
	}
	data, _, err := h.store.Get(r.Context(), h.prefix+"/"+key)
	switch {
	case errors.Is(err, objstore.ErrNotFound):
		return fail(http.StatusNotFound, "%s not found", key)
	case err != nil:
		return storeError(err)
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	_, _ = w.Write(data) // within the deadline serve armed
	return nil
}

// maxSpansAnswer bounds the spans of a spans answer: the leading spans
// whose encoded JSON fits in it are answered, and truncated is set when
// any were left out.
const maxSpansAnswer = 8 << 20

// historySpans answers the spans of run uid in namespace ns: those of
// history.ReadSpans (the run and node attempt spans first) that fit in
// maxSpansAnswer.
func (h *handler) historySpans(w http.ResponseWriter, r *http.Request, ns, uid string) *httpError {
	spans, truncated, err := history.ReadSpans(r.Context(), h.store, h.prefix, ns, uid, history.MaxReadSpans)
	if err != nil {
		return historyError(err)
	}
	var b bytes.Buffer
	b.WriteString(`{"spans":[`)
	size, kept := 0, 0
	for i := range spans {
		data, err := json.Marshal(&spans[i])
		if err != nil {
			herr := fail(http.StatusInternalServerError, "encoding the answer")
			herr.cause = err
			return herr
		}
		if size+len(data)+1 > maxSpansAnswer {
			break
		}
		if kept > 0 {
			b.WriteByte(',')
		}
		b.Write(data)
		size += len(data) + 1
		kept++
	}
	fmt.Fprintf(&b, `],"truncated":%t}`+"\n", truncated || kept < len(spans))
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(b.Bytes()) // within the deadline serve armed
	return nil
}
