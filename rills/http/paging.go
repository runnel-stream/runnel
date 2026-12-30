package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// Bounds of paging.
const (
	defaultMaxPages = 1000
	maxMaxPages     = 100_000
	maxPageStart    = 1_000_000_000
	maxPageLimit    = 1_000_000
	maxNext         = 8 << 10  // bytes of a next URL or cursor
	maxLinkHeader   = 64 << 10 // bytes of a response's Link headers
)

type pagingConfig struct {
	Type       string `json:"type"` // link|nextUrl|cursor|page|offset
	Path       string `json:"path"`
	MorePath   string `json:"morePath"`
	ItemsPath  string `json:"itemsPath"`
	Param      string `json:"param"`
	Start      *int   `json:"start"`
	LimitParam string `json:"limitParam"`
	Limit      *int   `json:"limit"`
	MaxPages   *int   `json:"maxPages"`
}

// paging is a checked pagingConfig.
type paging struct {
	kind              string
	param, limitParam string
	path, more, items []string // items nil: the body itself is the list
	itemsName         string   // for messages
	start, limit, max int
}

// newPaging checks p. server is the config's url, its placeholders not filled
// in, and params the config's query parameters.
func newPaging(p pagingConfig, server *url.URL, params map[string]string) (*paging, error) {
	types := map[string][]string{ // the fields each type reads
		"link":    {},
		"nextUrl": {"path"},
		"cursor":  {"path", "param", "morePath"},
		"page":    {"param", "start", "itemsPath"},
		"offset":  {"param", "itemsPath", "limitParam", "limit"},
	}
	fields, ok := types[p.Type]
	if !ok {
		return nil, fmt.Errorf("config: paging.type %q is not link, nextUrl, cursor, page or offset", p.Type)
	}
	for _, f := range []struct {
		name string
		set  bool
	}{
		{"path", p.Path != ""}, {"morePath", p.MorePath != ""}, {"itemsPath", p.ItemsPath != ""}, {"param", p.Param != ""},
		{"start", p.Start != nil}, {"limitParam", p.LimitParam != ""}, {"limit", p.Limit != nil},
	} {
		used := false
		for _, name := range fields {
			used = used || name == f.name
		}
		if f.set && !used {
			return nil, fmt.Errorf("config: paging.%s is not for type %s", f.name, p.Type)
		}
	}
	g := &paging{kind: p.Type, param: p.Param, limitParam: p.LimitParam, itemsName: "the body", start: 1, max: defaultMaxPages}
	for _, f := range []struct {
		name, path string
		to         *[]string
	}{{"path", p.Path, &g.path}, {"morePath", p.MorePath, &g.more}, {"itemsPath", p.ItemsPath, &g.items}} {
		if f.path == "" {
			continue
		}
		*f.to = strings.Split(f.path, ".")
		for _, step := range *f.to {
			if step == "" {
				return nil, fmt.Errorf("config: paging.%s: path %q has an empty step", f.name, f.path)
			}
		}
	}
	if g.items != nil {
		g.itemsName = p.ItemsPath
	}
	switch p.Type {
	case "nextUrl", "cursor":
		if p.Path == "" {
			return nil, fmt.Errorf("config: paging.path is required for type %s", p.Type)
		}
		if p.Type == "cursor" && p.Param == "" {
			return nil, errors.New("config: paging.param is required for type cursor")
		}
	case "page", "offset":
		if g.param == "" {
			g.param = p.Type
		}
		if (p.LimitParam == "") != (p.Limit == nil) {
			return nil, errors.New("config: paging.limitParam and paging.limit go together")
		}
		if g.limitParam == g.param {
			return nil, errors.New("config: paging.param and paging.limitParam are the same")
		}
		for _, name := range []string{g.param, g.limitParam} {
			_, twice := params[name]
			if name != "" && (twice || server.Query().Has(name)) {
				return nil, fmt.Errorf("config: the query parameter %q is set by paging: take it out of url and params", name)
			}
		}
	}
	for _, f := range []struct {
		name     string
		v        *int
		min, max int
		to       *int
	}{{"start", p.Start, 0, maxPageStart, &g.start}, {"limit", p.Limit, 1, maxPageLimit, &g.limit}, {"maxPages", p.MaxPages, 1, maxMaxPages, &g.max}} {
		if f.v == nil {
			continue
		}
		if *f.v < f.min || *f.v > f.max {
			return nil, fmt.Errorf("config: paging.%s is %d, want %d to %d", f.name, *f.v, f.min, f.max)
		}
		*f.to = *f.v
	}
	return g, nil
}

// pages is one paged fetch: it writes the page of first and those after it,
// one at a time.
func (c *client) pages(ctx context.Context, w *bufio.Writer, first *request) error {
	u, err := url.Parse(first.url)
	if err != nil {
		return errors.New("url: the filled-in URL does not parse")
	}
	f := &pagedFetch{paging: c.paging, server: c.server, first: u, page: c.paging.start, seen: map[[sha256.Size]byte]bool{}}
	r := *first
	r.url = f.begin()
	for n := 1; ; n++ {
		next, err := c.onePage(ctx, w, &r, f, n)
		if err != nil {
			return fmt.Errorf("page %d: %w", n, err)
		}
		c.fetched++
		if next == "" {
			return nil
		}
		if n == f.max {
			return fmt.Errorf("%s: there are more than %d pages (paging.maxPages), so the list is not complete: give paging.maxPages a larger number, or ask for fewer items", shown(first.url), f.max)
		}
		r.url, r.later = next, f.kind == "link" || f.kind == "nextUrl" || f.kind == "cursor"
	}
}

// onePage fetches page n, writes it, and returns the URL of the page after it,
// "" when it is the last.
func (c *client) onePage(ctx context.Context, w *bufio.Writer, r *request, f *pagedFetch, n int) (string, error) {
	resp, err := c.try(ctx, r)
	if err != nil {
		return "", err
	}
	ok := resp.status >= 200 && resp.status <= 299
	if !ok && n > 1 && c.cfg.Output == "response" {
		// Written as a row it would look like the end of the list.
		return "", c.statusError(r, resp)
	}
	if err := c.write(w, r, resp); err != nil {
		return "", err
	}
	if err := w.Flush(); err != nil {
		return "", err
	}
	if !ok {
		return "", nil // output response: the row tells the status
	}
	next, err := f.next(resp)
	if err != nil {
		return "", fmt.Errorf("%s %s: %w", c.method, shown(r.url), err)
	}
	return next, nil
}

// pagedFetch is where one paged fetch is. Its errors show neither a next URL
// nor a cursor, which may hold tokens.
type pagedFetch struct {
	*paging
	server *url.URL // the config's url: every page is on its server
	first  *url.URL
	page   int
	offset int
	seen   map[[sha256.Size]byte]bool // the next URLs or cursors so far
}

// begin is the URL of the first page.
func (f *pagedFetch) begin() string {
	switch f.kind {
	case "link", "nextUrl":
		f.again(f.first.String())
	case "cursor":
		if q := f.first.Query(); q.Has(f.param) {
			f.again(q.Get(f.param))
		}
	case "page":
		return f.with(f.param, strconv.Itoa(f.page))
	case "offset":
		if f.limit > 0 {
			f.first.RawQuery = setQuery(f.first.RawQuery, f.limitParam, strconv.Itoa(f.limit))
		}
		return f.with(f.param, "0")
	}
	return f.first.String()
}

// with is the first page's URL with the query parameter name set to value.
func (f *pagedFetch) with(name, value string) string {
	u := *f.first
	u.RawQuery = setQuery(u.RawQuery, name, value)
	return u.String()
}

// again reports whether s was seen before in this fetch.
func (f *pagedFetch) again(s string) bool {
	h := sha256.Sum256([]byte(s))
	was := f.seen[h]
	f.seen[h] = true
	return was
}

// next is the URL of the page after resp, "" when resp is the last.
func (f *pagedFetch) next(resp *response) (string, error) {
	if f.kind == "link" {
		ref, ok, err := nextLink(resp.header.Values("Link"))
		if err != nil || !ok {
			return "", err
		}
		return f.follow(resp.url, ref)
	}
	if resp.status == http.StatusNoContent {
		return "", nil
	}
	if !json.Valid(resp.body) {
		return "", fmt.Errorf("the body is not JSON, which paging.type %s reads", f.kind)
	}
	switch f.kind {
	case "nextUrl":
		v, ok := value(resp.body, f.path)
		if !ok {
			return "", nil
		}
		if v[0] != '"' {
			return "", errors.New("the value at paging.path is not a string")
		}
		ref, err := text(v)
		if err != nil || ref == "" {
			return "", err
		}
		return f.follow(resp.url, ref)
	case "cursor":
		return f.nextCursor(resp.body)
	}
	v, ok := value(resp.body, f.items)
	if !ok {
		if f.items == nil {
			return "", errors.New("the body is null, not a list")
		}
		return "", nil
	}
	if v[0] != '[' {
		hint := ""
		if f.items == nil {
			hint = ": name the field that holds the list in paging.itemsPath"
		}
		return "", fmt.Errorf("%s is not a list%s", f.itemsName, hint)
	}
	n := count(v)
	if n == 0 || n < f.limit {
		return "", nil
	}
	if f.kind == "page" {
		f.page++
		return f.with(f.param, strconv.Itoa(f.page)), nil
	}
	f.offset += n
	return f.with(f.param, strconv.Itoa(f.offset)), nil
}

func (f *pagedFetch) nextCursor(body []byte) (string, error) {
	more := false
	if f.more != nil {
		if v, ok := value(body, f.more); ok {
			switch string(v) {
			case "false":
				return "", nil
			case "true":
				more = true
			default:
				return "", errors.New("the value at paging.morePath is not true or false")
			}
		}
	}
	cursor := ""
	if v, ok := value(body, f.path); ok {
		var err error
		if cursor, err = text(v); err != nil {
			return "", err
		}
	}
	if cursor == "" {
		if more {
			return "", errors.New("paging.morePath says there are more pages, and there is no cursor at paging.path")
		}
		return "", nil
	}
	if f.again(cursor) {
		return "", errors.New("the server gave the same cursor twice: the pages would never end")
	}
	return f.with(f.param, cursor), nil
}

// value is the value at path; ok is false when it is not there or null.
func value(body []byte, path []string) ([]byte, bool) {
	v, ok := find(body, path)
	return v, ok && string(v) != "null"
}

// text is the string or number v, a next URL or cursor, of at most maxNext
// bytes.
func text(v []byte) (string, error) {
	s := string(v)
	switch {
	case v[0] == '"':
		if err := json.Unmarshal(v, &s); err != nil {
			return "", errors.New("the value at paging.path is not a string")
		}
	case v[0] != '-' && (v[0] < '0' || v[0] > '9'):
		return "", errors.New("the value at paging.path is not a string or number")
	}
	if len(s) > maxNext {
		return "", fmt.Errorf("the value at paging.path has more than %d bytes", maxNext)
	}
	return s, nil
}

// follow is the URL ref, which the server chose, resolved against current. It
// must be on the server the config names: anywhere else it could take the
// headers, or have the node fetch what only the node can reach.
func (f *pagedFetch) follow(current *url.URL, ref string) (string, error) {
	if len(ref) > maxNext {
		return "", fmt.Errorf("the URL of the next page has more than %d bytes", maxNext)
	}
	r, err := url.Parse(ref)
	if err != nil {
		return "", errors.New("the URL of the next page does not parse") // err shows it
	}
	if r.User != nil {
		return "", errors.New("refused the URL of the next page: it holds a user name")
	}
	u := current.ResolveReference(r)
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.Opaque != "" {
		return "", errors.New("refused the URL of the next page: it is not an http or https URL with a host")
	}
	if !sameServer(u, f.server) {
		host := u.Host
		if len(host) > 255 {
			host = host[:255]
		}
		return "", fmt.Errorf("refused the URL of the next page: it is on another server, %q over %s, and url is on %q over %s", host, u.Scheme, f.server.Host, f.server.Scheme)
	}
	// Written as in the config, for the check of redirects and the login a
	// URL may hold.
	u.Host, u.User = f.server.Host, f.server.User
	u.Fragment, u.RawFragment = "", ""
	u.RawQuery = strings.ReplaceAll(u.RawQuery, " ", "%20") // would end the request's URL
	s := u.String()
	if len(s) > maxNext {
		return "", fmt.Errorf("the URL of the next page has more than %d bytes", maxNext)
	}
	if f.again(s) {
		return "", errors.New("the server gave the same URL of a next page twice: the pages would never end")
	}
	return s, nil
}

// sameServer reports whether a and b have the same scheme, host and port.
func sameServer(a, b *url.URL) bool {
	port := func(u *url.URL) string {
		if p := u.Port(); p != "" {
			p, _ = samePort(p)
			return p
		}
		if u.Scheme == "https" {
			return "443"
		}
		return "80"
	}
	return a.Scheme == b.Scheme && sameHost(a.Hostname()) == sameHost(b.Hostname()) && port(a) == port(b)
}

// setQuery is the query raw with the parameter name set to value, the others
// left as they are written.
func setQuery(raw, name, value string) string {
	var out []string
	for _, pair := range strings.Split(raw, "&") {
		k, _, _ := strings.Cut(pair, "=")
		if k, err := url.QueryUnescape(k); pair == "" || err == nil && k == name {
			continue
		}
		out = append(out, pair)
	}
	return strings.Join(append(out, url.QueryEscape(name)+"="+url.QueryEscape(value)), "&")
}

// nextLink is the target of the first link with the relation next in the Link
// headers (RFC 8288). A header that cannot be read is an error, not the end of
// the pages.
func nextLink(headers []string) (target string, ok bool, err error) {
	bad := errors.New("the response's Link header cannot be read")
	size := 0
	for _, h := range headers {
		if size += len(h); size > maxLinkHeader {
			return "", false, fmt.Errorf("the response's Link headers have more than %d bytes", maxLinkHeader)
		}
	}
	for _, h := range headers {
		for {
			if h = strings.TrimLeft(h, " \t,"); h == "" {
				break
			}
			end := strings.IndexByte(h, '>')
			if h[0] != '<' || end < 0 {
				return "", false, bad
			}
			ref := strings.TrimSpace(h[1:end])
			h = h[end+1:]
			rel, hasRel, anchor := "", false, false
			for {
				if h = strings.TrimLeft(h, " \t"); h == "" || h[0] == ',' {
					break
				}
				if h[0] != ';' {
					return "", false, bad
				}
				h = strings.TrimLeft(h[1:], " \t")
				i := strings.IndexAny(h, "=;,")
				if i < 0 {
					i = len(h)
				}
				name, val := strings.ToLower(strings.TrimSpace(h[:i])), ""
				if h = h[i:]; h != "" && h[0] == '=' {
					if val, h, ok = linkValue(strings.TrimLeft(h[1:], " \t")); !ok {
						return "", false, bad
					}
				}
				switch {
				case name == "rel" && !hasRel: // later ones do not count
					rel, hasRel = val, true
				case name == "anchor":
					anchor = true
				}
			}
			for _, t := range strings.Fields(rel) {
				if !strings.EqualFold(t, "next") {
					continue
				}
				if anchor {
					return "", false, errors.New("the response's Link header has a next link with an anchor, which is not supported")
				}
				return ref, true, nil
			}
		}
	}
	return "", false, nil
}

// linkValue reads a parameter's value, a token or a quoted string, off the
// start of h.
func linkValue(h string) (val, rest string, ok bool) {
	if !strings.HasPrefix(h, `"`) {
		i := strings.IndexAny(h, ";,")
		if i < 0 {
			i = len(h)
		}
		return strings.TrimSpace(h[:i]), h[i:], true
	}
	var b strings.Builder
	for i := 1; i < len(h); i++ {
		switch h[i] {
		case '"':
			return b.String(), h[i+1:], true
		case '\\':
			if i++; i == len(h) {
				return "", "", false
			}
		}
		b.WriteByte(h[i])
	}
	return "", "", false
}
