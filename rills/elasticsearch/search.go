package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"time"
)

// Paging is by the scroll API. The other way to read more than one page, a
// sort with search_after, needs a point in time to give each document
// exactly once, and the two products open one with different requests
// (_pit and _search/point_in_time). A scroll is the same in both, and also
// reads the index as it was when the search began.
const (
	scrollPath  = "/_search/scroll"
	maxPage     = 64 << 20 // bytes of a page
	maxScrollID = 1 << 20  // bytes; one names every shard of the search
	clearWait   = 3 * time.Second

	// scrollGone is the error of a scroll the server no longer has.
	scrollGone     = "search_context_missing_exception"
	scrollGoneHint = " (the server dropped the scroll, since the node took longer than scrollKeepAliveMinutes to write a page: lower pageSize or raise scrollKeepAliveMinutes)"
)

// scrollStart finds the scroll in the start of an answer that is not whole:
// both products write it first.
var scrollStart = regexp.MustCompile(`^\s*\{\s*"_scroll_id"\s*:\s*"([^"\\]+)"`)

// page is an answer with hits. It points into the buffer of the answer.
type page struct {
	scrollID string
	total    int64 // -1: not given
	exact    bool
	hits     []byte // an array
}

func (j *job) search(ctx context.Context) error {
	// The rows of the input are not used, but its end is waited for: the
	// nodes before this one may be writing what is searched.
	if _, err := io.Copy(io.Discard, j.stdin); err != nil {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return fmt.Errorf("reading stdin: %w", err)
	}
	c := j.cfg
	keep := strconv.Itoa(c.ScrollKeepAliveMinutes) + "m"
	perPage := c.PageSize
	if c.Limit > 0 {
		perPage = int(min(int64(perPage), c.Limit))
	}
	body := map[string]any{"size": perPage, "query": c.Query, "track_total_hits": true}
	if len(c.Source) > 0 {
		body["_source"] = c.Source
	}
	if c.Sort != nil {
		body["sort"] = c.Sort
	} else {
		// The order of the index: the fastest, as nothing is scored.
		body["sort"] = []string{"_doc"}
	}
	ask := func(what, path string, body any, busy bool) (*page, error) {
		err := j.client.call(ctx, &request{what: what, method: http.MethodPost, path: path, contentType: "application/json",
			body: marshal(body), limit: maxPage, tooLarge: ": lower pageSize, or name the fields you need in source", busy: busy}, &j.answer)
		if err != nil {
			return nil, err
		}
		return j.readPage(j.answer.Bytes())
	}
	p, err := ask("the search", "/"+c.Index+"/_search?scroll="+keep, body, true)
	scroll := ""
	defer func() { j.clearScroll(ctx, scroll) }()
	if p != nil && p.scrollID != "" {
		scroll = p.scrollID
	}
	if err != nil {
		if b := j.answer.Bytes(); scroll == "" {
			if m := scrollStart.FindSubmatch(b[:min(len(b), maxScrollID)]); m != nil {
				scroll = string(m[1])
			}
		}
		return err
	}
	if p.total < 0 || !p.exact {
		return errors.New("the search: the answer has no exact number of hits: is url an Elasticsearch or OpenSearch server?")
	}
	total := p.total
	if c.MaxRows > 0 && total > c.MaxRows {
		return fmt.Errorf("the search has %s, more than maxRows (%d); no row was written", plural(total, "hit"), c.MaxRows)
	}
	for {
		before := j.rows
		if c.Limit == 0 {
			n := int64(0)
			if err := elements(p.hits, func([]byte) error { n++; return nil }); err != nil {
				return err
			}
			if j.rows+n > total {
				return fmt.Errorf("the search: the server gave more than the %s it found", plural(total, "hit"))
			}
		}
		if err := j.writeHits(p.hits); err != nil {
			return err
		}
		if c.Limit > 0 && j.rows >= c.Limit || j.rows >= total {
			break
		}
		// A page less would otherwise go unseen.
		if j.rows == before {
			return fmt.Errorf("the search: the server gave %d of %s and then no more", j.rows, plural(total, "hit"))
		}
		if scroll == "" {
			return errors.New("the search: the answer has no _scroll_id")
		}
		// A page is asked for again only when the server refused to give it:
		// if its answer was lost, the scroll has moved on. A refusal of only
		// some shards could have moved it too; the count above finds that, but
		// not with limit, where nobody reads to the end.
		p, err = ask("the next page of the search", scrollPath, map[string]string{"scroll": keep, "scroll_id": scroll}, c.Limit == 0)
		if p != nil && p.scrollID != "" {
			scroll = p.scrollID
		}
		if err != nil {
			return err
		}
	}
	if err := j.w.Flush(); err != nil {
		return err
	}
	j.log("read %s of %s", plural(j.rows, "document"), c.Index)
	return nil
}

// readPage reads an answer. With an error the page has what is known of it,
// so that its scroll can be cleared.
func (j *job) readPage(b []byte) (*page, error) {
	p := &page{total: -1}
	var timedOut bool
	var failed int64
	var failure cause
	failures := 0
	err := members(b, 0, func(m *member) error {
		switch {
		case m.is("_scroll_id"):
			if len(m.value) > maxScrollID {
				return errors.New("the _scroll_id is too long")
			}
			return json.Unmarshal(m.value, &p.scrollID)
		case m.is("timed_out"):
			timedOut = string(m.value) == "true"
		case m.is("_shards"):
			return members(m.value, 0, func(m *member) error {
				switch {
				case m.is("failed"):
					if len(m.value) > 20 {
						return errors.New("no number of shards")
					}
					var err error
					failed, err = strconv.ParseInt(string(m.value), 10, 64)
					return err
				case m.is("failures"):
					return elements(m.value, func(v []byte) error {
						// Only the first is told of.
						if failures++; failures > 1 || len(v) > maxErrorBody {
							return nil
						}
						var f struct{ Reason cause }
						err := json.Unmarshal(v, &f)
						failure = f.Reason
						return err
					})
				}
				return nil
			})
		case m.is("hits"):
			return members(m.value, 0, func(m *member) error {
				switch {
				case m.is("hits"):
					p.hits = m.value
				case m.is("total"):
					var t struct {
						Value    *int64
						Relation string
					}
					if len(m.value) > maxErrorBody {
						return errors.New("no number of hits")
					}
					if err := json.Unmarshal(m.value, &t); err != nil {
						return err
					}
					if t.Value != nil {
						p.total, p.exact = *t.Value, t.Relation == "eq"
					}
				}
				return nil
			})
		}
		return nil
	})
	switch {
	// Both products answer 200 when a part of the index could not be read.
	case failed > 0:
		text := ""
		if failure.Type != "" {
			text = ": " + kindOf(failure.Type) + ": " + j.client.short(failure.Reason)
		}
		if failure.Type == scrollGone {
			text += scrollGoneHint
		}
		return p, fmt.Errorf("the search: %s failed, so hits are missing%s", plural(failed, "shard"), text)
	case timedOut:
		return p, errors.New("the search: the server ran out of its own time for it, so hits are missing")
	case err != nil || p.hits == nil || p.hits[0] != '[':
		return p, errors.New("the search: the answer is not one of a search: is url an Elasticsearch or OpenSearch server?")
	}
	return p, nil
}

// writeHits writes a row for each hit, up to limit.
func (j *job) writeHits(hits []byte) error {
	return elements(hits, func(hit []byte) error {
		if j.cfg.Limit > 0 && j.rows >= j.cfg.Limit {
			return nil
		}
		var index, id, source, sort []byte
		err := members(hit, 0, func(m *member) error {
			switch {
			case m.is("_index"):
				index = m.value
			case m.is("_id"):
				id = m.value
			case m.is("_source"):
				source = m.value
			case m.is("sort"):
				sort = m.value
			}
			return nil
		})
		if err != nil || id == nil || index == nil {
			return errors.New("the search: a hit has no _index and _id")
		}
		j.rows++
		if j.cfg.Flatten {
			err = writeFlat(j.w, id, source)
		} else {
			if source == nil { // the index does not keep it
				source = []byte("null")
			}
			writeRaw(j.w, `{"_index":`, index)
			writeRaw(j.w, `,"_id":`, id)
			writeRaw(j.w, `,"_source":`, source)
			if j.cfg.Sort != nil && sort != nil {
				writeRaw(j.w, `,"sort":`, sort)
			}
			_, err = j.w.WriteString("}\n")
		}
		return err
	})
}

// writeFlat writes the fields of source after _id. No index takes a field
// _id inside a document, but one that does not look inside may hold it.
func writeFlat(w *bufio.Writer, id, source []byte) error {
	writeRaw(w, `{"_id":`, id)
	if source != nil {
		err := members(source, 0, func(m *member) error {
			if !m.is("_id") {
				writeRaw(w, ",", m.name)
				writeRaw(w, ":", m.value)
			}
			return nil
		})
		if err != nil {
			return errors.New("the search: the _source of a hit is not an object")
		}
	}
	_, err := w.WriteString("}\n")
	return err
}

// writeRaw writes before and value, valid JSON, on one line: a document is
// given back as it was sent, line ends included. An error stays in w.
func writeRaw(w *bufio.Writer, before string, value []byte) {
	_, _ = w.WriteString(before)
	for {
		// A line end in valid JSON is white space.
		i := bytes.IndexAny(value, "\r\n")
		if i < 0 {
			_, _ = w.Write(value)
			return
		}
		_, _ = w.Write(value[:i])
		_ = w.WriteByte(' ')
		value = value[i+1:]
	}
}

// clearScroll makes the server drop the scroll, of which it can keep only so
// many. It does so for a node that failed or was told to stop too.
func (j *job) clearScroll(ctx context.Context, id string) {
	if id == "" {
		return
	}
	var buf bytes.Buffer
	status, _, err := j.client.once(context.WithoutCancel(ctx), &request{wait: clearWait, what: "closing the scroll", method: http.MethodDelete, path: scrollPath, contentType: "application/json",
		body: marshal(map[string][]string{"scroll_id": {id}}), limit: maxErrorBody}, &buf)
	// 404: it is gone already.
	if err != nil && status != http.StatusNotFound {
		j.log("WARNING: %v; the server closes it by itself after %s", err, plural(int64(j.cfg.ScrollKeepAliveMinutes), "minute"))
	}
}
