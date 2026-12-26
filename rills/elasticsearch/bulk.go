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
	"strconv"
	"unicode/utf8"
)

// item is one document of a batch: where its lines are in the request's
// body, and its input row in the batch's rows.
type item struct {
	line           int // of the input
	start, end     int // in body
	rowFrom, rowTo int // in rows
	status         int // of the server's answer; 0: none yet
	kind           string
	refused        bool
}

// batch is what one bulk request sends.
type batch struct {
	items []item
	body  []byte
	rows  []byte
}

func (j *job) bulk(ctx context.Context) error {
	c := j.cfg
	b := &batch{}
	send := func() error {
		if len(b.items) == 0 {
			return nil
		}
		if err := j.sendBatch(ctx, b); err != nil {
			return err
		}
		// The body is made anew, since the HTTP client may read the old one
		// for a moment after the answer.
		b.items, b.rows, b.body = b.items[:0], b.rows[:0], make([]byte, 0, min(len(b.body)+len(b.body)/8, c.BatchBytes))
		return nil
	}
	err := lines(ctx, j.stdin, maxRow, func(n int, line []byte) error {
		row := bytes.TrimSpace(line)
		action, doc, err := c.entry(row)
		if errors.Is(err, errRepeats) && c.OnError == skip {
			j.skip(n, err.Error())
			return nil
		}
		if err != nil {
			return fmt.Errorf("line %d: %w", n, err)
		}
		size := len(action) + len(doc) + len(`{"doc":,"doc_as_upsert":true}`) + 2
		if len(b.items) == c.BatchRows || len(b.items) > 0 && len(b.body)+size > c.BatchBytes {
			if err := send(); err != nil {
				return err
			}
		}
		it := item{line: n, start: len(b.body), rowFrom: len(b.rows)}
		b.body = append(append(b.body, action...), '\n')
		switch c.Op {
		case opIndex, opCreate:
			b.body = append(append(b.body, doc...), '\n')
		case opUpdate:
			b.body = append(append(b.body, `{"doc":`...), doc...)
			if c.Upsert {
				b.body = append(b.body, `,"doc_as_upsert":true`...)
			}
			b.body = append(b.body, "}\n"...)
		}
		b.rows = append(b.rows, line...)
		it.end, it.rowTo = len(b.body), len(b.rows)
		b.items = append(b.items, it)
		return nil
	})
	if err == nil && ctx.Err() == nil {
		err = send()
	}
	if ctx.Err() != nil {
		err = context.Cause(ctx)
	}
	if err != nil {
		if j.batches > 0 && ctx.Err() == nil {
			err = fmt.Errorf("%w; %s before it", err, j.counts())
		}
		return err
	}
	if err := j.w.Flush(); err != nil {
		return err
	}
	j.log("%s", j.counts())
	return nil
}

// counts says what was done so far.
func (j *job) counts() string {
	done := map[string]string{opIndex: "indexed", opCreate: "created", opUpdate: "updated", opDelete: "deleted"}[j.cfg.Op]
	text := fmt.Sprintf("%s %s in %s", done, plural(j.rows, "document"), plural(j.batches, "batch"))
	if j.missing > 0 {
		text += fmt.Sprintf(", %d were not there", j.missing)
	}
	if j.existed > 0 {
		text += fmt.Sprintf(", %d existed already", j.existed)
	}
	if j.skipped > 0 {
		text += fmt.Sprintf(", %d refused and skipped (the first: %s)", j.skipped, j.firstSkipped)
	}
	return text
}

// skip counts a document that is left out.
func (j *job) skip(line int, why string) {
	if j.skipped++; j.skipped == 1 || line < j.skippedLine {
		j.skippedLine, j.firstSkipped = line, fmt.Sprintf("line %d: %s", line, why)
	}
}

// errRepeats is a fault of the document that the server does not find in an
// update: it would take one of the values.
var errRepeats = errors.New("the row has a field more than once")

// entry is the action of a row's document, and the document. Its errors
// quote nothing of the row.
func (c *config) entry(row []byte) (action, doc []byte, err error) {
	// One line that is not JSON would have the server refuse the whole batch.
	if !utf8.Valid(row) {
		return nil, nil, errors.New("the row is not valid UTF-8")
	}
	if len(row) == 0 || row[0] != '{' || !json.Valid(row) {
		return nil, nil, errors.New("the row is not a JSON object")
	}
	var meta struct {
		ID      string `json:"_id,omitempty"`
		Routing string `json:"routing,omitempty"`
		Retry   int    `json:"retry_on_conflict,omitempty"`
	}
	if c.Op == opUpdate {
		if repeatsField(row) {
			return nil, nil, errRepeats
		}
		// Another writer may change the document between the server's read
		// and write.
		meta.Retry = 3
	}
	doc = row
	key := func(name string, path []string) (text string, from, to int, err error) {
		value, from, to, err := find(row, path)
		if err == nil {
			text, err = keyText(value)
		}
		if err != nil {
			err = fmt.Errorf("the field of %s: %w", name, err)
		}
		return text, from, to, err
	}
	if c.idPath != nil {
		id, from, to, err := key("idField", c.idPath)
		if err != nil {
			return nil, nil, err
		}
		meta.ID = id
		if c.RemoveIDField {
			doc = append(append(make([]byte, 0, len(row)), row[:from]...), row[to:]...)
		}
	}
	if c.routing != nil {
		if meta.Routing, _, _, err = key("routingField", c.routing); err != nil {
			return nil, nil, err
		}
	}
	return marshal(map[string]any{c.Op: meta}), doc, nil
}

// sendBatch sends b until the server has taken or refused each document, and
// then passes on the rows of those it took.
func (j *job) sendBatch(ctx context.Context, b *batch) error {
	// Left out of the answer is what the rill does not use, such as the
	// reason of an error, which quotes the document.
	path := "/" + j.cfg.Index + "/_bulk?filter_path=items.*.status,items.*.error.type"
	if j.cfg.waitFor {
		path += "&refresh=" + refreshWaitFor
	}
	todo := make([]*item, len(b.items))
	for i := range b.items {
		todo[i] = &b.items[i]
	}
	body, wait := b.body, j.client.retryWait
	for attempt := 0; ; attempt++ {
		err := j.client.call(ctx, &request{what: "the batch of " + b.span(), method: http.MethodPost, path: path, contentType: "application/x-ndjson",
			body: body, limit: maxErrorBody + int64(len(todo))<<10, busy: true, repeat: j.cfg.repeatable(), bulk: true}, &j.answer)
		if err != nil {
			return err
		}
		if err := readItems(j.answer.Bytes(), todo); err != nil {
			return fmt.Errorf("the batch of %s: %w; it may have been written", b.span(), err)
		}
		var busy []*item
		for _, it := range todo {
			if err := j.judge(it); err != nil {
				return fmt.Errorf("%w; others of its batch may have been written", err)
			}
			if it.status == http.StatusTooManyRequests {
				busy = append(busy, it)
			}
		}
		if len(busy) == 0 {
			break
		}
		if len(busy) < len(todo) { // it goes on, if slowly
			attempt, wait = 0, j.client.retryWait
		}
		if attempt == retries {
			return fmt.Errorf("line %d: the server is too busy for its document (HTTP 429 %s, tried %d times)", busy[0].line, busy[0].kind, attempt+1)
		}
		if !pause(ctx, wait) {
			return context.Cause(ctx)
		}
		wait *= 2
		// The documents of one _id keep their order: they are on one shard,
		// which refuses its whole part of a request when it is busy.
		body = make([]byte, 0, len(body))
		for _, it := range busy {
			body = append(body, b.body[it.start:it.end]...)
		}
		todo = busy
	}
	j.batches++
	for i := range b.items {
		it := &b.items[i]
		if it.refused {
			continue
		}
		switch it.status {
		case http.StatusConflict:
			j.existed++
		case http.StatusNotFound:
			j.missing++
		default:
			j.rows++
		}
		if _, err := j.w.Write(b.rows[it.rowFrom:it.rowTo]); err != nil {
			return err
		}
	}
	return j.w.Flush()
}

// span names the input lines of b.
func (b *batch) span() string {
	first, last := b.items[0].line, b.items[len(b.items)-1].line
	if first == last {
		return fmt.Sprintf("line %d", first)
	}
	return fmt.Sprintf("lines %d to %d", first, last)
}

// judge decides what the server's answer for it means: nil when the document
// is done, is skipped, or is to be sent again (429).
func (j *job) judge(it *item) error {
	if it.kind == "" {
		// Deleting a document that is not there is 404 without an error.
		if it.status >= 200 && it.status <= 299 || it.status == http.StatusNotFound && j.cfg.Op == opDelete {
			return nil
		}
	}
	conflict := it.status == http.StatusConflict && it.kind == "version_conflict_engine_exception"
	switch {
	case it.status == http.StatusTooManyRequests:
		return nil
	case conflict && j.cfg.OnConflict == skip:
		return nil
	}
	refusal := fmt.Sprintf("HTTP %d %s", it.status, it.kind)
	// What exists already is for onConflict alone to skip: every document
	// does when a node with op create is started again.
	if j.cfg.OnError == skip && documentFaults[it.kind] && !(conflict && j.cfg.Op == opCreate) {
		it.refused = true
		j.skip(it.line, refusal)
		return nil
	}
	return fmt.Errorf("the server refused the document of line %d: %s", it.line, refusal)
}

// documentFaults are the errors onError: skip is for. Any other, such as a
// missing index or right, or an illegal_argument_exception, which can be an
// alias without a write index, would have every document skipped, and the
// node succeed.
var documentFaults = map[string]bool{
	"mapper_parsing_exception":          true, // OpenSearch, and Elasticsearch before 8.8
	"document_parsing_exception":        true, // Elasticsearch
	"strict_dynamic_mapping_exception":  true,
	"version_conflict_engine_exception": true,
	"document_missing_exception":        true,
}

// readItems puts the answer for each document into items, which are in the
// order of the request.
func readItems(answer []byte, items []*item) error {
	notBulk := errors.New("the answer is not one of a bulk request: is url an Elasticsearch or OpenSearch server?")
	n := 0
	err := members(answer, 0, func(m *member) error {
		if !m.is("items") {
			return nil
		}
		return elements(m.value, func(v []byte) error {
			return members(v, 0, func(m *member) error { // its op
				if n == len(items) {
					return notBulk
				}
				it := items[n]
				n++
				it.status, it.kind = 0, ""
				return members(m.value, 0, func(m *member) error {
					var err error
					switch {
					case m.is("status"):
						it.status, err = strconv.Atoi(string(m.value))
					case m.is("error"):
						var c cause
						err = json.Unmarshal(m.value, &c)
						it.kind = kindOf(c.Type)
					}
					return err
				})
			})
		})
	})
	if err != nil || n != len(items) {
		return notBulk
	}
	return nil
}

// lines calls f for each line of r that is not blank, LF included (a last
// line without one gets one), with its number. A line of more than limit
// bytes is an error, found before the rest of it is read. f must not keep
// the line. It returns nil at the end of r or when ctx ends.
func lines(ctx context.Context, r io.Reader, limit int, f func(n int, line []byte) error) error {
	br := bufio.NewReaderSize(r, 64<<10)
	var line []byte
	for n := 1; ctx.Err() == nil; n++ {
		line = line[:0]
		var err error
		for more := true; more; {
			var part []byte
			part, err = br.ReadSlice('\n')
			if len(line)+len(bytes.TrimSuffix(part, []byte{'\n'})) > limit {
				return fmt.Errorf("line %d: the row is more than %d MiB", n, limit>>20)
			}
			line = append(line, part...)
			more = errors.Is(err, bufio.ErrBufferFull)
		}
		if err != nil && err != io.EOF {
			return fmt.Errorf("reading stdin: %w", err)
		}
		if len(bytes.TrimSpace(line)) > 0 {
			if line[len(line)-1] != '\n' {
				line = append(line, '\n')
			}
			if err := f(n, line); err != nil {
				return err
			}
		}
		if err == io.EOF {
			return nil
		}
	}
	return nil
}
