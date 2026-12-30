package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

// envWorkID names what every attempt of this node in this Run, or of this
// batch of a parallel node, does alike. The engine leaves it out where an
// attempt may have other input.
const envWorkID = "RUNNEL_WORK_ID"

var workRE = regexp.MustCompile(`^[A-Za-z0-9_-]{1,1000}$`)

// batch is the rows of one INSERT.
type batch struct {
	body        []byte
	rows        int
	first, last int // lines of the input
}

// insert sends the input's rows in batches. Where a batch ends depends on the
// input and the config alone, never on time, so that a node that is started
// again makes the same batches and gives each the same token.
func (j *job) insert(ctx context.Context) error {
	c := j.cfg
	work := os.Getenv(envWorkID)
	if work != "" && !workRE.MatchString(work) {
		work = ""
	}
	if work == "" {
		j.log("restart protection is off: the node has no %s; if it is started again it may insert its rows twice", envWorkID)
	}
	b := &batch{}
	batches := 0
	send := func() error {
		if b.rows == 0 {
			return nil
		}
		batches++
		token := ""
		if work != "" {
			token = work + "-" + strconv.Itoa(batches)
		}
		if err := j.sendBatch(ctx, b, token); err != nil {
			return fmt.Errorf("batch %d (lines %d to %d): %w", batches, b.first, b.last, err)
		}
		j.rows += int64(b.rows)
		// The body is made anew, since the HTTP client may read the old one
		// for a moment after the answer.
		*b = batch{body: make([]byte, 0, min(len(b.body)+len(b.body)/8, c.BatchBytes))}
		return nil
	}
	err := func() error {
		br := bufio.NewReaderSize(j.stdin, 64<<10)
		var line []byte
		for n := 1; ; n++ {
			var err error
			line, err = readLine(br, line[:0], maxRow)
			if errors.Is(err, errTooLong) {
				return fmt.Errorf("line %d: the row is more than %d MiB", n, maxRow>>20)
			}
			if err != nil && err != io.EOF {
				return fmt.Errorf("reading stdin: %w", err)
			}
			if row := bytes.TrimSpace(line); len(row) > 0 {
				if !utf8.Valid(row) || row[0] != '{' || !json.Valid(row) {
					return fmt.Errorf("line %d: the row is not a JSON object", n)
				}
				if b.rows == c.BatchRows || b.rows > 0 && len(b.body)+len(row)+1 > c.BatchBytes {
					if err := send(); err != nil {
						return err
					}
				}
				if b.rows == 0 {
					b.first = n
				}
				b.rows, b.last = b.rows+1, n
				b.body = append(append(b.body, row...), '\n')
			}
			if err == io.EOF {
				return send()
			}
		}
	}()
	if ctx.Err() != nil {
		j.log("stopped before the end of the input: %d rows written to %s, no later batch", j.rows, c.Table)
		return ctx.Err()
	}
	if err != nil {
		return fmt.Errorf("%w; %d rows were written to %s before it", err, j.rows, c.Table)
	}
	j.log("wrote %d rows to %s in %d batches", j.rows, c.Table, batches)
	return nil
}

func (j *job) sendBatch(ctx context.Context, b *batch, token string) error {
	q := url.Values{
		"query": {j.cfg.statement},
		// The answer waits for the end, so that its status is the result's.
		"wait_end_of_query": {"1"},
		// The batches are large already, and one that is written when the
		// server says so.
		"async_insert": {"0"},
		// The server's default drops a field that is not a column without a
		// word.
		"input_format_skip_unknown_fields": {"0"},
		// Takes 2026-12-01T10:00:00Z too, as other rills write times.
		"date_time_input_format": {"best_effort"},
	}
	for k, v := range j.cfg.settings {
		q.Set(k, v)
	}
	if token != "" {
		q.Set("insert_deduplication_token", token)
	}
	err := j.client.send(ctx, q, b.body, func(body io.Reader) error {
		text, err := io.ReadAll(io.LimitReader(body, maxErrorBody))
		if err != nil {
			return err
		}
		if s := strings.TrimSpace(string(text)); s != "" {
			if e := parseError("", s); e.code != 0 {
				return &refused{e, j.cfg.describe(e, "")}
			}
			return fmt.Errorf("the answer is not that of an INSERT: is %s the HTTP port of a ClickHouse server?", j.cfg.addr())
		}
		return nil
	})
	if err == nil || errors.As(err, new(notRun)) {
		return err
	}
	var r *refused
	if !errors.As(err, &r) {
		return fmt.Errorf("%w; the batch may have been written", err)
	}
	// The row's number, as the server counts it; nothing else of the text.
	if all := rowRE.FindAllStringSubmatch(r.serverError.text, -1); all != nil {
		if n, _ := strconv.Atoi(all[len(all)-1][1]); n > 0 && n <= b.rows {
			return fmt.Errorf("%w, at row %d of the batch", err, n)
		}
	}
	return err
}
