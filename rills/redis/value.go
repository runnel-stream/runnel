package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/redis/go-redis/v9"

	"runnel.stream/runnel/rills/internal/rill"
)

// value is what a key holds.
type value struct {
	kind string // string, hash, list, set, zset, or a type without values here
	ttl  int64  // in milliseconds; below 0: the key does not expire
	text string // of a string
	// parts are a hash's fields and values in turn, a zset's members and
	// scores in turn, or the elements of a list or set.
	parts []string
}

// partCost is what each part counts besides its bytes: about what it takes
// in memory, and more than what surrounds it in the server's answer.
const partCost = 16

func (v *value) size() int {
	n := len(v.text)
	for _, p := range v.parts {
		n += len(p) + partCost
	}
	return n
}

// Around a key in an error, for shortenKeys. The quoted key has none.
const keyBegin, keyEnd = "\x01", "\x02"

// quoteKey is a key as errors have it, in full: were it cut here, a part of
// a secret at the cut would not be found and taken out.
func quoteKey(key string) string { return keyBegin + strconv.Quote(key) + keyEnd }

var keyRE = regexp.MustCompile(keyBegin + "[^" + keyEnd + "]*" + keyEnd)

// shortenKeys cuts the keys in a text that is free of secrets.
func shortenKeys(text string) string {
	return keyRE.ReplaceAllStringFunc(text, func(k string) string {
		k = k[1 : len(k)-1]
		if len(k) > 200 {
			k = strings.ToValidUTF8(k[:200], "") + "…"
		}
		return k
	})
}

// answerLimit is for an answer that may hold one value of the largest size.
func (c *config) answerLimit() int64 {
	return max(answerBytes, int64(c.MaxValueBytes)+answerExtra)
}

// tooLarge is the error for a value over maxValueBytes; what names it.
func (c *config) tooLarge(what string) error {
	return fmt.Errorf("%s is larger than %d bytes (maxValueBytes)", what, c.MaxValueBytes)
}

// smaller makes chunk, of which n were asked for, fit after the answer was
// too large; false when it was one already.
func (r *runner) smaller(n int) bool {
	if n == 1 {
		return false
	}
	r.chunk = n / 2
	return true
}

// larger lets chunk grow again after an answer that had room.
func (r *runner) larger(limit int64) {
	if r.guard.left.Load() > limit*3/4 && r.guard.elements.Load() > limit/elementBytes/2 {
		r.chunk = min(2*r.chunk, r.cfg.BatchSize)
	}
}

// fetch looks keys up and calls f for each, in their order; the value is nil
// for a key that is not there. Of large values it holds only some at a time.
func (r *runner) fetch(ctx context.Context, keys []string, withValues bool, f func(i int, v *value) error) error {
	limit := r.cfg.answerLimit()
	for at := 0; at < len(keys); {
		part := keys[at:min(at+r.chunk, len(keys))]
		vs, err := r.lookUp(ctx, part, withValues, limit)
		if errors.Is(err, errTooLarge) {
			if r.smaller(len(part)) {
				continue
			}
			return r.cfg.tooLarge("the value of the key " + quoteKey(part[0]))
		}
		if err != nil {
			return err
		}
		r.larger(limit)
		for i, v := range vs {
			if v != nil && v.size() > r.cfg.MaxValueBytes {
				return r.cfg.tooLarge("the value of the key " + quoteKey(part[i]))
			}
			if err := f(at+i, v); err != nil {
				return err
			}
		}
		at += len(part)
	}
	return nil
}

// lookUp reads the types and times to live of keys, and then their values.
func (r *runner) lookUp(ctx context.Context, keys []string, withValues bool, limit int64) ([]*value, error) {
	pipe := r.client.Pipeline()
	types := make([]*redis.StatusCmd, len(keys))
	ttls := make([]*redis.IntCmd, len(keys))
	for i, k := range keys {
		types[i] = pipe.Type(ctx, k)
		// Not as a time.Duration, which holds no more than 292 years.
		ttls[i] = redis.NewIntCmd(ctx, "pttl", k)
		_ = pipe.Process(ctx, ttls[i])
	}
	if err := r.exec(ctx, pipe, limit); err != nil {
		return nil, err
	}
	failed := func(i int, err error) error {
		return fmt.Errorf("reading the key %s: %w", quoteKey(keys[i]), explain(err))
	}
	vs := make([]*value, len(keys))
	texts := make([]*redis.StringCmd, len(keys))
	there := make([]*redis.IntCmd, len(keys))
	parts := make([]*redis.StringSliceCmd, len(keys))
	pipe = r.client.Pipeline()
	for i, k := range keys {
		if err := errors.Join(types[i].Err(), ttls[i].Err()); err != nil {
			return nil, failed(i, err)
		}
		v := &value{kind: types[i].Val(), ttl: ttls[i].Val()}
		if v.kind == "none" || v.ttl == -2 {
			continue
		}
		vs[i] = v
		if !withValues {
			continue
		}
		slices := func(args ...any) {
			parts[i] = redis.NewStringSliceCmd(ctx, args...)
			_ = pipe.Process(ctx, parts[i])
		}
		switch v.kind {
		case "string":
			// One byte more than allowed shows that there are more.
			texts[i] = pipe.GetRange(ctx, k, 0, int64(r.cfg.MaxValueBytes))
			there[i] = pipe.Exists(ctx, k) // GETRANGE of no key is empty too
		case "hash":
			slices("hgetall", k)
		case "list":
			slices("lrange", k, 0, -1)
		case "set":
			slices("smembers", k)
		case "zset":
			slices("zrange", k, 0, -1, "withscores")
		default:
			return nil, fmt.Errorf("the key %s holds a value of the type %s, which the rill cannot read", quoteKey(k), kindRE.FindString(v.kind))
		}
	}
	if pipe.Len() == 0 {
		return vs, nil
	}
	if err := r.exec(ctx, pipe, limit); err != nil {
		return nil, err
	}
	var unsure []int
	for i, v := range vs {
		switch {
		case texts[i] != nil:
			if err := errors.Join(texts[i].Err(), there[i].Err()); err != nil {
				return nil, failed(i, err)
			}
			v.text = texts[i].Val()
			if there[i].Val() == 0 {
				vs[i] = nil // it went meanwhile
			} else if v.text == "" {
				unsure = append(unsure, i)
			}
		case parts[i] != nil:
			if err := parts[i].Err(); err != nil {
				return nil, failed(i, err)
			}
			if v.parts = parts[i].Val(); len(v.parts) == 0 {
				vs[i] = nil // Redis has no empty ones: it went meanwhile
			}
			if (v.kind == "hash" || v.kind == "zset") && len(v.parts)%2 != 0 {
				return nil, failed(i, errors.New("the server's answer is not complete"))
			}
		}
	}
	return vs, r.readEmpty(ctx, keys, vs, unsure, limit)
}

// readEmpty reads the strings again that seemed empty: such a key may have
// gone before GETRANGE and been written again before EXISTS. GET tells no
// key from an empty one by itself; it is not used for all since it has no
// limit, so that one large value would take down the connection.
func (r *runner) readEmpty(ctx context.Context, keys []string, vs []*value, unsure []int, limit int64) error {
	if len(unsure) == 0 {
		return nil
	}
	pipe := r.client.Pipeline()
	got := make([]*redis.StringCmd, len(unsure))
	for n, i := range unsure {
		got[n] = pipe.Get(ctx, keys[i])
	}
	if err := r.exec(ctx, pipe, limit); err != nil {
		return err
	}
	for n, i := range unsure {
		switch err := got[n].Err(); {
		case errors.Is(err, redis.Nil):
			vs[i] = nil
		case err != nil:
			return fmt.Errorf("reading the key %s: %w", quoteKey(keys[i]), explain(err))
		default:
			vs[i].text = got[n].Val()
		}
	}
	return nil
}

// kindRE is the name of a type, as errors show it.
var kindRE = regexp.MustCompile(`^[A-Za-z0-9_-]{1,40}`)

// numberRE is a number as JSON writes it, and nothing else.
var numberRE = regexp.MustCompile(`^-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?$`)

var (
	errNotJSON = errors.New("is not valid JSON: set valueFormat to text or base64")
	errNotText = errors.New("is not UTF-8 text: set valueFormat: base64")
)

// checkText tells why format cannot write s.
func checkText(s, format string) error {
	switch {
	case format == formatBase64:
		return nil
	case !utf8.ValidString(s):
		return errNotText
	case format == formatJSON && !json.Valid([]byte(s)):
		return errNotJSON
	}
	return nil
}

// check tells why a row cannot hold v; the error goes on after the value's
// name. It comes before write, so that no part of such a row is written.
func (v *value) check(format string) error {
	if v.kind == "string" {
		return checkText(v.text, format)
	}
	if format == formatJSON {
		format = formatText
	}
	for i, p := range v.parts {
		if v.kind == "hash" && i%2 == 0 {
			if !utf8.ValidString(p) {
				return errors.New("has a field whose name is not UTF-8 text, which a row cannot hold")
			}
			continue
		}
		if checkText(p, format) != nil {
			return errNotText
		}
	}
	return nil
}

// write writes v, which check has passed, as JSON. w keeps its first error.
func (v *value) write(w *bufio.Writer, format string) error {
	if v.kind == "string" {
		return putText(w, v.text, format)
	}
	if format == formatJSON {
		format = formatText
	}
	step, open, end := 1, byte('['), byte(']')
	switch v.kind {
	case "hash":
		step, open, end = 2, '{', '}'
	case "zset":
		step = 2
	}
	w.WriteByte(open)
	for i := 0; i < len(v.parts); i += step {
		if i > 0 {
			w.WriteByte(',')
		}
		switch v.kind {
		case "hash":
			putString(w, v.parts[i])
			w.WriteByte(':')
			putText(w, v.parts[i+1], format)
		case "zset":
			w.WriteString(`{"member":`)
			putText(w, v.parts[i], format)
			w.WriteString(`,"score":`)
			if s := v.parts[i+1]; numberRE.MatchString(s) {
				w.WriteString(s)
			} else {
				putString(w, s) // inf and -inf are no JSON numbers
			}
			w.WriteByte('}')
		default:
			putText(w, v.parts[i], format)
		}
	}
	return w.WriteByte(end)
}

// putText writes s, which checkText has passed, as format has it.
func putText(w *bufio.Writer, s, format string) error {
	switch format {
	case formatBase64:
		w.WriteByte('"')
		enc := base64.NewEncoder(base64.StdEncoding, w)
		for piece := range pieces(s, false) {
			if _, err := enc.Write([]byte(piece)); err != nil {
				return err
			}
		}
		if err := enc.Close(); err != nil {
			return err
		}
		return w.WriteByte('"')
	case formatJSON:
		// On one line, whatever the value had.
		var b bytes.Buffer
		b.Grow(len(s))
		if err := json.Compact(&b, []byte(s)); err != nil {
			return err
		}
		_, err := w.Write(b.Bytes())
		return err
	}
	return putString(w, s)
}

// putString writes s as a JSON string, in pieces: JSON can write a byte as
// six, and encoding/json makes the whole in memory.
func putString(w *bufio.Writer, s string) error {
	w.WriteByte('"')
	for piece := range pieces(s, true) {
		b, err := rill.Marshal(piece)
		if err != nil {
			return err
		}
		w.Write(b[1 : len(b)-1])
	}
	return w.WriteByte('"')
}

// pieces are the parts of s, of 32 KiB each; with text a character stays
// whole.
func pieces(s string, text bool) func(yield func(string) bool) {
	return func(yield func(string) bool) {
		for len(s) > 0 {
			n := min(len(s), 32<<10)
			for text && n < len(s) && n > 1 && !utf8.RuneStart(s[n]) {
				n--
			}
			if !yield(s[:n]) {
				return
			}
			s = s[n:]
		}
	}
}
