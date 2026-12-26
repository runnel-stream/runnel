package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/redis/go-redis/v9"
)

const (
	// scanCount is how many keys the server looks at for one SCAN; fewer when
	// their names are too long for one answer.
	scanCount = 1000
	// popBytes is what the items of one pop may have together. They are
	// looked at first, so more comes only when another client changes the
	// list in between.
	popBytes = 64 << 20
)

// discard reads stdin to its end, so that the node before this one can
// finish. The modes without input do not wait for it.
func discard(stdin io.Reader) { go func() { _, _ = io.Copy(io.Discard, stdin) }() }

// scan writes a row for each key that matches.
func (r *runner) scan(ctx context.Context, stdin io.Reader, stdout io.Writer) error {
	discard(stdin)
	cfg := r.cfg
	if err := r.refuseCluster(ctx); err != nil {
		return err
	}
	w := bufio.NewWriterSize(&output{ctx, stdout}, 64<<10)
	// SCAN can name a key more than once. Hashes of the keys take less
	// memory than the keys.
	seen := map[[16]byte]struct{}{}
	rows, count, empty := 0, int64(scanCount), 0
	for cursor := uint64(0); ; {
		pipe := r.client.Pipeline()
		var page *redis.ScanCmd
		if cfg.Type == "" {
			page = pipe.Scan(ctx, cursor, cfg.Match, count)
		} else {
			page = pipe.ScanType(ctx, cursor, cfg.Match, count, cfg.Type)
		}
		err := r.exec(ctx, pipe, answerBytes)
		if err == nil && page.Err() != nil {
			err = explain(page.Err())
		}
		if errors.Is(err, errTooLarge) && count > 1 {
			count /= 2
			continue // from the same cursor
		}
		if err != nil {
			return fmt.Errorf("listing keys: %w", err)
		}
		found, next := page.Val()
		var keys []string
		for _, k := range found {
			sum := sha256.Sum256([]byte(k))
			id := [16]byte(sum[:16])
			if _, ok := seen[id]; ok {
				continue
			}
			if !utf8.ValidString(k) {
				return fmt.Errorf("the key %s is not UTF-8 text, which a row cannot hold: use a match that leaves it out", quoteKey(k))
			}
			if len(seen) == cfg.MaxKeys {
				return fmt.Errorf("more than %d keys match (maxKeys): use a narrower match, or raise maxKeys", cfg.MaxKeys)
			}
			seen[id] = struct{}{}
			keys = append(keys, k)
		}
		if empty++; len(keys) > 0 {
			empty = 0
		}
		if empty > r.emptyPages {
			return fmt.Errorf("listing keys: the server gave no new key %d times in a row and did not say that it was done", empty)
		}
		err = r.fetch(ctx, keys, cfg.withValues(), func(i int, v *value) error {
			if v == nil || cfg.Type != "" && v.kind != cfg.Type {
				return nil // it went, or changed, after the scan named it
			}
			if err := v.check(cfg.ValueFormat); cfg.withValues() && err != nil {
				return fmt.Errorf("the value of the key %s %w", quoteKey(keys[i]), err)
			}
			rows++
			w.WriteString(`{"key":`)
			putString(w, keys[i])
			w.WriteString(`,"type":`)
			putString(w, strings.ToValidUTF8(v.kind, "\uFFFD"))
			w.WriteString(`,"ttlMs":`)
			if v.ttl < 0 {
				w.WriteString("null")
			} else {
				w.WriteString(strconv.FormatInt(v.ttl, 10))
			}
			if cfg.withValues() {
				w.WriteString(`,"value":`)
				if err := v.write(w, cfg.ValueFormat); err != nil {
					return err
				}
			}
			_, err := w.WriteString("}\n")
			return err
		})
		if err != nil {
			return err
		}
		if cursor = next; cursor == 0 {
			break
		}
	}
	if err := w.Flush(); err != nil {
		return err
	}
	r.log("read %d keys", rows)
	return nil
}

// refuseCluster fails for a node of a cluster, which would name only its own
// keys. A server that does not say is taken for a single one.
func (r *runner) refuseCluster(ctx context.Context) error {
	pipe := r.client.Pipeline()
	info := pipe.Info(ctx, "cluster")
	if err := r.exec(ctx, pipe, answerBytes); err != nil {
		return err
	}
	if info.Err() == nil && strings.Contains(info.Val(), "cluster_enabled:1") {
		return errors.New(noCluster + ": it would list only the keys of this one node")
	}
	return nil
}

// popped is what an error says of the items already taken.
func popped(n int) string {
	if n == 0 {
		return ""
	}
	return fmt.Sprintf("; %d items were taken from the list before and are no longer in it", n)
}

// more is for a number that comes on top of n.
func more(n int) string {
	if n == 0 {
		return ""
	}
	return " more"
}

// pop takes items from a list and writes a row for each. A batch is written
// before the next is taken. Items are looked at before they are taken, so
// that one which cannot be a row stays in the list.
func (r *runner) pop(ctx context.Context, stdin io.Reader, stdout io.Writer) error {
	discard(stdin)
	cfg := r.cfg
	name := "the list " + quoteKey(cfg.Key)
	// What was taken must be written, so a stop waits for that, for a time.
	late, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	defer context.AfterFunc(ctx, func() {
		if pause(late, r.grace) {
			cancel()
		}
	})()
	w := bufio.NewWriterSize(&output{late, stdout}, 64<<10)
	taken := 0
	for taken < cfg.MaxItems {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		n := min(r.chunk, cfg.MaxItems-taken)
		items, err := r.peek(ctx, n)
		if errors.Is(err, errTooLarge) {
			if r.smaller(n) {
				continue
			}
			return cfg.tooLarge("the next item of " + name + ", which was left there,")
		}
		if err != nil {
			return fmt.Errorf("reading %s: %w", name, err)
		}
		if len(items) == 0 {
			break
		}
		n = 0
		for ; n < len(items); n++ {
			if err = r.checkItem(items[n]); err != nil {
				break
			}
		}
		if n == 0 {
			return fmt.Errorf("the next item of %s, which was left there, %w", name, err)
		}
		r.larger(cfg.answerLimit())

		// This is what the log says if no answer comes.
		r.sofar = popped(taken) + fmt.Sprintf("; up to %d%s items may have been taken from the list and lost", n, more(taken))
		pipe := r.client.Pipeline()
		var got *redis.StringSliceCmd
		if cfg.Side == sideLeft {
			got = pipe.LPopCount(late, cfg.Key, n)
		} else {
			got = pipe.RPopCount(late, cfg.Key, n)
		}
		err = r.exec(late, pipe, popBytes)
		if err != nil {
			return fmt.Errorf("taking items from %s: %w", name, err)
		}
		r.sofar = popped(taken + len(got.Val()))
		if got.Err() != nil && !errors.Is(got.Err(), redis.Nil) {
			return fmt.Errorf("taking items from %s: %w", name, explain(got.Err()))
		}
		if err := r.writeItems(late, w, got.Val(), &taken); err != nil {
			return err
		}
	}
	r.log("took %d items from %s", taken, name)
	r.sofar = ""
	return nil
}

// peek is the next n items, in the order pop takes them.
func (r *runner) peek(ctx context.Context, n int) ([]string, error) {
	from, to := int64(0), int64(n-1)
	if r.cfg.Side == sideRight {
		from, to = int64(-n), -1
	}
	pipe := r.client.Pipeline()
	got := pipe.LRange(ctx, r.cfg.Key, from, to)
	if err := r.exec(ctx, pipe, r.cfg.answerLimit()); err != nil {
		return nil, err
	}
	if got.Err() != nil {
		return nil, explain(got.Err())
	}
	items := got.Val()
	if r.cfg.Side == sideRight {
		for i, j := 0, len(items)-1; i < j; i, j = i+1, j-1 {
			items[i], items[j] = items[j], items[i]
		}
	}
	return items, nil
}

// checkItem tells why an item cannot be a row.
func (r *runner) checkItem(item string) error {
	if len(item) > r.cfg.MaxValueBytes {
		return fmt.Errorf("is larger than %d bytes (maxValueBytes)", r.cfg.MaxValueBytes)
	}
	return checkText(item, r.cfg.ValueFormat)
}

// writeItems writes and flushes a row for each item taken. When another
// client changed the list since it was looked at, one of them may not be a
// row: it goes back to where it was, with those after it.
func (r *runner) writeItems(ctx context.Context, w *bufio.Writer, items []string, taken *int) error {
	good, bad := len(items), error(nil)
	for i, item := range items {
		if bad = r.checkItem(item); bad != nil {
			good = i
			break
		}
	}
	for _, item := range items[:good] {
		w.WriteString(`{"key":`)
		putString(w, r.cfg.Key)
		w.WriteString(`,"value":`)
		if err := putText(w, item, r.cfg.ValueFormat); err != nil {
			return err
		}
		w.WriteString("}\n")
	}
	*taken += good
	if err := w.Flush(); err != nil {
		return fmt.Errorf("writing the rows of items taken: %w", err)
	}
	if bad == nil {
		return nil
	}
	pipe := r.client.Pipeline()
	for i := len(items) - 1; i >= good; i-- {
		if r.cfg.Side == sideLeft {
			pipe.LPush(ctx, r.cfg.Key, items[i])
		} else {
			pipe.RPush(ctx, r.cfg.Key, items[i])
		}
	}
	cmds := pipe.Cmds()
	err := r.exec(ctx, pipe, answerBytes)
	for _, c := range cmds {
		if err == nil && c.Err() != nil {
			err = explain(c.Err())
		}
	}
	if err != nil {
		return fmt.Errorf("an item of the list %s %w; putting back it and the %d after it failed: %v", quoteKey(r.cfg.Key), bad, len(items)-good-1, err)
	}
	r.sofar = popped(*taken)
	return fmt.Errorf("an item of the list %s, which was put back, %w", quoteKey(r.cfg.Key), bad)
}

// get adds the value of a key to each input row.
func (r *runner) get(ctx context.Context, stdin io.Reader, stdout io.Writer) error {
	cfg := r.cfg
	w := bufio.NewWriterSize(&output{ctx, stdout}, 64<<10)
	var batch []*entry
	held, looked, rows, missing := 0, 0, 0, 0
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		keys := make([]string, len(batch))
		for i, e := range batch {
			keys[i] = e.key
		}
		err := r.fetch(ctx, keys, true, func(i int, v *value) error {
			e := batch[i]
			looked++
			if v == nil {
				missing++
				switch cfg.OnMissing {
				case missingDrop:
					return nil
				case missingFail:
					return fmt.Errorf("line %d: there is no key %s (onMissing: fail)", e.line, quoteKey(e.key))
				}
			} else if err := v.check(cfg.ValueFormat); err != nil {
				return fmt.Errorf("line %d: the value of the key %s %w", e.line, quoteKey(e.key), err)
			}
			rows++
			w.Write(e.open)
			putString(w, cfg.Into)
			w.WriteByte(':')
			if v == nil {
				w.WriteString("null")
			} else if err := v.write(w, cfg.ValueFormat); err != nil {
				return err
			}
			_, err := w.WriteString("}\n")
			return err
		})
		if err != nil {
			return err
		}
		clear(batch)
		batch, held = batch[:0], 0
		return w.Flush()
	}
	err := lines(ctx, stdin, flush, func(n int, line []byte) error {
		e, err := cfg.entry(n, line)
		if err != nil {
			return err
		}
		batch = append(batch, e)
		if held += e.size(); len(batch) >= cfg.BatchSize || held >= maxBatchHeld {
			return flush()
		}
		return nil
	})
	if err != nil {
		return err
	}
	r.log("looked up %d keys, of which %d were not there; wrote %d rows", looked, missing, rows)
	return nil
}
