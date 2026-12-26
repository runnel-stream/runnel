package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/redis/go-redis/v9"
)

// write is the modes that write to the server for each input row. A batch's
// rows are passed on after the server has taken all of it.
func (r *runner) write(ctx context.Context, stdin io.Reader, stdout io.Writer) error {
	cfg := r.cfg
	w := bufio.NewWriterSize(&output{ctx, stdout}, 64<<10)
	var batch []*entry
	held, done := 0, 0
	effect := int64(0) // what the server counted: kept, removed or reached
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		n, err := r.send(ctx, batch)
		effect += n
		if err != nil {
			return err
		}
		for _, e := range batch {
			w.Write(e.row)
			w.WriteByte('\n')
		}
		done += len(batch)
		r.sofar = fmt.Sprintf("; %d rows were done before", done)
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
	switch {
	case cfg.Mode == modeSet && cfg.OnlyIfAbsent:
		r.log("set %d keys; %d were there already and stay as they are", int64(done)-effect, effect)
	case cfg.Mode == modeSet:
		r.log("set %d keys", done)
	case cfg.Mode == modeDelete:
		r.log("deleted %d keys for %d rows", effect, done)
	case cfg.Mode == modePublish:
		r.log("published %d messages, received %d times", done, effect)
	default:
		r.log("pushed %d items", done)
	}
	return nil
}

// send does what the rows of batch say, in one round trip, and returns what
// the server counted.
func (r *runner) send(ctx context.Context, batch []*entry) (int64, error) {
	cfg := r.cfg
	if cfg.HashFields && cfg.TTLSeconds > 0 {
		return 0, r.sendHashes(ctx, batch)
	}
	pipe := r.client.Pipeline()
	type sent struct {
		cmd  redis.Cmder
		line int // 0: for the whole batch
	}
	var cmds []sent
	lists := map[string]bool{}
	for _, e := range batch {
		add := func(cmd redis.Cmder) { cmds = append(cmds, sent{cmd, e.line}) }
		switch cfg.Mode {
		case modeSet:
			switch {
			case cfg.HashFields:
				add(pipe.HSet(ctx, e.key, e.hash...))
			case cfg.OnlyIfAbsent:
				add(pipe.SetArgs(ctx, e.key, e.data, redis.SetArgs{Mode: "NX", TTL: cfg.ttl()}))
			default:
				add(pipe.Set(ctx, e.key, e.data, cfg.ttl()))
			}
		case modeDelete:
			add(pipe.Unlink(ctx, e.key))
		case modePublish:
			add(pipe.Publish(ctx, e.key, e.data))
		case modePush:
			if cfg.Side == sideLeft {
				add(pipe.LPush(ctx, e.key, e.data))
			} else {
				add(pipe.RPush(ctx, e.key, e.data))
			}
			lists[e.key] = true
		}
	}
	if cfg.MaxLength > 0 {
		for key := range lists {
			if cfg.Side == sideLeft {
				cmds = append(cmds, sent{pipe.LTrim(ctx, key, 0, cfg.MaxLength-1), 0})
			} else {
				cmds = append(cmds, sent{pipe.LTrim(ctx, key, -cfg.MaxLength, -1), 0})
			}
		}
	}
	if err := r.exec(ctx, pipe, answerBytes); err != nil {
		return 0, unsure(batch, err)
	}
	var effect int64
	for _, c := range cmds {
		err := c.cmd.Err()
		switch {
		case errors.Is(err, redis.Nil): // SET NX of a key that is there
			effect++
		case err != nil && c.line == 0:
			return effect, fmt.Errorf("cutting a list to %d items (maxLength): %w%s", cfg.MaxLength, explain(err), others(batch))
		case err != nil:
			return effect, fmt.Errorf("line %d: %w%s", c.line, explain(err), others(batch))
		case cfg.Mode == modeDelete || cfg.Mode == modePublish:
			effect += c.cmd.(*redis.IntCmd).Val()
		}
	}
	return effect, nil
}

// unsure is err for a batch of which the server may have done a part.
func unsure(batch []*entry, err error) error {
	return fmt.Errorf("lines %d to %d, of which some may have been done: %w", batch[0].line, batch[len(batch)-1].line, err)
}

// others says what became of the rest of a batch when the server refused one
// of its commands: it does the others.
func others(batch []*entry) string {
	if len(batch) == 1 {
		return ""
	}
	return fmt.Sprintf("; the other rows of lines %d to %d may have been done", batch[0].line, batch[len(batch)-1].line)
}

// hashTries is how often a batch of hashes is tried while other clients
// change them.
const hashTries = 20

// sendHashes writes the rows of batch as hashes that expire, all or none: a
// hash must not be left without its time to live, and a key that holds
// something else must not get one. The server gives up the transaction when a
// key changes after its type was read (WATCH), and then it starts over.
func (r *runner) sendHashes(ctx context.Context, batch []*entry) error {
	conn := r.client.Conn() // WATCH is for one connection
	for try := 0; try < hashTries; try++ {
		if try > 0 && !pause(ctx, time.Duration(try)*5*time.Millisecond) {
			return context.Cause(ctx)
		}
		pipe := conn.Pipeline()
		watch := []any{"watch"}
		for _, e := range batch {
			watch = append(watch, e.key)
		}
		watched := pipe.Do(ctx, watch...)
		types := make([]*redis.StatusCmd, len(batch))
		for i, e := range batch {
			types[i] = pipe.Type(ctx, e.key)
		}
		if err := r.exec(ctx, pipe, answerBytes); err != nil {
			return fmt.Errorf("lines %d to %d, none of which was done: %w", batch[0].line, batch[len(batch)-1].line, err)
		}
		if watched.Err() != nil {
			return fmt.Errorf("watching keys: %w", explain(watched.Err()))
		}
		for i, e := range batch {
			if err := types[i].Err(); err != nil {
				return fmt.Errorf("line %d: %w", e.line, explain(err))
			}
			if kind := types[i].Val(); kind != "hash" && kind != "none" {
				return fmt.Errorf("line %d: WRONGTYPE: the key %s holds a value of another type than a hash; no row of lines %d to %d was done",
					e.line, quoteKey(e.key), batch[0].line, batch[len(batch)-1].line)
			}
		}
		pipe = conn.TxPipeline()
		var cmds []redis.Cmder // two for each row
		for _, e := range batch {
			cmds = append(cmds, pipe.HSet(ctx, e.key, e.hash...), pipe.Expire(ctx, e.key, r.cfg.ttl()))
		}
		if err := r.exec(ctx, pipe, answerBytes); err != nil {
			return unsure(batch, err)
		}
		if errors.Is(cmds[0].Err(), redis.TxFailedErr) {
			continue
		}
		var aborted error
		for i, c := range cmds {
			switch err := c.Err(); {
			case code(err) == "EXECABORT":
				aborted = err // another command has the reason
			case err != nil:
				return fmt.Errorf("line %d: %w%s", batch[i/2].line, explain(err), others(batch))
			}
		}
		if aborted != nil {
			return explain(aborted)
		}
		_ = conn.Close() // gives the connection back
		return nil
	}
	return fmt.Errorf("lines %d to %d: other clients changed their keys each of the %d times the rows were to be written", batch[0].line, batch[len(batch)-1].line, hashTries)
}
