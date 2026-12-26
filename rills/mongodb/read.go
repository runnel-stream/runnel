package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	mongooptions "go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/topology"
)

// read writes a row per document of modes find and aggregate. It reads the
// input to its end first, so that it sees what the nodes before it wrote.
func (r *runner) read(ctx context.Context, in io.Reader, out io.Writer) (err error) {
	rows := int64(0)
	defer func() {
		switch {
		case err == nil:
			r.log("read %d documents from %s", rows, r.name())
		case ctx.Err() != nil:
			r.log("stopped: %d documents were read from %s", rows, r.name())
		}
	}()
	if _, err := io.Copy(io.Discard, in); err != nil {
		return fmt.Errorf("reading stdin: %w", err)
	}
	var cur *mongo.Cursor
	err = safely(func() (err error) {
		cur, err = r.query(ctx)
		return err
	})
	if err != nil {
		return r.failed(ctx, err)
	}
	defer func() {
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeTime)
		defer cancel()
		_ = safely(func() error { return cur.Close(cctx) })
	}()
	w := bufio.NewWriterSize(out, 64<<10)
	for {
		more := false
		if err := safely(func() error { more = cur.Next(ctx); return nil }); err != nil {
			return err
		}
		if !more {
			break
		}
		if r.cfg.MaxRows > 0 && rows == r.cfg.MaxRows {
			return fmt.Errorf("there are more than %d documents (maxRows)", r.cfg.MaxRows)
		}
		if err := safely(func() error { return writeRow(w, cur.Current) }); err != nil {
			return err
		}
		rows++
	}
	if err := cur.Err(); err != nil {
		return r.failed(ctx, err)
	}
	return w.Flush()
}

func (r *runner) name() string { return r.cfg.Database + "." + r.cfg.Collection }

// failed is an error of the driver, or why ctx ended.
func (r *runner) failed(ctx context.Context, err error) error {
	if ended(ctx, err) {
		return context.Cause(ctx)
	}
	why := explain(err)
	var selection topology.ServerSelectionError
	if errors.As(err, &selection) {
		// Its own text has every server's last error in it, in full.
		why = errors.New("no server can take it: is there a primary?")
		if last := r.last.get(); last != nil {
			why = fmt.Errorf("no server can take it: %w", explain(last))
		}
	}
	return fmt.Errorf("%s on %s: %w", r.cfg.Mode, r.name(), why)
}

func (r *runner) query(ctx context.Context) (*mongo.Cursor, error) {
	c := r.cfg
	if c.Mode == modeAggregate {
		return r.coll.Aggregate(ctx, c.pipeline, mongooptions.Aggregate().SetBatchSize(int32(c.batchSize())))
	}
	opts := mongooptions.Find().SetBatchSize(int32(c.batchSize()))
	if c.projection != nil {
		opts.SetProjection(c.projection)
	}
	if c.sort != nil {
		opts.SetSort(c.sort)
	}
	limit := c.Limit
	if c.MaxRows > 0 && (limit == 0 || limit > c.MaxRows) {
		limit = c.MaxRows + 1 // one more shows that there are too many
	}
	if limit > 0 {
		opts.SetLimit(limit)
	}
	filter := c.filter
	if filter == nil {
		filter, _ = bson.Marshal(bson.D{})
	}
	return r.coll.Find(ctx, filter, opts)
}
