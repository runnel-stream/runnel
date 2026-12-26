package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	mongooptions "go.mongodb.org/mongo-driver/v2/mongo/options"
)

// maxBatchBytes ends a batch before it has batchSize rows, so that large
// rows do not fill the memory. It bounds the rows' text and their BSON, each.
const maxBatchBytes = 16 << 20

// batch is the rows that are sent together.
type batch struct {
	text  []byte // the rows as they came, passed on once they are written
	rows  []row
	bytes int // of the rows' documents and keys
}

type row struct {
	line int
	doc  bson.Raw // insert, upsert
	key  bson.D   // upsert, delete: the filter
	size int      // of doc and key
}

// counts are what the server did.
type counts struct {
	read, inserted, skipped, matched, modified, upserted, deleted int64
}

// text says what mode has done.
func (n *counts) text(mode string) string {
	switch mode {
	case modeInsert:
		return fmt.Sprintf("inserted %d, skipped %d that were there", n.inserted, n.skipped)
	case modeUpsert:
		return fmt.Sprintf("matched %d (changed %d), upserted %d new", n.matched, n.modified, n.upserted)
	}
	return fmt.Sprintf("deleted %d", n.deleted)
}

// write brings the input rows to the collection, batch by batch, and passes
// each batch on after the server has taken it.
func (r *runner) write(ctx context.Context, in io.Reader, out io.Writer) (err error) {
	c := r.cfg
	var b batch
	var n counts
	defer func() {
		switch {
		case err == nil:
			r.log("read %d rows; in %s %s", n.read, r.name(), n.text(c.Mode))
		case ctx.Err() != nil:
			r.log("stopped before the end of the input; in %s at least: %s", r.name(), n.text(c.Mode))
		default:
			r.log("before the failure, in %s at least: %s", r.name(), n.text(c.Mode))
		}
	}()
	send := func() error {
		if len(b.rows) == 0 {
			return nil
		}
		if err := r.send(ctx, b.rows, &n); err != nil {
			return err
		}
		if _, err := out.Write(b.text); err != nil {
			return err
		}
		clear(b.rows) // or the last batch's documents stay in memory
		b.text, b.rows, b.bytes = b.text[:0], b.rows[:0], 0
		return nil
	}
	err = eachLine(in, maxRow, func(line int, text []byte) error {
		one, err := c.row(text)
		if err != nil {
			return fmt.Errorf("line %d: %w", line, err)
		}
		one.line = line
		if len(b.text)+len(text) > maxBatchBytes || b.bytes+one.size > maxBatchBytes {
			if err := send(); err != nil {
				return err
			}
		}
		n.read++
		b.text = append(b.text, text...)
		b.rows = append(b.rows, one)
		b.bytes += one.size
		if len(b.rows) >= c.batchSize() {
			return send()
		}
		return nil
	})
	if err == nil {
		err = send()
	}
	return err
}

// row is what a line of the input asks for. Its errors go on after the
// line's number and quote no value of the row.
func (c *config) row(text []byte) (row, error) {
	doc, err := toBSON(text)
	if err != nil {
		return row{}, fmt.Errorf("the row is %w", err)
	}
	var one row
	if c.Mode != modeInsert {
		for i, steps := range c.keys {
			v, err := pick(doc, steps)
			if err != nil {
				return row{}, fmt.Errorf("the field %s (keyFields) %w", c.KeyFields[i], err)
			}
			v.Value = bytes.Clone(v.Value) // or it would keep the whole row
			one.size += len(v.Value) + len(c.KeyFields[i])
			// $eq, or a row's {"$gt": ""} would be a condition that any
			// document meets.
			one.key = append(one.key, bson.E{Key: c.KeyFields[i], Value: bson.D{{Key: "$eq", Value: v}}})
		}
	}
	if c.Mode == modeDelete {
		return one, nil // the document itself is not kept
	}
	es, err := doc.Elements()
	if err != nil {
		return row{}, errors.New("the row cannot be read")
	}
	for _, e := range es {
		switch key := e.Key(); {
		case strings.HasPrefix(key, "$"):
			return row{}, errors.New("the row has a field whose name begins with $, which means an operator to MongoDB")
		case c.Merge && (key == "" || strings.Contains(key, ".")):
			return row{}, errors.New("the row has a field with an empty name or a dot in it, which merge would take for a path")
		}
	}
	one.doc = doc
	one.size += len(doc)
	return one, nil
}

// pick is the value at a path of fields. A null is refused: MongoDB finds
// with it every document that lacks the field.
func pick(doc bson.Raw, steps []string) (bson.RawValue, error) {
	es, err := doc.Elements()
	if err != nil {
		return bson.RawValue{}, errors.New("cannot be read")
	}
	i := slices.IndexFunc(es, func(e bson.RawElement) bool { return e.Key() == steps[0] })
	if i < 0 {
		return bson.RawValue{}, errors.New("is missing in the row")
	}
	v := es[i].Value()
	if len(steps) > 1 {
		in, ok := v.DocumentOK()
		if !ok {
			return v, errors.New("is missing in the row: a field on its path is not an object")
		}
		return pick(in, steps[1:])
	}
	switch v.Type {
	case bson.TypeNull, bson.TypeUndefined:
		return v, errors.New("is null in the row, which would find every document without it")
	case bson.TypeArray:
		return v, errors.New("is an array in the row, which names no document")
	}
	return v, nil
}

// send writes rows and adds what was done to n, also when it fails.
func (r *runner) send(ctx context.Context, rows []row, n *counts) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if r.cfg.Mode == modeInsert {
		return r.insert(ctx, rows, n)
	}
	models := make([]mongo.WriteModel, len(rows))
	for i, one := range rows {
		switch {
		case r.cfg.Mode == modeDelete:
			models[i] = mongo.NewDeleteOneModel().SetFilter(one.key)
		case r.cfg.Merge:
			models[i] = mongo.NewUpdateOneModel().SetFilter(one.key).SetUpdate(bson.D{{Key: "$set", Value: one.doc}}).SetUpsert(true)
		default:
			models[i] = mongo.NewReplaceOneModel().SetFilter(one.key).SetReplacement(one.doc).SetUpsert(true)
		}
	}
	// In order, so that of two rows with one key the later one stays.
	var res *mongo.BulkWriteResult
	err := safely(func() (err error) {
		res, err = r.coll.BulkWrite(ctx, models, mongooptions.BulkWrite().SetOrdered(true))
		return err
	})
	if res != nil {
		n.matched += res.MatchedCount
		n.modified += res.ModifiedCount
		n.upserted += res.UpsertedCount
		n.deleted += res.DeletedCount
	}
	if err != nil {
		return r.refused(ctx, rows, err)
	}
	return nil
}

func (r *runner) insert(ctx context.Context, rows []row, n *counts) error {
	docs := make([]bson.Raw, len(rows))
	for i, one := range rows {
		docs[i] = one.doc
	}
	err := safely(func() error {
		_, err := r.coll.InsertMany(ctx, docs, mongooptions.InsertMany().SetOrdered(false))
		return err
	})
	var bulk mongo.BulkWriteException
	if err != nil && !errors.As(err, &bulk) {
		return r.refused(ctx, rows, err)
	}
	// The server has gone on after a row it refused.
	n.inserted += int64(max(0, len(rows)-len(bulk.WriteErrors)))
	if err == nil {
		return nil
	}
	if r.cfg.OnDuplicate == duplicateSkip {
		all := len(bulk.WriteErrors)
		bulk.WriteErrors = slices.DeleteFunc(bulk.WriteErrors, func(e mongo.BulkWriteError) bool { return isDuplicate(e.Code) })
		n.skipped += int64(all - len(bulk.WriteErrors))
		if len(bulk.WriteErrors) == 0 && bulk.WriteConcernError == nil {
			return nil
		}
	}
	return r.refused(ctx, rows, bulk)
}

// refused is the error of a batch, with the line of the first row the server
// refused.
func (r *runner) refused(ctx context.Context, rows []row, err error) error {
	var bulk mongo.BulkWriteException
	if ended(ctx, err) || !errors.As(err, &bulk) {
		return r.failed(ctx, err)
	}
	if len(bulk.WriteErrors) == 0 {
		return r.failed(ctx, err)
	}
	first := slices.MinFunc(bulk.WriteErrors, func(a, b mongo.BulkWriteError) int { return a.Index - b.Index })
	text := rowError(first.WriteError)
	if i := first.Index; i >= 0 && i < len(rows) {
		text = fmt.Errorf("line %d: %w", rows[i].line, text)
	}
	if more := len(bulk.WriteErrors) - 1; more > 0 {
		text = fmt.Errorf("%w; so were %d more rows of the batch refused", text, more)
	}
	return text
}
