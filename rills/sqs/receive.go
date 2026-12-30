package main

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"

	"runnel.stream/runnel/rills/internal/rill"
)

const (
	batchMax = 10 // SQS's, for messages of one request
	// pollSeconds is how long a request waits for a message to come. Any
	// wait makes SQS ask all its servers, so an empty answer says more.
	pollSeconds = 5
	// handTime is how long messages stay hidden after the last moment they
	// are read at, for the last rows to be written and all to be deleted.
	handTime = 10 * time.Minute
	// Showing the messages again after a failure may take so long, and so
	// long when the node was stopped.
	showTime     = 30 * time.Second
	showTimeStop = 5 * time.Second
)

// held is the messages that were received and that the queue still has,
// hidden, by their receipt handles.
type held []string

// receive writes a row per message and deletes the messages. ctx ends with
// timeoutMs too, stopped only when the node is stopped.
//
// Messages are received with a visibility timeout that lasts until all can
// be deleted at the end, whatever the queue's own is: extending tens of
// thousands of them again and again would take longer than reading them.
func (r *runner) receive(ctx, stopped context.Context, stdout io.Writer) error {
	w := bufio.NewWriterSize(&output{ctx: ctx, w: stdout}, 64<<10)
	var left held
	rows, why, err := r.read(ctx, w, &left)
	if err == nil {
		if err = w.Flush(); err != nil {
			err = writing(ctx, err)
		}
	}
	if err == nil && ctx.Err() != nil {
		err = context.Cause(ctx) // before the deletion: the rows do not count
	}
	if err == nil && r.cfg.Delete == deleteEnd {
		// timeoutMs does not end this: failing now would lose the rows of
		// the messages that are gone already.
		err = r.remove(stopped, &left)
	}
	if err != nil || r.cfg.Delete == deleteNever {
		r.show(stopped, left)
	}
	if err != nil {
		text := "; no message was deleted"
		if r.deleted > 0 {
			text = fmt.Sprintf("; %d messages were deleted before, and their rows are lost if this node's output is not used", r.deleted)
		}
		if stopped.Err() != nil {
			r.log("stopped%s", text)
		}
		return &sofar{err, text}
	}
	r.log("read %d messages of %s, %s; deleted %d", rows, r.cfg.at.name, why, r.deleted)
	return nil
}

func writing(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return fmt.Errorf("writing: %w", err)
}

// read writes a row per message. why says why it stopped.
func (r *runner) read(ctx context.Context, w *bufio.Writer, left *held) (rows int64, why string, err error) {
	c := r.cfg
	end := time.Now().Add(time.Duration(c.MaxSeconds) * time.Second)
	for empty := int64(0); empty < c.EmptyPolls; {
		if rows == c.MaxMessages {
			return rows, "up to maxMessages", nil
		}
		// The request may take its time: pass on what is there.
		if err := w.Flush(); err != nil {
			return rows, "", writing(ctx, err)
		}
		rest := time.Until(end)
		if rest <= 0 {
			return rows, "until maxSeconds were over", nil
		}
		out, err := r.client.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
			QueueUrl:                    &r.queue,
			MaxNumberOfMessages:         int32(min(batchMax, c.MaxMessages-rows)),
			WaitTimeSeconds:             int32(min(pollSeconds, max(1, rest/time.Second))),
			VisibilityTimeout:           int32((rest + handTime) / time.Second),
			MessageAttributeNames:       []string{"All"},
			MessageSystemAttributeNames: []types.MessageSystemAttributeName{types.MessageSystemAttributeNameAll},
		})
		if err != nil {
			if ctx.Err() != nil {
				return rows, "", context.Cause(ctx)
			}
			return rows, "", fmt.Errorf("receiving from %s: %s", c.at.name, explain(err))
		}
		if len(out.Messages) == 0 {
			empty++
			continue
		}
		empty = 0
		for i := range out.Messages {
			*left = append(*left, aws.ToString(out.Messages[i].ReceiptHandle))
		}
		for i := range out.Messages {
			m := &out.Messages[i]
			b, err := c.row(m)
			if err != nil {
				return rows, "", fmt.Errorf("message %s of %s: %w", aws.ToString(m.MessageId), c.at.name, err)
			}
			if _, err := w.Write(b); err != nil {
				return rows, "", writing(ctx, err)
			}
			rows++
		}
		if c.Delete == deleteBatch {
			if err := w.Flush(); err != nil {
				return rows, "", writing(ctx, err)
			}
			if err := r.remove(ctx, left); err != nil {
				return rows, "", err
			}
			*left = (*left)[:0]
		}
	}
	return rows, "until it was empty", nil
}

// remove deletes the messages of left, and takes out of left those that are
// gone, or may be.
//
// It fails only while no message is deleted. After that a failure of the
// node would lose the rows of those that are, so the messages it cannot
// delete are left to come again.
func (r *runner) remove(ctx context.Context, left *held) error {
	var kept int
	var last string
	for len(*left) > 0 {
		n := min(batchMax, len(*left))
		chunk := (*left)[:n]
		no, why, err := r.removeBatch(ctx, chunk)
		if ctx.Err() != nil {
			// Some of the batch may be gone; the rest is still there.
			*left = (*left)[n:]
			return context.Cause(ctx)
		}
		if r.deleted == 0 && no == n && (err == nil || refused(err)) {
			return fmt.Errorf("deleting the messages of %s, after their rows were written: %s", r.cfg.at.name, why)
		}
		*left = (*left)[n:]
		if no > 0 {
			kept, last = kept+no, why
		}
		if err != nil {
			// Many tries failed already: the others would fail the same.
			kept += len(*left)
			*left = nil
		}
	}
	if kept > 0 {
		r.log("WARNING: %d messages of %s that this node has passed on may not be deleted, and then they come again: %s", kept, r.cfg.at.name, last)
	}
	return nil
}

// removeBatch deletes up to batchMax messages. no is how many it did not
// delete, for the reason why; err is that of the whole request.
func (r *runner) removeBatch(ctx context.Context, handles []string) (no int, why string, err error) {
	var entries []types.DeleteMessageBatchRequestEntry
	for i := range handles {
		entries = append(entries, types.DeleteMessageBatchRequestEntry{Id: aws.String(strconv.Itoa(i)), ReceiptHandle: &handles[i]})
	}
	for try := 0; ; try++ {
		out, err := r.client.DeleteMessageBatch(ctx, &sqs.DeleteMessageBatchInput{QueueUrl: &r.queue, Entries: entries})
		if err != nil {
			return no + len(entries), explain(err), err
		}
		r.deleted += len(out.Successful)
		var again []types.DeleteMessageBatchRequestEntry
		for _, f := range out.Failed {
			why = describe(aws.ToString(f.Code), aws.ToString(f.Message))
			at := slices.IndexFunc(entries, func(e types.DeleteMessageBatchRequestEntry) bool { return *e.Id == aws.ToString(f.Id) })
			if f.SenderFault || at < 0 {
				no++
				continue
			}
			again = append(again, entries[at])
		}
		if len(again) == 0 {
			return no, why, nil
		}
		entries = again
		if try == entryTries-1 || !r.pause(ctx, try) {
			return no + len(entries), why, nil
		}
	}
}

// show ends the time the messages of left are hidden, so that the next
// attempt or Run finds them at once. What it cannot do, the time does.
func (r *runner) show(stopped context.Context, left held) {
	if len(left) == 0 {
		return
	}
	d := showTime
	if stopped.Err() != nil {
		d = showTimeStop
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(stopped), d)
	defer cancel()
	n := 0
	for chunk := range slices.Chunk(left, batchMax) {
		var entries []types.ChangeMessageVisibilityBatchRequestEntry
		for i := range chunk {
			entries = append(entries, types.ChangeMessageVisibilityBatchRequestEntry{Id: aws.String(strconv.Itoa(i)), ReceiptHandle: &chunk[i]})
		}
		out, err := r.client.ChangeMessageVisibilityBatch(ctx, &sqs.ChangeMessageVisibilityBatchInput{QueueUrl: &r.queue, Entries: entries})
		if err != nil {
			r.log("%d messages of %s stay hidden for up to %v: %s", len(left)-n, r.cfg.at.name,
				time.Duration(r.cfg.MaxSeconds)*time.Second+handTime, explain(err))
			return
		}
		n += len(out.Successful)
	}
}

// message is the row of a message.
type message struct {
	MessageID       string         `json:"messageId"`
	SentAt          string         `json:"sentAt,omitempty"`
	ReceiveCount    int64          `json:"receiveCount"`
	Body            any            `json:"body"`
	Attributes      map[string]any `json:"attributes"`
	GroupID         string         `json:"groupId,omitempty"`
	DeduplicationID string         `json:"deduplicationId,omitempty"`
	SequenceNumber  string         `json:"sequenceNumber,omitempty"`
}

// notText is a value that is not text.
type notText struct {
	Base64 string `json:"base64"`
}

// row is the row of m, with its line end. Its errors quote nothing of the
// message.
func (c *config) row(m *types.Message) ([]byte, error) {
	system := func(name types.MessageSystemAttributeName) string { return m.Attributes[string(name)] }
	row := message{
		MessageID: aws.ToString(m.MessageId), Body: aws.ToString(m.Body), Attributes: map[string]any{},
		GroupID:         system(types.MessageSystemAttributeNameMessageGroupId),
		DeduplicationID: system(types.MessageSystemAttributeNameMessageDeduplicationId),
		SequenceNumber:  system(types.MessageSystemAttributeNameSequenceNumber),
	}
	if ms, err := strconv.ParseInt(system(types.MessageSystemAttributeNameSentTimestamp), 10, 64); err == nil {
		row.SentAt = time.UnixMilli(ms).UTC().Format(time.RFC3339Nano)
	}
	row.ReceiveCount, _ = strconv.ParseInt(system(types.MessageSystemAttributeNameApproximateReceiveCount), 10, 64)
	if c.Format == formatJSON {
		b := []byte(aws.ToString(m.Body))
		if !json.Valid(b) {
			return nil, errors.New("the body is not valid JSON: set format to text if the queue holds other data")
		}
		row.Body = json.RawMessage(b)
	}
	for name, v := range m.MessageAttributes {
		if v.BinaryValue != nil || strings.HasPrefix(aws.ToString(v.DataType), "Binary") {
			row.Attributes[name] = notText{base64.StdEncoding.EncodeToString(v.BinaryValue)}
			continue
		}
		row.Attributes[name] = aws.ToString(v.StringValue)
	}
	b, err := rill.Marshal(&row)
	if err != nil {
		return nil, errors.New("the row cannot be written as JSON")
	}
	return append(b, '\n'), nil
}
