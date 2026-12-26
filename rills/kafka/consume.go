package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"maps"
	"math/rand/v2"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const (
	// envWorkID names what every attempt of this node in this Run does
	// alike. The engine leaves it out where an attempt may have other input.
	envWorkID = "RUNNEL_WORK_ID"
	// maxEmpty is how many empty answers in a row say that a partition has
	// no more messages below its end.
	maxEmpty = 5
	maxPause = 2 * time.Second
	// maxWork keeps a note well under the 4096 bytes a broker takes.
	maxWork = 1024
	// commitGrace is how long a commit that has begun goes on after the node
	// was stopped, or timeoutMs was over.
	commitGrace = 5 * time.Second
)

var workRE = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

// note is the metadata of a committed offset. The output of a node counts
// only once the node has succeeded: when its pod is lost after the commit,
// the rows are thrown away and the node is started again. The next attempt,
// which has the same Work, then reads again what this one did, from From on.
type note struct {
	Work string `json:"runnelWork"`
	From int64  `json:"from"`
}

// part is a partition and the messages to read of it: pos up to end.
type part struct {
	id     int32
	leader int32
	from   int64 // where this work began
	pos    int64 // the next message to read
	end    int64
	before int64 // the group's offset; -1: none
	empty  int   // answers in a row without anything
	quota  int64 // with maxMessages: how many more it may give in this lap
	served int   // the round that last moved it
}

// consumer reads the topic. It asks for messages itself and one answer at a
// time, not through the client's own consumer: that one does not tell how
// far it is where a transaction was aborted or the topic compacted, and so
// not when a partition is at its end.
type consumer struct {
	*runner
	w     *bufio.Writer
	parts []*part // by id
	work  string  // "" when a repeat cannot be recognised
	rows  int64
	// last is when the brokers last brought the work further.
	last   time.Time
	rounds int
	unpack *unpacker
}

func (r *runner) consume(ctx context.Context, stdout io.Writer) error {
	c := &consumer{runner: r, w: bufio.NewWriterSize(&output{ctx: ctx, w: stdout}, 64<<10)}
	if id := os.Getenv(envWorkID); len(id) <= maxWork && workRE.MatchString(id) {
		c.work = id
	}
	var err error
	if c.unpack, err = newUnpacker(maxUnpacked); err != nil {
		return err
	}
	defer c.unpack.zstd.Close()
	if err := c.plan(ctx); err != nil {
		return err
	}
	c.sofar = ": no offset was committed"
	why, err := c.read(ctx)
	if err != nil {
		return err
	}
	if err := c.w.Flush(); err != nil {
		return c.writing(ctx, err)
	}
	if ctx.Err() != nil {
		return context.Cause(ctx) // before the commit: the rows do not count
	}
	c.sofar = " while it committed the offsets"
	if err := c.commit(ctx); err != nil {
		return err
	}
	c.log("read %d messages of %s for the group %q, %s; offsets committed", c.rows, c.cfg.Topic, c.cfg.Group, why)
	return nil
}

func (c *consumer) writing(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return fmt.Errorf("writing: %w", err)
}

// plan finds out what there is to read. Whatever is produced after it is
// for the next run.
func (c *consumer) plan(ctx context.Context) error {
	topic, group := c.cfg.Topic, c.cfg.Group
	// A group that others use would refuse the commit after all was read.
	// The commit has the last word, so that not every error counts here.
	err := c.ask(ctx, "looking up the group", func(ctx context.Context) error {
		gs, err := c.admin.DescribeGroups(ctx, group)
		if err == nil {
			err = gs[group].Err
		}
		if err == nil && len(gs[group].Members) > 0 {
			return fmt.Errorf("the group %q has %d members: %s", group, len(gs[group].Members), busyGroup)
		}
		if ctx.Err() != nil || passes(err) || errors.Is(err, kerr.GroupAuthorizationFailed) {
			return err
		}
		return nil
	})
	if err != nil {
		return err
	}
	var starts, stable, ends kadm.ListedOffsets
	var committed kadm.OffsetResponses
	err = c.ask(ctx, "reading the offsets", func(ctx context.Context) (err error) {
		if committed, err = c.admin.FetchOffsets(ctx, group); err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
			return err
		}
		if starts, err = c.admin.ListStartOffsets(ctx, topic); err == nil {
			err = starts.Error()
		}
		if err != nil {
			return err
		}
		// Up to the last stable offset: what comes after it is of
		// transactions that may still be aborted.
		if stable, err = c.admin.ListCommittedOffsets(ctx, topic); err == nil {
			err = stable.Error()
		}
		if err != nil {
			return err
		}
		if ends, err = c.admin.ListEndOffsets(ctx, topic); err == nil {
			err = ends.Error()
		}
		return err
	})
	if err != nil {
		return err
	}
	for _, id := range slices.Sorted(maps.Keys(c.topic.Partitions)) {
		start, ok1 := starts.Lookup(topic, id)
		end, ok2 := stable.Lookup(topic, id)
		high, ok3 := ends.Lookup(topic, id)
		if !ok1 || !ok2 || !ok3 {
			return fmt.Errorf("reading the offsets: the brokers gave none for partition %d of %s", id, topic)
		}
		p := &part{id: id, leader: c.topic.Partitions[id].Leader, end: end.Offset, before: -1}
		at, ok := committed.Lookup(topic, id)
		if ok && at.Err != nil {
			return fmt.Errorf("reading the group's offset of partition %d: %w", id, explain(at.Err))
		}
		known := ok && at.At >= 0
		if known {
			p.pos, p.before = at.At, at.At
			var n note
			if c.work != "" && json.Unmarshal([]byte(at.Metadata), &n) == nil && n.Work == c.work && n.From >= 0 && n.From <= at.At {
				c.log("partition %d: an earlier attempt of this node committed the offsets %d to %d, and its output does not count: reading them again", id, n.From, at.At)
				p.pos, p.end = n.From, min(at.At, end.Offset)
				if at.At > end.Offset {
					c.log("WARNING: partition %d: the topic now ends at %d, so what that attempt read after it is gone", id, end.Offset)
				}
			}
			if p.pos > high.Offset {
				c.log("WARNING: partition %d: the group's offset %d is after the last message, %d: was the topic made anew? Starting at the %s one", id, p.pos, high.Offset, c.cfg.StartFrom)
				known, p.end = false, end.Offset
			}
		}
		if !known {
			p.pos = start.Offset
			if c.cfg.StartFrom == fromLatest {
				p.pos = p.end
			}
		}
		if p.pos < start.Offset {
			c.log("WARNING: partition %d: the messages from offset %d to %d were deleted from the topic before the group read them", id, p.pos, start.Offset)
			p.pos = start.Offset
		}
		p.end = max(p.end, p.pos)
		p.from = p.pos
		c.parts = append(c.parts, p)
	}
	return nil
}

// errEnough ends the reading: maxMessages is reached.
var errEnough = errors.New("maxMessages reached")

// read writes a row per message. Its result says why it stopped.
func (c *consumer) read(ctx context.Context) (why string, err error) {
	// rctx ends when maxWaitMs is over too.
	rctx := ctx
	if c.cfg.MaxWaitMs > 0 {
		var cancel context.CancelFunc
		rctx, cancel = context.WithTimeout(ctx, time.Duration(c.cfg.MaxWaitMs)*time.Millisecond)
		defer cancel()
	}
	open := slices.Clone(c.parts)
	// No partition is always the first, or the last when time or
	// maxMessages run out. The attempts of one work have one order.
	seed := rand.Uint64()
	if c.work != "" {
		h := fnv.New64a()
		_, _ = io.WriteString(h, c.work)
		seed = h.Sum64()
	}
	rand.New(rand.NewPCG(seed, 0)).Shuffle(len(open), func(i, j int) { open[i], open[j] = open[j], open[i] })
	c.last = time.Now()
	wait := 100 * time.Millisecond
	var trouble error
	for {
		open = slices.DeleteFunc(open, func(p *part) bool {
			if p.pos < p.end && p.empty >= maxEmpty {
				// Not moved on to the end: nothing is passed over, should
				// the broker be wrong.
				c.log("partition %d: the broker has no message from offset %d on, though its end is %d", p.id, p.pos, p.end)
				return true
			}
			return p.pos >= p.end
		})
		if len(open) == 0 {
			return "up to the end the topic had at the start", nil
		}
		c.share(open)
		moved, failed, err := c.round(rctx, open)
		switch {
		case errors.Is(err, errEnough):
			return "up to maxMessages", nil
		case ctx.Err() != nil:
			return "", context.Cause(ctx)
		case rctx.Err() != nil:
			return "until maxWaitMs was over", nil
		case err != nil:
			return "", err
		}
		if moved {
			wait = 100 * time.Millisecond
		}
		// Those that wait longest come first: an answer has a limit.
		slices.SortStableFunc(open, func(a, b *part) int { return a.served - b.served })
		if failed != nil {
			trouble = failed
		}
		if time.Since(c.last) >= c.stall {
			if trouble == nil {
				trouble = errors.New("the brokers send none")
			}
			return "", fmt.Errorf("no message of %s could be read for %v: %w; no offset was committed", c.cfg.Topic, c.stall, trouble)
		}
		if failed != nil {
			// A broker is gone or no longer the leader: look again.
			pause(rctx, wait)
			wait = min(2*wait, maxPause)
			sctx, cancel := context.WithDeadline(rctx, c.last.Add(c.stall))
			err := c.leaders(sctx, open)
			cancel()
			if err != nil && sctx.Err() == nil {
				trouble = err
			}
		}
	}
}

// share gives each partition the same part of maxMessages, once all have used
// up what they had: a full partition must not keep the others from being
// read, in this run and all that follow.
func (c *consumer) share(open []*part) {
	if c.cfg.MaxMessages == 0 || slices.ContainsFunc(open, func(p *part) bool { return p.quota > 0 }) {
		return
	}
	for _, p := range open {
		p.quota = max(1, (c.cfg.MaxMessages-c.rows)/int64(len(open)))
	}
}

// leaders finds the partitions' leaders again.
func (c *consumer) leaders(ctx context.Context, open []*part) error {
	var t kadm.TopicDetail
	err := c.ask(ctx, "looking up the leaders", func(ctx context.Context) error {
		topics, err := c.admin.ListTopics(ctx, c.cfg.Topic)
		if err != nil {
			return err
		}
		t = topics[c.cfg.Topic]
		return t.Err
	})
	if err != nil {
		return err
	}
	if t.ID != c.topic.ID {
		return errors.New("the topic was made anew while it was read")
	}
	for _, p := range open {
		if d, ok := t.Partitions[p.id]; ok {
			p.leader = d.Leader
		}
	}
	return nil
}

// round asks each leader once for the messages of its partitions. moved:
// some partition is further than before; failed: an error that may pass.
func (c *consumer) round(ctx context.Context, open []*part) (moved bool, failed, err error) {
	c.rounds++
	byLeader := map[int32][]*part{}
	var leaders []int32 // in the order of open
	for _, p := range open {
		if c.cfg.MaxMessages > 0 && p.quota == 0 {
			continue
		}
		if byLeader[p.leader] == nil {
			leaders = append(leaders, p.leader)
		}
		byLeader[p.leader] = append(byLeader[p.leader], p)
	}
	for _, leader := range leaders {
		// The request may take its time: pass on what is there. A reader
		// that is slow to take it is no fault of the brokers.
		begin := time.Now()
		if err := c.w.Flush(); err != nil {
			return moved, nil, c.writing(ctx, err)
		}
		c.last = c.last.Add(time.Since(begin))
		if leader < 0 {
			failed = explain(kerr.LeaderNotAvailable)
			continue
		}
		resp, err := c.fetch(ctx, leader, byLeader[leader])
		if err != nil {
			var ke *kerr.Error
			if ctx.Err() != nil || errors.As(err, &ke) && !ke.Retriable {
				return moved, nil, fmt.Errorf("reading %s: %w", c.cfg.Topic, explain(err))
			}
			failed = explain(err)
			continue
		}
		m, f, err := c.take(ctx, byLeader[leader], resp)
		if m {
			moved, c.last = true, time.Now()
		}
		if err != nil {
			return moved, nil, err
		}
		if f != nil {
			failed = f
		}
	}
	return moved, failed, nil
}

func (c *consumer) fetch(ctx context.Context, leader int32, parts []*part) (*kmsg.FetchResponse, error) {
	req := kmsg.NewPtrFetchRequest()
	req.MaxWaitMillis = int32(fetchWait / time.Millisecond)
	req.MinBytes = 1
	req.MaxBytes = fetchBytes
	req.IsolationLevel = 1 // read committed
	t := kmsg.NewFetchRequestTopic()
	t.Topic, t.TopicID = c.cfg.Topic, c.topic.ID
	for _, p := range parts {
		rp := kmsg.NewFetchRequestTopicPartition()
		rp.Partition, rp.FetchOffset, rp.PartitionMaxBytes = p.id, p.pos, fetchPartitionBytes
		t.Partitions = append(t.Partitions, rp)
	}
	req.Topics = append(req.Topics, t)
	var kresp kmsg.Response
	fctx, cancel := context.WithDeadline(ctx, c.last.Add(c.stall))
	defer cancel()
	err := within(fctx, func(ctx context.Context) (err error) {
		kresp, err = c.client.Broker(int(leader)).Request(ctx, req)
		return err
	})
	if err != nil {
		return nil, err
	}
	resp := kresp.(*kmsg.FetchResponse)
	return resp, kerr.ErrorForCode(resp.ErrorCode)
}

// take writes the messages of an answer.
func (c *consumer) take(ctx context.Context, parts []*part, resp *kmsg.FetchResponse) (moved bool, failed, err error) {
	bytes := 0
	for _, t := range resp.Topics { // there is one
		for i := range t.Partitions {
			bytes += len(t.Partitions[i].RecordBatches)
		}
	}
	for _, t := range resp.Topics {
		for i := range t.Partitions {
			rp := &t.Partitions[i]
			at := slices.IndexFunc(parts, func(p *part) bool { return p.id == rp.Partition })
			if at < 0 {
				continue
			}
			p := parts[at]
			if ke := kerr.TypedErrorForCode(rp.ErrorCode); ke != nil {
				switch {
				case ke == kerr.OffsetOutOfRange:
					return moved, nil, fmt.Errorf("partition %d of %s has no offset %d any more: its messages were deleted while the topic was read; no offset was committed", p.id, c.cfg.Topic, p.pos)
				case !ke.Retriable:
					return moved, nil, fmt.Errorf("reading partition %d of %s: %w", p.id, c.cfg.Topic, explain(ke))
				}
				failed = explain(ke)
				continue
			}
			before := p.pos
			if err := c.records(ctx, p, rp); err != nil {
				return moved, nil, err
			}
			switch {
			case p.pos > before:
				moved, p.empty, p.served = true, 0, c.rounds
			case bytes == 0 && resp.ThrottleMillis == 0 && rp.HighWatermark >= p.end && rp.LastStableOffset >= p.end:
				// Nothing for any partition, and not for want of room, of
				// quota or of a replica that is up to date.
				p.empty++
				moved = true
			}
		}
	}
	return moved, failed, nil
}

// records writes the messages of a partition below its end, batch by batch.
func (c *consumer) records(ctx context.Context, p *part, rp *kmsg.FetchResponseTopicPartition) error {
	left := newBatches(rp)
	for p.pos < p.end {
		one, first := left.next()
		if one == nil {
			return nil
		}
		at := max(p.pos, first)
		unreadable := func(err error) error {
			return fmt.Errorf("topic %s, partition %d: the batch of messages at offset %d cannot be read: %w; no offset was committed", c.cfg.Topic, p.id, at, err)
		}
		if err := c.unpack.begin(one.RecordBatches); err != nil {
			return unreadable(err)
		}
		fp, next := kgo.ProcessFetchPartition(kgo.ProcessFetchPartitionOpts{
			Offset: p.pos, IsolationLevel: kgo.ReadCommitted(), Topic: c.cfg.Topic, Partition: p.id,
		}, one, c.unpack, nil)
		if err := c.unpack.refused; err != nil {
			return unreadable(err)
		}
		for _, rec := range fp.Records {
			if rec.Offset >= p.end {
				break
			}
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}
			row, err := c.cfg.row(rec)
			if err != nil {
				return fmt.Errorf("topic %s, partition %d, offset %d: %w; no offset was committed", c.cfg.Topic, p.id, rec.Offset, err)
			}
			if err := row.write(c.w); err != nil {
				return c.writing(ctx, err)
			}
			p.pos = rec.Offset + 1
			c.rows++
			if c.rows == c.cfg.MaxMessages {
				return errEnough
			}
			if c.cfg.MaxMessages > 0 {
				if p.quota--; p.quota == 0 {
					return nil // the rest is asked for again
				}
			}
		}
		if fp.Err != nil {
			return unreadable(explain(fp.Err))
		}
		// Past offsets without a message: ends of transactions, aborted
		// ones, and those compaction removed.
		p.pos = max(p.pos, min(next, p.end))
	}
	return nil
}

// commit writes the group's offsets, of every partition: the note is for a
// next attempt, and a group whose offsets are not renewed is forgotten.
//
// Once begun it is brought to its end, also when the node is stopped: half
// way nobody knows whether the offsets have moved.
func (c *consumer) commit(ctx context.Context) error {
	offsets := kadm.Offsets{}
	for _, p := range c.parts {
		o := kadm.Offset{Topic: c.cfg.Topic, TopicID: c.topic.ID, Partition: p.id, At: p.pos, LeaderEpoch: -1}
		if c.work != "" {
			b, err := json.Marshal(note{Work: c.work, From: p.from})
			if err != nil {
				return err
			}
			o.Metadata = string(b)
		}
		offsets.Add(o)
	}
	cctx, cancel := outlive(ctx, commitGrace)
	defer cancel()
	// tries tells of each try whether the brokers refused every offset.
	tries, begun := make(chan bool, 1000), atomic.Int64{}
	err := c.ask(cctx, "committing the offsets, after all rows were written", func(ctx context.Context) error {
		begun.Add(1)
		rs, err := c.admin.CommitOffsets(ctx, c.cfg.Group, offsets)
		refused := err == nil
		if err == nil {
			err = rs.Error()
			rs.Each(func(o kadm.OffsetResponse) {
				refused = refused && o.Err != nil && !errors.Is(o.Err, kerr.RequestTimedOut)
			})
		}
		select {
		case tries <- refused:
		default:
		}
		return err
	})
	if err == nil {
		return nil
	}
	clear := cctx.Err() == nil && int64(len(tries)) == begun.Load()
	for range len(tries) {
		clear = <-tries && clear
	}
	if clear {
		return fmt.Errorf("%w; no offset was committed", err)
	}
	c.unclear()
	return fmt.Errorf("%w; the offsets may have moved", err)
}

// unclear logs what the group's offsets were, for whoever has to move them
// back.
func (c *consumer) unclear() {
	var was []string
	for _, p := range c.parts {
		switch {
		case p.before == p.pos:
		case p.before < 0:
			was = append(was, fmt.Sprintf("%d:none", p.id))
		default:
			was = append(was, fmt.Sprintf("%d:%d", p.id, p.before))
		}
	}
	for some := range slices.Chunk(was, 50) {
		c.log("WARNING: it is not known whether the offsets of the group %q were committed: they may have moved. Before, they were (partition:offset) %s", c.cfg.Group, strings.Join(some, " "))
	}
}

// outlive is a context that ends d after ctx does.
func outlive(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	out, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(ctx, func() {
		pause(out, d)
		cancel()
	})
	return out, func() { stop(); cancel() }
}
