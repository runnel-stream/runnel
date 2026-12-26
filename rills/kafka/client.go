package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Bounds of what the client holds in memory.
const (
	maxBufferedRecords = 10_000
	maxBufferedBytes   = 32 << 20
	// A broker sends more than these only for one message, or batch of them,
	// that is larger.
	fetchBytes          = 4 << 20
	fetchPartitionBytes = 1 << 20
	// fetchWait is how long a broker may wait for messages. All that are
	// asked for are there, so it hardly ever does.
	fetchWait = 500 * time.Millisecond
	// answerTime is how long a broker may take for an answer, and an answer
	// for its way.
	answerTime = 30 * time.Second
	// configTime is how long the topic's configuration is waited for, which
	// the node can do without.
	configTime = 10 * time.Second
	// batchBytes is the client's own limit of a batch, and of a message.
	batchBytes = 1_000_012
	// minBatchBytes is the least the client takes.
	minBatchBytes = 512
)

// runner is the work of a node.
type runner struct {
	cfg    *config
	log    func(string, ...any)
	stall  time.Duration
	client *kgo.Client
	admin  *kadm.Client
	topic  kadm.TopicDetail
	// batch is the most bytes a batch may have; topicBatch: it is known that
	// the topic takes that.
	batch      atomic.Int32
	topicBatch bool
	// sofar is what a message about timeoutMs adds.
	sofar string
}

// connect logs in to a broker and looks the topic up, within
// connectTimeoutMs.
func (r *runner) connect(ctx context.Context, sec secrets) error {
	cfg := r.cfg
	limit := cfg.connectTimeout()
	r.batch.Store(batchBytes)
	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID("runnel-kafka"),
		// Brokers are tried one after another: none may use up the time of
		// the others.
		kgo.DialTimeout(limit / time.Duration(len(cfg.Brokers))),
		kgo.RequestTimeoutOverhead(answerTime),
		kgo.RetryTimeout(limit),
		kgo.DisableClientMetrics(),
		kgo.MaxBufferedRecords(maxBufferedRecords),
		kgo.MaxBufferedBytes(maxBufferedBytes),
		// The client asks when it first sends to the topic.
		kgo.ProducerBatchMaxBytesFn(func(string) int32 { return r.batch.Load() }),
	}
	if cfg.TLS {
		opts = append(opts, kgo.DialTLSConfig(sec.tlsConfig()))
	}
	if m := sec.mechanism(cfg.SASL); m != nil {
		opts = append(opts, kgo.SASL(m))
	}
	if cfg.Acks == acksLeader {
		// Only acks all can be idempotent.
		opts = append(opts, kgo.RequiredAcks(kgo.LeaderAck()), kgo.DisableIdempotentWrite())
	}
	client, err := kgo.NewClient(opts...)
	if err != nil {
		return fmt.Errorf("Kafka client: %w", err)
	}
	r.client, r.admin = client, kadm.NewClient(client)

	cctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	if err := within(cctx, client.Ping); err != nil {
		r.close()
		if cctx.Err() != nil && ctx.Err() == nil {
			return fmt.Errorf("no broker of %s answered within %v (connectTimeoutMs)", strings.Join(cfg.Brokers, ", "), limit)
		}
		if err = explain(err); errors.Is(err, errClosed) {
			err = fmt.Errorf("%w while the node connected or logged in: the username or password may be wrong, sasl may not be the login this port expects, or tls is on for a port without TLS or off for one with it", err)
		}
		return fmt.Errorf("connecting to %s: %w", strings.Join(cfg.Brokers, ", "), err)
	}
	if err := r.lookUp(cctx); err != nil {
		r.close()
		return err
	}
	if cfg.Mode == modeProduce {
		return r.limitBatch(ctx)
	}
	return nil
}

// limitBatch keeps the client's batches within the topic's
// max.message.bytes, which is for a whole batch: brokers refuse a larger one
// however small its messages are, and the client does not split it. A user
// that may not read the configuration can still produce.
func (r *runner) limitBatch(ctx context.Context) error {
	actx, cancel := context.WithTimeout(ctx, min(configTime, r.cfg.connectTimeout()))
	defer cancel()
	found := make(chan int64, 1)
	err := again(actx, func(ctx context.Context) error {
		rcs, err := r.admin.DescribeTopicConfigs(ctx, r.cfg.Topic)
		if err != nil {
			return err
		}
		rc, err := rcs.On(r.cfg.Topic, nil)
		if err == nil {
			err = rc.Err
		}
		if err != nil {
			return err
		}
		for _, c := range rc.Configs {
			if c.Key == "max.message.bytes" {
				n, err := strconv.ParseInt(c.MaybeValue(), 10, 64)
				if err != nil || n <= 0 {
					return errors.New("no number")
				}
				select {
				case found <- n:
				default:
				}
				return nil
			}
		}
		return errors.New("not given")
	})
	if ctx.Err() != nil {
		r.close()
		return context.Cause(ctx)
	}
	if err == nil {
		r.topicBatch = true
		r.batch.Store(int32(max(minBatchBytes, min(<-found, batchBytes))))
	}
	return nil
}

// close ends the client's connections. It does not wait long: the client
// itself waits for the answer of a broker that has gone silent.
func (r *runner) close() {
	closed := make(chan struct{})
	go func() {
		r.client.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(time.Second):
	}
}

// lookUp reads the topic's partitions and their leaders. A topic is never
// made.
func (r *runner) lookUp(ctx context.Context) error {
	var topic kadm.TopicDetail
	err := again(ctx, func(ctx context.Context) error {
		topics, err := r.admin.ListTopics(ctx, r.cfg.Topic)
		if err != nil {
			return err
		}
		t, ok := topics[r.cfg.Topic]
		if !ok || errors.Is(t.Err, kerr.UnknownTopicOrPartition) {
			return errMissing // no use in asking again
		}
		topic = t
		return t.Err
	})
	switch {
	case err == nil:
		r.topic = topic
		return nil
	case errors.Is(err, errMissing):
		return fmt.Errorf("the topic %s does not exist on these brokers, or the user may not see it; the rill does not make it", r.cfg.Topic)
	case ctx.Err() != nil:
		return fmt.Errorf("looking up the topic %s: not within %v (connectTimeoutMs): %w", r.cfg.Topic, r.cfg.connectTimeout(), explain(err))
	}
	return fmt.Errorf("looking up the topic %s: %w", r.cfg.Topic, explain(err))
}

var errMissing = errors.New("no such topic")

// within is f's error, or the cause of ctx's end when that comes first: the
// client does not look at a context while it waits for the first answer on a
// new connection. f goes on then, so what it writes to must not be used.
func within(ctx context.Context, f func(context.Context) error) error {
	_, err := during(ctx, func() (int, error) { return 0, f(ctx) })
	return err
}

// passes tells whether an error may be gone in a moment: a cluster that has
// just started has no coordinators and leaders yet.
func passes(err error) bool { return kerr.IsRetriable(err) || kgo.IsRetryableBrokerErr(err) }

// again runs f until it has no error, or one that stays, or ctx ends; its
// error is then the last one that was not about ctx.
func again(ctx context.Context, f func(context.Context) error) error {
	var last error
	for wait := 100 * time.Millisecond; ; wait = min(2*wait, maxPause) {
		err := within(ctx, f)
		if err == nil {
			return nil
		}
		if ctx.Err() == nil {
			last = err
			if !passes(err) {
				return err
			}
		}
		if ctx.Err() != nil || !pause(ctx, wait) {
			if last == nil {
				last = context.Cause(ctx)
			}
			return last
		}
	}
}

// ask runs f, some requests to the brokers, within connectTimeoutMs, again
// while they have an error that may pass.
func (r *runner) ask(ctx context.Context, what string, f func(context.Context) error) error {
	limit := r.cfg.connectTimeout()
	actx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	err := again(actx, f)
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if actx.Err() != nil && passes(err) && !errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%s: not within %v (connectTimeoutMs): %w", what, limit, explain(err))
	}
	if actx.Err() != nil {
		return fmt.Errorf("%s: no answer within %v (connectTimeoutMs): can the node reach every broker at the address it advertises?", what, limit)
	}
	return fmt.Errorf("%s: %w", what, explain(err))
}

// explain is err in plain words. Of a broker's own errors it has the name
// and Kafka's description, not the text the broker sent along.
func explain(err error) error {
	var ke *kerr.Error
	var eof *kgo.ErrFirstReadEOF
	var cert *tls.CertificateVerificationError
	var host x509.HostnameError
	var rec tls.RecordHeaderError
	switch {
	case errors.As(err, &ke):
		text := ke.Message + ": " + ke.Description
		if h := hints[ke.Code]; h != "" {
			text += " (" + h + ")"
		}
		return errors.New(text)
	case errors.As(err, &host):
		return fmt.Errorf("the broker's certificate is not for its address: %w", err)
	case errors.As(err, &cert):
		return fmt.Errorf("the broker's certificate is not trusted: %w; for a certificate of a private authority add that authority's PEM as the credential's key ca", cert.Err)
	case errors.As(err, &rec):
		return errors.New("the broker does not speak TLS on this port: use its TLS port, or leave tls out")
	case errors.As(err, &eof):
		return errClosed
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF), errors.Is(err, syscall.ECONNRESET):
		return errClosed
	case errors.Is(err, context.DeadlineExceeded):
		return errors.New("no answer in time")
	}
	return err
}

var errClosed = errors.New("the broker closed the connection")

// hints say what mostly helps against an error of a broker.
var hints = map[int16]string{
	kerr.SaslAuthenticationFailed.Code:     "the username or password is wrong, or belongs to another sasl mechanism",
	kerr.UnsupportedSaslMechanism.Code:     "set sasl to one the broker has",
	kerr.TopicAuthorizationFailed.Code:     "the user needs an ACL on the topic: Read and Describe to consume, Write and Describe to produce",
	kerr.GroupAuthorizationFailed.Code:     "the user needs the ACL Read on the group",
	kerr.ClusterAuthorizationFailed.Code:   "brokers before Kafka 2.8 want the ACL IdempotentWrite on the cluster for acks all",
	kerr.NotEnoughReplicas.Code:            "see the topic's min.insync.replicas",
	kerr.NotEnoughReplicasAfterAppend.Code: "see the topic's min.insync.replicas",
	kerr.UnknownMemberID.Code:              busyGroup,
	kerr.IllegalGeneration.Code:            busyGroup,
	kerr.RebalanceInProgress.Code:          busyGroup,
	kerr.InvalidRecord.Code:                "a compacted topic takes only messages with a key: set keyField",
}

const busyGroup = "other consumers use the group: stop them, or give this node a group of its own"
