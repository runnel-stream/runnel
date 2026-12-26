package broker

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"

	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/names"
)

// unknown stands in the audit line for what a refused mint never learnt.
const unknown = "-"

// maxReasonBytes caps the reason of an audit line and of a Credential's
// lastFailure (whose schema allows 1024).
const maxReasonBytes = 512

// attempt is one mint, as the audit line tells it: what is not yet known
// is empty.
type attempt struct {
	Run        string // namespace/name
	Node       string
	Credential string
	Kind       string
	Expires    time.Time
}

// auditor writes the audit line, counts the mint of every attempt and
// hands its mint audit to the run history (sender, when there is one).
//
// A request refused before the broker knows who asks (a body it cannot
// read, a token it does not accept) is anyone's to send, as
// often as they like: it is never a mint audit, only a count
// (runnel_broker_mint_refusals_total) and an audit line, at most one per
// refusalLogEvery, which says how many were not logged before it. So a
// flood of them can neither push real audits out of the sender's queues
// nor fill the log.
type auditor struct {
	log      *slog.Logger
	mints    metric.Int64Counter
	refusals metric.Int64Counter
	sender   *MintSender
	now      func() time.Time

	mu         sync.Mutex
	lastLine   time.Time // of a refusal without an identity, by the real clock
	suppressed int       // refusal lines not written since
}

// refusalLogEvery is the least time between two audit lines of requests
// refused without an identity.
const refusalLogEvery = time.Second

func newAuditor(log *slog.Logger, mp metric.MeterProvider) (*auditor, error) {
	if mp == nil {
		mp = noop.NewMeterProvider()
	}
	m := mp.Meter(names.MeterScopeProcess)
	c, err := m.Int64Counter(names.BrokerMintsMetric,
		metric.WithDescription("mints the broker answered, by credential kind and outcome (ok, refused, error)"))
	if err != nil {
		return nil, err
	}
	r, err := m.Int64Counter(names.BrokerMintRefusalsMetric,
		metric.WithDescription("mint requests refused before the broker knew who asks, by reason (bad_request, unauthenticated); they are not kept in the run history"))
	if err != nil {
		return nil, err
	}
	return &auditor{log: log, mints: c, refusals: r, now: time.Now}, nil
}

// record audits a, answered with code: outcome is names.BrokerOutcomeOK,
// or Refused or Error with its reason. The metric's outcome is bounded;
// the reason goes to the line and the mint audit only.
func (a *auditor) record(ctx context.Context, at attempt, outcome, reason string, code int) {
	kind := at.Kind
	if !knownKind(kind) {
		kind = unknown // a refused body's kind is the caller's text: keep the label bounded
	}
	a.mints.Add(ctx, 1, metric.WithAttributes(
		attribute.String(names.MetricLabelKind, kind),
		attribute.String(names.MetricLabelOutcome, outcome)))
	line := auditLine(at, outcome, reason)
	if class := refusalClass(code); class != "" {
		a.refusals.Add(ctx, 1, metric.WithAttributes(attribute.String(names.MetricLabelReason, class)))
		a.mu.Lock()
		now := time.Now()
		write := a.lastLine.IsZero() || now.Sub(a.lastLine) >= refusalLogEvery
		n := a.suppressed
		if write {
			a.lastLine, a.suppressed = now, 0
		} else {
			a.suppressed++
		}
		a.mu.Unlock()
		if write {
			if n > 0 {
				line += fmt.Sprintf(" (and %d more refused without an identity not logged)", n)
			}
			a.log.WarnContext(ctx, line)
		}
		return
	}
	if a.sender != nil {
		a.sender.add(mintOf(at, outcome, reason, a.now()))
	}
	if outcome == names.BrokerOutcomeOK {
		a.log.InfoContext(ctx, line)
	} else {
		a.log.WarnContext(ctx, line)
	}
}

// refusalClass is the reason label of a request refused, answered code,
// before any identity was known: a body the broker could not read
// (bad_request) or a token it did not accept (unauthenticated); "" for
// every other answer, which a pod that proved itself has earned.
func refusalClass(code int) string {
	switch code {
	case http.StatusBadRequest, http.StatusRequestEntityTooLarge, http.StatusUnsupportedMediaType:
		return names.BrokerRefusalBadRequest
	case http.StatusUnauthorized:
		return names.BrokerRefusalUnauth
	}
	return ""
}

// mintOf is the mint audit of at, as the audit line tells it: its run
// split into namespace and name, its outcome ok or outcome:reason.
func mintOf(at attempt, outcome, reason string, now time.Time) history.Mint {
	ns, run, _ := strings.Cut(at.Run, "/")
	m := history.Mint{TS: now.UTC(), Namespace: ns, Run: run, Node: at.Node, Credential: at.Credential, Kind: at.Kind,
		Outcome: outcome}
	if outcome != names.BrokerOutcomeOK {
		m.Outcome += ":" + reason
	}
	if !at.Expires.IsZero() {
		e := at.Expires.UTC()
		m.Expiry = &e
	}
	return m
}

// auditLine is
// credential mint run=<ns/run> node=<id> credential=<name> kind=<k> expires=<rfc3339> outcome=<ok|refused:reason|error:reason>.
func auditLine(at attempt, outcome, reason string) string {
	expires := unknown
	if !at.Expires.IsZero() {
		expires = at.Expires.UTC().Format(time.RFC3339)
	}
	out := outcome
	if outcome != names.BrokerOutcomeOK {
		out += ":" + reason
	}
	return fmt.Sprintf("credential mint run=%s node=%s credential=%s kind=%s expires=%s outcome=%s",
		or(at.Run), or(at.Node), or(at.Credential), or(at.Kind), expires, out)
}

func or(s string) string {
	if s == "" {
		return unknown
	}
	return s
}

func knownKind(k string) bool {
	switch k {
	case kindGCP, kindAWS, kindStatic:
		return true
	}
	return false
}

// redact is s with secret's values replaced, on one line, at most
// maxReasonBytes long: what may go to a log, a status or an HTTP body from
// an error a source returned. See secretFragments for what is replaced.
func redact(s string, secret map[string][]byte) string {
	for _, v := range secretFragments(secret) {
		s = strings.ReplaceAll(s, v, "[redacted]")
	}
	s = strings.Join(strings.Fields(s), " ")
	if len(s) > maxReasonBytes {
		s = strings.ToValidUTF8(s[:maxReasonBytes], "") + "…"
	}
	return s
}

// secretFragments are the strings of secret an error must not show,
// longest first so that no part of a longer one is left behind: each value
// of 4 bytes or more and its standard base64; the lines of 16 bytes or
// more of a value of several lines; and, of a value that is a JSON object
// (a key file), each string field of 16 bytes or more, as decoded and as
// escaped in the JSON, and its lines of 16 bytes or more (the body lines
// of a PEM private_key, its "\n" escapes decoded).
func secretFragments(secret map[string][]byte) []string {
	var out []string
	addLong := func(v string) {
		if v = strings.TrimSpace(v); len(v) >= 16 {
			out = append(out, v)
		}
	}
	addLines := func(v string) {
		if strings.Contains(v, "\n") {
			for _, l := range strings.Split(v, "\n") {
				addLong(l)
			}
		}
	}
	for _, v := range secret {
		if len(v) < 4 {
			continue
		}
		out = append(out, string(v), base64.StdEncoding.EncodeToString(v))
		addLines(string(v))
		var obj map[string]any
		if json.Unmarshal(v, &obj) != nil {
			continue
		}
		for _, f := range obj {
			str, ok := f.(string)
			if !ok || len(str) < 16 {
				continue
			}
			out = append(out, str)
			if esc, err := json.Marshal(str); err == nil {
				out = append(out, string(esc[1:len(esc)-1]))
			}
			addLines(str)
		}
	}
	slices.SortFunc(out, func(a, b string) int {
		if len(a) != len(b) {
			return len(b) - len(a)
		}
		return strings.Compare(a, b)
	})
	return slices.Compact(out)
}

// --- mint audits to the run history ---

// MintRecorder takes mint audits into the run history: the coordinator's
// RecordMints (package coordapi).
type MintRecorder interface {
	RecordMints(ctx context.Context, mints []history.Mint) error
}

// Bounds of a MintSender.
const (
	// mintFlushEvery and mintBatch: a batch is sent every 10 s, or as soon
	// as it holds 100 audits.
	mintFlushEvery = 10 * time.Second
	mintBatch      = 100
	// mintQueue bounds the audits of ok mints waiting for a send, and
	// mintRefusedQueue, apart, those of refused and failed mints of a known
	// run, so that refusals can never take the room of a mint; more are
	// dropped and counted.
	mintQueue        = 1000
	mintRefusedQueue = 100
	// mintSendTimeout bounds one send (the coordinator's client bounds its
	// request to 10 s); mintFinalTimeout the last sends when the sender
	// stops, within the pod's grace period.
	mintSendTimeout  = 15 * time.Second
	mintFinalTimeout = 3 * time.Second
	// maxSendTries is how many times a batch is sent in all when every
	// try failed before anything reached the coordinator.
	maxSendTries = 3
)

// MintSender sends the broker's mint audits to the run history in
// batches, apart from the mints: a mint only puts its audit on a bounded
// queue, never waits for the coordinator, and never fails for it. Ok
// mints have their own queue (1000); refused and failed mints of a known
// run another (100), so a run's refusals cannot take an ok mint's room.
//
// A batch goes every 10 s, or once it holds 100 audits. The coordinator
// names each batch it takes with its own next sequence number, so a batch
// sent twice is kept twice: a batch whose fate is unknown (a timeout or a
// connection lost after the request was written, any answer but 204, a
// 503 included, which may follow a partial write) is dropped and counted,
// never sent again. Only a batch that provably never left (the
// connection could not be made: refused, no route, a name that does not
// resolve; the token or CA bundle could not be read; the coordinator's
// certificate was refused) is sent again at the next flush, maxSendTries
// times in all. The audit trail may so lose a rare batch, but holds no
// duplicate; every audit dropped is counted in
// runnel_broker_mints_dropped_total (reason full or refused_full: its
// queue was full; failed: the coordinator did not take it) and logged. The audit line in
// the broker's log is written either way.
type MintSender struct {
	rec     MintRecorder
	log     *slog.Logger
	dropped metric.Int64Counter
	queue   chan history.Mint // ok mints
	refused chan history.Mint // refused and failed mints of a known run

	flushEvery time.Duration
}

// NewMintSender returns a sender of mint audits to rec; Run sends them.
// It registers runnel_broker_mints_dropped on mp (nil: not measured).
func NewMintSender(rec MintRecorder, log *slog.Logger, mp metric.MeterProvider) (*MintSender, error) {
	if mp == nil {
		mp = noop.NewMeterProvider()
	}
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	c, err := mp.Meter(names.MeterScopeProcess).Int64Counter(names.BrokerMintsDroppedMetric,
		metric.WithDescription("mint audits not sent to the run history, by reason (full: the queue was full; failed: the coordinator did not take them)"))
	if err != nil {
		return nil, err
	}
	return &MintSender{rec: rec, log: log, dropped: c, queue: make(chan history.Mint, mintQueue),
		refused: make(chan history.Mint, mintRefusedQueue), flushEvery: mintFlushEvery}, nil
}

// add queues m, an ok mint's on the main queue, any other on the
// refused queue, or drops and counts it when its queue is full. It never
// blocks.
func (s *MintSender) add(m history.Mint) {
	q, reason := s.queue, names.BrokerDropFull
	if m.Outcome != names.BrokerOutcomeOK {
		q, reason = s.refused, names.BrokerDropRefusedFull
	}
	select {
	case q <- m:
	default:
		s.drop(context.Background(), 1, reason)
	}
}

func (s *MintSender) drop(ctx context.Context, n int, reason string) {
	s.dropped.Add(ctx, int64(n), metric.WithAttributes(attribute.String(names.MetricLabelReason, reason)))
}

// Run sends the queued audits until ctx ends, then sends what is left,
// within mintFinalTimeout, and returns.
func (s *MintSender) Run(ctx context.Context) {
	tick := time.NewTicker(s.flushEvery)
	defer tick.Stop()
	var batch []history.Mint
	tries := 0 // failed tries of batch, each before anything was sent
	flush := func(ctx context.Context) {
		if len(batch) == 0 {
			return
		}
		err := s.send(ctx, batch)
		switch {
		case err == nil:
			batch, tries = nil, 0
		case nothingSent(err) && tries+1 < maxSendTries:
			tries++
			s.log.Warn("mint audits not sent to the run history yet; trying again", "audits", len(batch),
				"try", tries, "error", err.Error())
		default:
			s.log.Error("mint audits dropped: not sent to the run history", "audits", len(batch), "error", err.Error())
			s.drop(ctx, len(batch), names.BrokerDropFailed)
			batch, tries = nil, 0
		}
	}
	for {
		// A full batch waiting to be tried again takes no more audits:
		// they wait in the queue.
		queue, refused := s.queue, s.refused
		if len(batch) >= mintBatch {
			queue, refused = nil, nil
		}
		select {
		case <-ctx.Done():
			s.final(batch)
			return
		case m := <-queue:
			batch = append(batch, m)
			if len(batch) >= mintBatch && tries == 0 {
				flush(ctx)
			}
		case m := <-refused:
			batch = append(batch, m)
			if len(batch) >= mintBatch && tries == 0 {
				flush(ctx)
			}
		case <-tick.C:
			flush(ctx)
		}
	}
}

// final sends batch and the queued audits, in batches, within
// mintFinalTimeout; what cannot be sent is dropped and counted.
func (s *MintSender) final(batch []history.Mint) {
	ctx, cancel := context.WithTimeout(context.Background(), mintFinalTimeout)
	defer cancel()
	for {
	fill:
		for len(batch) < mintBatch {
			select {
			case m := <-s.queue:
				batch = append(batch, m)
			case m := <-s.refused:
				batch = append(batch, m)
			default:
				break fill
			}
		}
		if len(batch) == 0 {
			return
		}
		if err := s.send(ctx, batch); err != nil {
			s.log.Error("mint audits dropped: not sent to the run history", "audits", len(batch), "error", err.Error())
			s.drop(context.Background(), len(batch), names.BrokerDropFailed)
		}
		batch = nil
	}
}

func (s *MintSender) send(ctx context.Context, batch []history.Mint) error {
	ctx, cancel := context.WithTimeout(ctx, mintSendTimeout)
	defer cancel()
	return s.rec.RecordMints(ctx, batch)
}

// nothingSent reports whether err proves that the request never reached
// the coordinator: a local file it needs (the token, the CA bundle) could
// not be read, the connection could not be made (refused, no route, a
// name that does not resolve) or its certificate was refused, before any
// byte of the request was written.
func nothingSent(err error) bool {
	var op *net.OpError
	if errors.As(err, &op) && op.Op == "dial" {
		return true
	}
	var pe *fs.PathError
	if errors.As(err, &pe) {
		return true
	}
	var cv *tls.CertificateVerificationError
	return errors.As(err, &cv)
}
