package broker

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/names"
)

// fakeRecorder is the coordinator's history route: it keeps every batch
// it is handed, or answers err, or waits on block.
type fakeRecorder struct {
	mu      sync.Mutex
	batches [][]history.Mint
	calls   int
	err     error
	block   chan struct{}
}

func (r *fakeRecorder) RecordMints(ctx context.Context, mints []history.Mint) error {
	r.mu.Lock()
	r.calls++
	err, block := r.err, r.block
	r.mu.Unlock()
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.batches = append(r.batches, append([]history.Mint(nil), mints...))
	return nil
}

func (r *fakeRecorder) state() (batches [][]history.Mint, calls int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([][]history.Mint(nil), r.batches...), r.calls
}

// withSender rebuilds f's handler with a MintSender handing its batches
// to rec, flushing every flush, and runs it until the returned stop is
// called (stop waits for it to end).
func (f *fixture) withSender(rec MintRecorder, flush time.Duration, queue int) (*MintSender, func()) {
	f.t.Helper()
	// A reader serves one provider: a new one for the handler and the
	// sender.
	f.reader = sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(f.reader))
	s, err := NewMintSender(rec, slog.New(f.log), mp)
	if err != nil {
		f.t.Fatal(err)
	}
	s.flushEvery = flush
	if queue > 0 {
		s.queue = make(chan history.Mint, queue)
	}
	f.h = New(Config{
		Client:        f.c,
		Minters:       map[string]Minter{"aws-assume-role": f.minter},
		Reviewer:      f.reviewer,
		Log:           slog.New(f.log),
		Now:           func() time.Time { return testNow },
		MeterProvider: mp,
		Mints:         s,
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); s.Run(ctx) }()
	stopped := false
	stop := func() {
		if !stopped {
			stopped = true
			cancel()
			<-done
		}
	}
	f.t.Cleanup(stop)
	return s, stop
}

// dropped is runnel_broker_mints_dropped for reason.
func (f *fixture) dropped(reason string) int64 {
	f.t.Helper()
	var rm metricdata.ResourceMetrics
	if err := f.reader.Collect(context.Background(), &rm); err != nil {
		f.t.Fatal(err)
	}
	want := attribute.NewSet(attribute.String(names.MetricLabelReason, reason))
	var sum int64
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != names.BrokerMintsDroppedMetric {
				continue
			}
			for _, dp := range m.Data.(metricdata.Sum[int64]).DataPoints {
				if dp.Attributes.Equals(&want) {
					sum += dp.Value
				}
			}
		}
	}
	return sum
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Every mint the broker answers, ok or refused, is handed to the
// coordinator as a mint audit: in batches of at most 100, every flush
// interval, and the rest when the sender stops.
func TestBrokerMintsSent(t *testing.T) {
	f := newFixture(t)
	rec := &fakeRecorder{}
	_, stop := f.withSender(rec, 20*time.Millisecond, 0)
	if code := f.mint("tok-0", `{"kind":"aws"}`).Code; code != http.StatusOK {
		t.Fatalf("mint: %d", code)
	}
	// Refused for a known run: the node has no gcp credential.
	if code := f.mint("tok-0", `{"kind":"gcp"}`).Code; code != http.StatusForbidden {
		t.Fatalf("refused mint: %d", code)
	}
	// Refused before any run is known: counted, never an audit.
	if code := f.mint("tok-unknown", `{"kind":"gcp"}`).Code; code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated mint: %d", code)
	}
	eventually(t, "two mints sent", func() bool {
		b, _ := rec.state()
		n := 0
		for _, x := range b {
			n += len(x)
		}
		return n == 2
	})
	b, _ := rec.state()
	var got []history.Mint
	for _, x := range b {
		got = append(got, x...)
	}
	expiry := testNow.Add(time.Hour)
	ok := history.Mint{TS: testNow, Namespace: envNS, Run: runName, Node: nodeID, Credential: credName, Kind: "aws",
		Expiry: &expiry, Outcome: names.BrokerOutcomeOK}
	if fmt.Sprint(got[0]) != fmt.Sprint(ok) {
		t.Fatalf("ok mint %+v, want %+v", got[0], ok)
	}
	refused := got[1]
	if refused.Kind != "gcp" || refused.Run != runName || refused.Namespace != envNS || refused.Node != nodeID || refused.Expiry != nil ||
		!strings.HasPrefix(refused.Outcome, names.BrokerOutcomeRefused+":") || !refused.TS.Equal(testNow) {
		t.Fatalf("refused mint %+v", refused)
	}
	f.wantNoSecrets(fmt.Sprint(got))

	// Batches of at most 100; the rest goes when the sender stops.
	f2 := newFixture(t)
	rec2 := &fakeRecorder{}
	_, stop2 := f2.withSender(rec2, time.Hour, 0)
	for range 250 {
		if code := f2.mint("tok-0", `{"kind":"aws"}`).Code; code != http.StatusOK {
			t.Fatalf("mint: %d", code)
		}
	}
	eventually(t, "two full batches", func() bool { b, _ := rec2.state(); return len(b) == 2 })
	stop2()
	b, _ = rec2.state()
	var sizes []int
	for _, x := range b {
		sizes = append(sizes, len(x))
	}
	if fmt.Sprint(sizes) != "[100 100 50]" {
		t.Fatalf("batch sizes %v", sizes)
	}
	stop()
	if n := f.dropped(names.BrokerDropFull) + f.dropped(names.BrokerDropFailed); n != 0 {
		t.Fatalf("dropped %d", n)
	}
}

// A coordinator that hangs or fails never fails or slows a mint: the
// audits wait in a bounded queue and, past it, are dropped and counted;
// a batch whose fate is unknown is dropped and counted, never sent twice.
func TestBrokerMintSucceedsWhenHistoryDown(t *testing.T) {
	f := newFixture(t)
	block := make(chan struct{})
	rec := &fakeRecorder{block: block}
	_, stop := f.withSender(rec, 10*time.Millisecond, 4)

	// The first audit is being sent (and hangs); four wait; the rest are
	// dropped. Every mint is answered at once.
	if code := f.mint("tok-0", `{"kind":"aws"}`).Code; code != http.StatusOK {
		t.Fatalf("mint: %d", code)
	}
	eventually(t, "the first send", func() bool { _, n := rec.state(); return n == 1 })
	began := time.Now()
	for range 20 {
		if code := f.mint("tok-0", `{"kind":"aws"}`).Code; code != http.StatusOK {
			t.Fatalf("mint: %d", code)
		}
	}
	if d := time.Since(began); d > 2*time.Second {
		t.Fatalf("20 mints took %s with the history down", d)
	}
	if n := f.dropped(names.BrokerDropFull); n != 16 {
		t.Fatalf("dropped full = %d, want 16", n)
	}
	if n := f.mints("aws", "ok"); n != 21 {
		t.Fatalf("mints ok = %d", n)
	}
	close(block)
	stop()

	// A failure after the request may have reached the coordinator: the
	// batch is dropped and counted, not sent again.
	f2 := newFixture(t)
	rec2 := &fakeRecorder{err: errors.New("coordapi: POST /v1/history/mints: 503 Service Unavailable: history write failed")}
	_, stop2 := f2.withSender(rec2, 10*time.Millisecond, 0)
	for range 3 {
		if code := f2.mint("tok-0", `{"kind":"aws"}`).Code; code != http.StatusOK {
			t.Fatalf("mint: %d", code)
		}
	}
	eventually(t, "three dropped", func() bool { return f2.dropped(names.BrokerDropFailed) == 3 })
	time.Sleep(50 * time.Millisecond) // more flush intervals: no resend
	_, calls := rec2.state()
	stop2()
	_, after := rec2.state()
	if calls != after || calls > 3 {
		t.Fatalf("calls %d, then %d after stop: a failed batch was sent again", calls, after)
	}
	if !strings.Contains(f2.log.text(), "mint audits") {
		t.Fatalf("no log line of the drop:\n%s", f2.log.text())
	}
}

// A batch that provably never left (the connection was refused) is sent
// again at the next flush, up to maxSendTries times in all, then dropped.
func TestBrokerMintRetryOnlyWhenNothingSent(t *testing.T) {
	refused := &url.Error{Op: "Post", URL: "https://runnel-coordinator.runnel-system.svc:8045/v1/history/mints",
		Err: &net.OpError{Op: "dial", Net: "tcp", Err: &net.DNSError{Err: "no such host"}}}
	refusedConn := fmt.Errorf("coordapi: POST x: %w", &url.Error{Op: "Post", URL: "x",
		Err: &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}})
	noToken := fmt.Errorf("coordapi: reading token: %w", &fs.PathError{Op: "open", Path: "/var/run/runnel-broker/coordinator-token", Err: fs.ErrNotExist})
	noCA := &url.Error{Op: "Post", URL: "x", Err: fmt.Errorf("tlsutil: reading the CA bundle: %w",
		&fs.PathError{Op: "open", Path: "/var/run/runnel-broker/ca/ca.crt", Err: fs.ErrNotExist})}
	for _, err := range []error{refused, refusedConn, noToken, noCA} {
		if !nothingSent(err) {
			t.Fatalf("%v: nothing was sent", err)
		}
	}
	for _, err := range []error{
		errors.New("coordapi: POST x: 503 Service Unavailable"),
		// May follow a written request (a garbled answer): not proof.
		&url.Error{Op: "Post", URL: "x", Err: tls.RecordHeaderError{Msg: "first record does not look like a TLS handshake"}},
		context.DeadlineExceeded,
		&url.Error{Op: "Post", URL: "x", Err: &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}},
	} {
		if nothingSent(err) {
			t.Fatalf("%v: the request may have been sent", err)
		}
	}

	f := newFixture(t)
	rec := &fakeRecorder{err: refusedConn}
	_, stop := f.withSender(rec, 10*time.Millisecond, 0)
	if code := f.mint("tok-0", `{"kind":"aws"}`).Code; code != http.StatusOK {
		t.Fatalf("mint: %d", code)
	}
	eventually(t, "dropped after its tries", func() bool { return f.dropped(names.BrokerDropFailed) == 1 })
	stop()
	if _, calls := rec.state(); calls != maxSendTries {
		t.Fatalf("calls %d, want %d", calls, maxSendTries)
	}

	// The coordinator back before the tries run out: the batch is kept.
	f2 := newFixture(t)
	rec2 := &fakeRecorder{err: refusedConn}
	_, stop2 := f2.withSender(rec2, 30*time.Millisecond, 0)
	if code := f2.mint("tok-0", `{"kind":"aws"}`).Code; code != http.StatusOK {
		t.Fatalf("mint: %d", code)
	}
	eventually(t, "the first try", func() bool { _, n := rec2.state(); return n >= 1 })
	rec2.mu.Lock()
	rec2.err = nil
	rec2.mu.Unlock()
	eventually(t, "the mint sent", func() bool { b, _ := rec2.state(); return len(b) == 1 })
	stop2()
	if n := f2.dropped(names.BrokerDropFailed); n != 0 {
		t.Fatalf("dropped %d", n)
	}
}

// refusals is runnel_broker_mint_refusals for reason.
func (f *fixture) refusals(reason string) int64 {
	f.t.Helper()
	var rm metricdata.ResourceMetrics
	if err := f.reader.Collect(context.Background(), &rm); err != nil {
		f.t.Fatal(err)
	}
	want := attribute.NewSet(attribute.String(names.MetricLabelReason, reason))
	var sum int64
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != names.BrokerMintRefusalsMetric {
				continue
			}
			for _, dp := range m.Data.(metricdata.Sum[int64]).DataPoints {
				if dp.Attributes.Equals(&want) {
					sum += dp.Value
				}
			}
		}
	}
	return sum
}

// A flood of requests refused before any run is known (anyone can send
// them) never reaches the run history and never takes the room of a real
// mint's audit: it is counted, and logged at most once a second.
func TestBrokerUnauthenticatedFloodKeepsMints(t *testing.T) {
	f := newFixture(t)
	block := make(chan struct{})
	rec := &fakeRecorder{block: block}
	_, stop := f.withSender(rec, time.Hour, 0)
	for range 10000 {
		if code := f.mint("tok-unknown", `{"kind":"aws"}`).Code; code != http.StatusUnauthorized {
			t.Fatalf("unauthenticated mint: %d", code)
		}
	}
	if code := f.mint("tok-0", `{"kind":"aws"}`).Code; code != http.StatusOK {
		t.Fatalf("mint: %d", code)
	}
	close(block)
	stop()
	b, _ := rec.state()
	var got []history.Mint
	for _, x := range b {
		got = append(got, x...)
	}
	if len(got) != 1 || got[0].Outcome != names.BrokerOutcomeOK || got[0].Run != runName {
		t.Fatalf("sent %d audits: %+v", len(got), got)
	}
	if n := f.refusals(names.BrokerRefusalUnauth); n != 10000 {
		t.Fatalf("refusals = %d", n)
	}
	if n := f.dropped(names.BrokerDropFull) + f.dropped(names.BrokerDropRefusedFull); n != 0 {
		t.Fatalf("dropped %d", n)
	}
	if n := strings.Count(f.log.text(), "outcome=refused"); n == 0 || n > 20 {
		t.Fatalf("%d refusal lines logged for 10000 refusals", n)
	}
}

// Refused mints of a known run wait in their own, smaller queue: when it
// is full they are dropped and counted, and ok mints still have room.
func TestBrokerRefusedQueueApart(t *testing.T) {
	f := newFixture(t)
	block := make(chan struct{})
	rec := &fakeRecorder{block: block}
	_, stop := f.withSender(rec, time.Hour, 0)
	// The sender holds one batch (100) while the coordinator hangs, and
	// the refused queue another 100.
	for range mintBatch + mintRefusedQueue + 50 {
		if code := f.mint("tok-0", `{"kind":"gcp"}`).Code; code != http.StatusForbidden {
			t.Fatalf("refused mint: %d", code)
		}
	}
	// At least 50 (more when the sender had not yet taken its batch).
	if n := f.dropped(names.BrokerDropRefusedFull); n < 50 {
		t.Fatalf("refused_full = %d, want at least 50", n)
	}
	for range 10 {
		if code := f.mint("tok-0", `{"kind":"aws"}`).Code; code != http.StatusOK {
			t.Fatalf("mint: %d", code)
		}
	}
	if n := f.dropped(names.BrokerDropFull); n != 0 {
		t.Fatalf("ok mints dropped: %d", n)
	}
	close(block)
	stop()
	b, _ := rec.state()
	ok := 0
	for _, x := range b {
		for _, m := range x {
			if m.Outcome == names.BrokerOutcomeOK {
				ok++
			}
		}
	}
	if ok != 10 {
		t.Fatalf("ok audits sent %d, want 10", ok)
	}
}
