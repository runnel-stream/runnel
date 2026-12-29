package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"runnel.stream/runnel/rills/internal/rilltest"
)

const (
	pinUser, pinPass = "Us3rN4me", "P4ssw0rd"
	pinSASL          = `,"credential":"box","sasl":"plain","allowPlaintextSasl":true`
)

// accepts counts the connections each broker of a fake cluster takes.
type accepts struct {
	mu sync.Mutex
	n  map[string]int
}

func (a *accepts) of(addr string) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.n[addr]
}

func (a *accepts) listen(network, address string) (net.Listener, error) {
	l, err := net.Listen(network, address)
	return &countedListener{l, a}, err
}

type countedListener struct {
	net.Listener
	a *accepts
}

func (l *countedListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err == nil {
		l.a.mu.Lock()
		l.a.n[l.Addr().String()]++
		l.a.mu.Unlock()
	}
	return c, err
}

// seeded is a config that names only the first broker.
func seeded(f *fake, mode, more string) string {
	return fmt.Sprintf(`{"mode":%q,"brokers":[%q],"topic":"events"%s}`, mode, f.c.ListenAddrs()[0], more)
}

func pinned(t *testing.T, brokers string) string {
	return creds(t, map[string]string{"username": pinUser, "password": pinPass, "brokers": brokers, "allowPlaintext": "true"})
}

func noLogin(t *testing.T, log string) {
	t.Helper()
	if strings.Contains(log, pinUser) || strings.Contains(log, pinPass) {
		t.Errorf("the log has the login: %s", log)
	}
}

// The cluster has a second broker, which it advertises and the credential is
// not for: nothing connects to it.
func TestAdvertisedBrokerNotInTheCredential(t *testing.T) {
	seen := &accepts{n: map[string]int{}}
	f := newFake(t, 2, kfake.EnableSASL(), kfake.Superuser("PLAIN", pinUser, pinPass), kfake.ListenFn(seen.listen))
	addrs := f.c.ListenAddrs()
	// Also when the topic has no use for it.
	must(t, f.c.MoveTopicPartition("events", 0, 0))
	must(t, f.c.MoveTopicPartition("events", 1, 0))
	for mode, more := range map[string]string{modeConsume: `,"group":"g"`, modeProduce: ""} {
		cfg := seeded(f, mode, pinSASL+more)
		for range 5 { // which broker the client asks is partly chance
			r := doWith(t, cfg, pinned(t, addrs[0]), "1\n")
			r.fails(t, "the cluster advertised brokers that are not in the key brokers of the credential box: "+addrs[1]+". Nothing was sent to them.",
				"has to add them to that key")
			noLogin(t, r.err)
		}
		if n := seen.of(addrs[1]); n != 0 || seen.of(addrs[0]) == 0 {
			t.Fatalf("%s: %d connections to the broker that is not in the key, %d to the other", mode, n, seen.of(addrs[0]))
		}
	}
	must(t, f.c.MoveTopicPartition("events", 1, 1))
	// In the key, or with *, it is used.
	for _, list := range []string{strings.Join(addrs, "\n"), "*"} {
		before := seen.of(addrs[1])
		for mode, more := range map[string]string{modeProduce: "", modeConsume: `,"group":"g"`} {
			if r := doWith(t, seeded(f, mode, pinSASL+more), pinned(t, list), "1\n"); r.code != 0 {
				t.Errorf("%q, %s: %s", list, mode, r.err)
			}
		}
		if seen.of(addrs[1]) == before {
			t.Errorf("%q: the second broker was never connected to", list)
		}
	}
}

// A broker that the cluster advertises only later, as the leader of the
// partition, is met by the client alone: its dialer has to refuse it.
func TestBrokerAdvertisedLater(t *testing.T) {
	rogue, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	defer rogue.Close()
	var taken atomic.Int64
	go func() {
		for {
			c, err := rogue.Accept()
			if err != nil {
				return
			}
			taken.Add(1)
			c.Close()
		}
	}()
	f := newFake(t, 1, kfake.NumBrokers(1), kfake.EnableSASL(), kfake.Superuser("PLAIN", pinUser, pinPass))
	host, port, err := net.SplitHostPort(f.c.ListenAddrs()[0])
	must(t, err)
	var moved atomic.Bool
	f.c.ControlKey(int16(kmsg.Metadata), func(req kmsg.Request) (kmsg.Response, error, bool) {
		f.c.KeepControl()
		if !moved.Load() {
			return nil, nil, false
		}
		resp := req.ResponseKind().(*kmsg.MetadataResponse)
		for id, addr := range []string{net.JoinHostPort(host, port), rogue.Addr().String()} {
			h, p, _ := net.SplitHostPort(addr)
			n, _ := strconv.Atoi(p)
			b := kmsg.NewMetadataResponseBroker()
			b.NodeID, b.Host, b.Port = int32(id), h, int32(n)
			resp.Brokers = append(resp.Brokers, b)
		}
		topic := kmsg.NewMetadataResponseTopic()
		topic.Topic, topic.TopicID = kmsg.StringPtr("events"), f.c.TopicInfo("events").TopicID
		p := kmsg.NewMetadataResponseTopicPartition()
		p.Leader, p.LeaderEpoch, p.Replicas, p.ISR = 1, 1, []int32{1}, []int32{1}
		topic.Partitions = append(topic.Partitions, p)
		resp.Topics = append(resp.Topics, topic)
		return resp, nil, true
	})
	f.c.ControlKey(int16(kmsg.ListOffsets), func(req kmsg.Request) (kmsg.Response, error, bool) {
		f.c.KeepControl()
		moved.Store(true)
		resp := req.ResponseKind().(*kmsg.ListOffsetsResponse)
		topic := kmsg.NewListOffsetsResponseTopic()
		topic.Topic = "events"
		p := kmsg.NewListOffsetsResponseTopicPartition()
		p.ErrorCode = kerr.NotLeaderForPartition.Code
		topic.Partitions = append(topic.Partitions, p)
		resp.Topics = append(resp.Topics, topic)
		return resp, nil, true
	})
	begin := time.Now()
	r := doWith(t, seeded(f, modeConsume, pinSASL+`,"group":"g"`), pinned(t, f.c.ListenAddrs()[0]), "")
	r.fails(t, "not in the key brokers of the credential box: "+rogue.Addr().String())
	noLogin(t, r.err)
	if !moved.Load() || taken.Load() != 0 {
		t.Errorf("advertised: %v, %d connections to the broker that is not in the key", moved.Load(), taken.Load())
	}
	if d := time.Since(begin); d > 15*time.Second {
		t.Errorf("it took %v", d)
	}
}

// All that are missing from the key are named at once.
func TestAllAdvertisedBrokersAreNamed(t *testing.T) {
	f := newFake(t, 1, kfake.NumBrokers(3), kfake.EnableSASL(), kfake.Superuser("PLAIN", pinUser, pinPass))
	addrs := f.c.ListenAddrs()
	for range 5 {
		doWith(t, seeded(f, modeProduce, pinSASL), pinned(t, addrs[0]), "1\n").fails(t, "credential box: "+addrs[1]+", "+addrs[2]+". Nothing")
	}
	// A seed that is down is passed over, as without a list.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	closed := l.Addr().String()
	l.Close()
	cfg := fmt.Sprintf(`{"mode":"produce","brokers":[%q,%q],"topic":"events"%s}`, closed, addrs[0], pinSASL)
	if r := doWith(t, cfg, pinned(t, closed+","+strings.Join(addrs, ",")), "1\n"); r.code != 0 {
		t.Error(r.err)
	}
}

func TestPinDials(t *testing.T) {
	var dialed []string
	var cause error
	p := &pin{credential: "box", allowed: map[string]bool{"kafka.example.com:9092": true, "[::1]:9092": true},
		dial: func(_ context.Context, _, addr string) (net.Conn, error) {
			dialed = append(dialed, addr)
			return nil, nil
		}, refuse: func(err error) { cause = err }}
	for _, addr := range []string{"Kafka.Example.com:9092", "[::1]:9092"} {
		if _, err := p.DialContext(context.Background(), "tcp", addr); err != nil || cause != nil {
			t.Errorf("%s: %v", addr, err)
		}
	}
	for _, addr := range []string{"kafka.example.com:9093", "kafka.example.com.:9092", "x.kafka.example.com:9092", "kafka.example.com", ":9092", ""} {
		cause = nil
		_, err := p.DialContext(context.Background(), "tcp", addr)
		var refused *refusedError
		if !errors.As(err, &refused) || cause != err {
			t.Errorf("%q: %v, the node ends with %v", addr, err, cause)
		}
	}
	if len(dialed) != 2 {
		t.Errorf("dialed %q", dialed)
	}
	// The cluster's answer does not fill the log.
	var many []string
	for range 1000 {
		many = append(many, strings.Repeat("x", 10_000)+":1")
	}
	if text := p.check(many...).Error(); len(text) > maxLogLine || !strings.Contains(text, "and 995 more") || !strings.HasSuffix(text, "host:port") {
		t.Errorf("%d bytes: %s", len(text), text)
	}
}

// A client certificate is a login: it needs the key brokers without sasl too.
func TestClientCertificateIsPinned(t *testing.T) {
	a := newAuthority(t)
	cert, key := a.leaf(t, "127.0.0.1")
	pair, err := tls.X509KeyPair([]byte(cert), []byte(key))
	must(t, err)
	pool := x509.NewCertPool()
	pool.AddCert(a.cert)
	seen := &accepts{n: map[string]int{}}
	f := newFake(t, 2, kfake.ListenFn(seen.listen),
		kfake.TLS(&tls.Config{Certificates: []tls.Certificate{pair}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: pool}))
	addrs := f.c.ListenAddrs()
	with := func(more map[string]string) string {
		files := map[string]string{"ca": a.pem, "clientCert": cert, "clientKey": key}
		for k, v := range more {
			files[k] = v
		}
		return creds(t, files)
	}
	cfg := seeded(f, modeProduce, `,"tls":true,"credential":"box"`)
	doWith(t, cfg, with(nil), "1\n").fails(t, "the credential box has a client certificate but no key brokers, which says where it may be used: nothing was sent to any broker. Add the key", "or * for any broker")
	doWith(t, cfg, with(map[string]string{"brokers": addrs[1]}), "1\n").fails(t, "config: brokers[0] is not one of those the credential box is for")
	if n := seen.of(addrs[0]) + seen.of(addrs[1]); n != 0 {
		t.Errorf("%d connections", n)
	}
	doWith(t, cfg, with(map[string]string{"brokers": addrs[0]}), "1\n").fails(t, "not in the key brokers of the credential box: "+addrs[1])
	if n := seen.of(addrs[1]); n != 0 {
		t.Errorf("%d connections to the broker that is not in the key", n)
	}
	if r := doWith(t, cfg, with(map[string]string{"brokers": strings.Join(addrs, ",")}), "1\n"); r.code != 0 || strings.Contains(r.err, "WARNING") {
		t.Errorf("exit %d, %s", r.code, r.err)
	}
	r := doWith(t, cfg, with(map[string]string{"brokers": "*"}), "1\n")
	if r.code != 0 || strings.Count(r.err, "WARNING: the key brokers of the credential box is *: its client certificate") != 1 {
		t.Errorf("*: exit %d, %s", r.code, r.err)
	}
}

// The checks of the certificate are the same when the rill makes the
// connection itself.
func TestPinnedTLSChecksTheBroker(t *testing.T) {
	a := newAuthority(t)
	for ip, want := range map[string]string{"127.0.0.1": "certificate is not trusted", "127.0.0.9": "certificate is not for its address"} {
		cert, key := a.leaf(t, ip)
		pair, err := tls.X509KeyPair([]byte(cert), []byte(key))
		must(t, err)
		f := newFake(t, 1, kfake.TLS(&tls.Config{Certificates: []tls.Certificate{pair}}), kfake.EnableSASL(), kfake.Superuser("PLAIN", pinUser, pinPass))
		files := map[string]string{"username": pinUser, "password": pinPass, "brokers": strings.Join(f.c.ListenAddrs(), ",")}
		if ip != "127.0.0.1" {
			files["ca"] = a.pem
		}
		cfg := f.config(modeProduce, `,"tls":true,"sasl":"plain","credential":"box"`)
		r := doWith(t, cfg, creds(t, files), "1\n")
		r.fails(t, want)
		noLogin(t, r.err)
		if ip == "127.0.0.1" {
			files["ca"] = a.pem
			if r := doWith(t, cfg, creds(t, files), "1\n"); r.code != 0 {
				t.Error(r.err)
			}
		}
	}
	silent := rilltest.Silent(t)
	begin := time.Now()
	doWith(t, `{"mode":"produce","brokers":["`+silent+`"],"topic":"events","tls":true,"sasl":"plain","credential":"box","connectTimeoutMs":1000}`,
		creds(t, map[string]string{"username": pinUser, "password": pinPass, "brokers": silent}), "1\n").fails(t, "connectTimeoutMs")
	if d := time.Since(begin); d > 5*time.Second {
		t.Errorf("it took %v", d)
	}
}

// A broker refused while messages are sent ends the node with the refusal's
// own error: the log does not call it a stop, as it does one from outside.
func TestRefusalWhileProducingIsNoStop(t *testing.T) {
	f := newFake(t, 1)
	for name, cause := range map[string]error{"refused": &refusedError{credential: "box", addrs: []string{"evil.test:9092"}}, "stopped": nil} {
		client, err := kgo.NewClient(kgo.SeedBrokers(f.c.ListenAddrs()...))
		must(t, err)
		var log strings.Builder
		r := &runner{cfg: &config{Topic: "events"}, stall: time.Minute, client: client,
			log: func(format string, a ...any) { fmt.Fprintf(&log, format+"\n", a...) }}
		ctx, end := context.WithCancelCause(context.Background())
		end(cause)
		err = r.produce(ctx, strings.NewReader("1\n"))
		client.Close()
		if err == nil {
			t.Fatalf("%s: no error", name)
		}
		if said := strings.Contains(log.String(), "stopped:"); said != (cause == nil) {
			t.Errorf("%s: the log: %q", name, log.String())
		}
	}
}
