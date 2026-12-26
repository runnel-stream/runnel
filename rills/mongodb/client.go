package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	mongooptions "go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

// closeTime is how long the node waits for the driver to end its
// connections, which it does not do at once while a server is silent.
const closeTime = time.Second

// runner is the work of a node.
type runner struct {
	cfg    *config
	log    func(string, ...any)
	client *mongo.Client
	coll   *mongo.Collection
	last   lastFailure
}

// noLog drops the driver's own log. Without it the environment could turn
// that log on (MONGODB_LOG_ALL), and it holds documents.
type noLog struct{}

func (noLog) Info(int, string, ...any)    {}
func (noLog) Error(error, string, ...any) {}

// where is the servers of the config, for a message.
func (c *config) where() string { return strings.Join(c.Hosts, ", ") }

// connect finds the servers and logs in, within connectTimeoutMs.
func (r *runner) connect(ctx context.Context, sec secrets) error {
	limit := r.cfg.connectTimeout()
	cctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	opts, err := r.cfg.clientOptions(cctx, sec, r.log)
	if err == nil {
		opts.SetServerMonitor(&event.ServerMonitor{ServerHeartbeatFailed: r.last.set})
		if r.client, err = mongo.Connect(opts); err == nil {
			_, err = during(cctx, func() (struct{}, error) { return struct{}{}, r.client.Ping(cctx, readpref.Primary()) })
		}
	}
	if err == nil {
		opts := mongooptions.Collection()
		if !r.cfg.reads() || r.cfg.AllowWrite {
			// What the node says is written stays when the primary is lost.
			opts.SetWriteConcern(writeconcern.Majority())
		}
		r.coll = r.client.Database(r.cfg.Database).Collection(r.cfg.Collection, opts)
		return nil
	}
	timeout := cctx.Err() != nil || errors.Is(err, context.DeadlineExceeded)
	if r.client != nil {
		r.close()
	}
	if ended(ctx, err) {
		return context.Cause(ctx)
	}
	if !timeout {
		return fmt.Errorf("connecting to %s: %w", r.cfg.where(), explain(err))
	}
	if why := r.last.get(); why != nil {
		return fmt.Errorf("no usable server at %s within %v (connectTimeoutMs): %w", r.cfg.where(), limit, explain(why))
	}
	return fmt.Errorf("no usable server at %s within %v (connectTimeoutMs): is there a primary, can the node reach every member at the name the replica set has for it, and is replicaSet right?", r.cfg.where(), limit)
}

// ended tells whether err is there because ctx ended. The driver gives up at
// ctx's deadline by a clock of its own, a moment before ctx does.
func ended(ctx context.Context, err error) bool {
	if at, ok := ctx.Deadline(); ok && errors.Is(err, context.DeadlineExceeded) && time.Until(at) < time.Second {
		<-ctx.Done()
	}
	return ctx.Err() != nil
}

// clientOptions are built from the config's fields. Only an SRV name goes
// through a connection string, since the driver looks one up no other way;
// srvRE leaves nothing in it that could add an option.
func (c *config) clientOptions(ctx context.Context, sec secrets, log func(string, ...any)) (*mongooptions.ClientOptions, error) {
	limit := c.connectTimeout()
	opts := mongooptions.Client()
	if c.SRV {
		var err error
		opts, err = during(ctx, func() (*mongooptions.ClientOptions, error) {
			o := mongooptions.Client().ApplyURI("mongodb+srv://" + c.Hosts[0] + "/")
			return o, o.Validate()
		})
		if err != nil {
			return nil, fmt.Errorf("looking up the SRV records of the name: %w", err)
		}
	} else {
		opts.SetHosts(c.Hosts)
	}
	if sec.allowed != nil {
		d := &pinnedDialer{credential: c.Credential, allowed: maps.Clone(sec.allowed), log: log, refused: map[string]bool{}}
		if c.SRV {
			for _, h := range opts.Hosts { // the name's servers
				if addr, ok := hostAddr(h); ok {
					d.allowed[addr] = true
				}
			}
		}
		opts.SetDialer(d)
	}
	if c.ReplicaSet != "" {
		opts.SetReplicaSet(c.ReplicaSet)
	}
	if c.TLS {
		opts.SetTLSConfig(sec.tlsConfig())
	}
	switch {
	case sec.certLogin:
		opts.SetAuth(mongooptions.Credential{AuthMechanism: "MONGODB-X509", AuthSource: externalSource})
	case sec.username != "":
		opts.SetAuth(mongooptions.Credential{AuthSource: c.AuthSource, Username: sec.username, Password: sec.password, PasswordSet: true})
	}
	opts.SetAppName("runnel-mongodb")
	opts.SetConnectTimeout(limit)
	opts.SetServerSelectionTimeout(limit)
	opts.SetLoggerOptions(mongooptions.Logger().SetSink(noLog{}))
	return opts, nil
}

// pinnedDialer connects only to the servers a credential is for. The driver
// also logs in to the members that a server says its replica set has, and
// that answer must not send the login anywhere else.
type pinnedDialer struct {
	credential string
	allowed    map[string]bool
	log        func(string, ...any)

	mu      sync.Mutex
	refused map[string]bool // for the log: each once
}

// maxRefusedLogged bounds the lines a server's answer can make in the log.
const maxRefusedLogged = 10

// refusedError is why a member was not connected to.
type refusedError struct{ addr, credential string }

func (e *refusedError) Error() string {
	return fmt.Sprintf("the replica set has the member %s, which is not in the key hosts of the credential %s, so the node does not connect to it: if it is one of yours, add it there", cut(e.addr, 200), e.credential)
}

func (d *pinnedDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	if addr, ok := hostAddr(address); ok && d.allowed[addr] {
		return (&net.Dialer{}).DialContext(ctx, network, address)
	}
	err := &refusedError{address, d.credential}
	d.mu.Lock()
	first := !d.refused[address] && len(d.refused) < maxRefusedLogged
	if first {
		d.refused[address] = true
	}
	d.mu.Unlock()
	if first {
		d.log("WARNING: %v", err)
	}
	return nil, err
}

// lastFailure is the last reason why a server could not be used. The
// driver's own error has it only inside a long text.
type lastFailure struct {
	mu  sync.Mutex
	err error
}

func (l *lastFailure) set(e *event.ServerHeartbeatFailedEvent) {
	l.mu.Lock()
	defer l.mu.Unlock()
	// A check that the end of the node cuts off says nothing.
	// A refused member is the better reason: it stays one.
	var refused *refusedError
	if !errors.Is(e.Failure, context.Canceled) && !errors.As(l.err, &refused) {
		l.err = e.Failure
	}
}

func (l *lastFailure) get() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.err
}

func (r *runner) close() {
	ctx, cancel := context.WithTimeout(context.Background(), closeTime)
	defer cancel()
	_, _ = during(ctx, func() (struct{}, error) { return struct{}{}, r.client.Disconnect(ctx) })
}
