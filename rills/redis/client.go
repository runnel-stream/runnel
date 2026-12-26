package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"
)

const (
	// answerBytes is what the answer to a request may have, unless one value
	// may have more.
	answerBytes = 8 << 20
	// answerExtra is what surrounds a value of the largest size.
	answerExtra = 64 << 10
)

// runner is the work of a node.
type runner struct {
	cfg *config
	log func(string, ...any)
	options
	client *redis.Client
	guard  guard
	// chunk is how many keys or items are asked for at once: at most
	// batchSize, and fewer while their values are large.
	chunk int
	// sofar is what the message of a failure adds.
	sofar string
}

// quiet drops what the client itself logs, which could quote an answer.
type quiet struct{}

func (quiet) Printf(context.Context, string, ...any) {}

func init() { redis.SetLogger(quiet{}) }

// connect logs in to the server within connectTimeoutMs.
func (r *runner) connect(ctx context.Context, sec secrets) error {
	cfg, limit := r.cfg, r.cfg.connectTimeout()
	host, _, _ := net.SplitHostPort(cfg.Host)
	dialer := &net.Dialer{Timeout: limit}
	r.client = redis.NewClient(&redis.Options{
		Addr: cfg.Host, DB: cfg.DB, Username: sec.username, Password: sec.password,
		Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, err := dialer.DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			if cfg.TLS {
				tc := tls.Client(conn, sec.tlsConfig(host))
				if err := tc.HandshakeContext(ctx); err != nil {
					conn.Close()
					return nil, err
				}
				conn = tc
			}
			return newGuardedConn(conn, &r.guard), nil
		},
		// Every answer the rill reads is the same in version 2.
		Protocol:        2,
		DisableIdentity: true,
		// With these a server can send the client, and so the login, to
		// another address.
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
		// The client would repeat a request whose answer was lost: a second
		// push or pop.
		MaxRetries: -1, DialerRetries: 1,
		DialTimeout: limit, ReadTimeout: r.answer, WriteTimeout: r.answer,
		ContextTimeoutEnabled: true,
		PoolSize:              2, MaxIdleConns: 1, ConnMaxIdleTime: r.idle,
	})
	cctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	for {
		r.guard.allow(answerBytes)
		_, err := during(cctx, func() (int, error) { return 0, r.client.Ping(cctx).Err() })
		if err == nil {
			return nil
		}
		// A server that has just started reads its data first.
		if ctx.Err() == nil && code(err) == "LOADING" && pause(cctx, 200*time.Millisecond) {
			continue
		}
		r.close()
		switch {
		case ctx.Err() != nil:
			return context.Cause(ctx)
		case code(err) == "LOADING":
			return fmt.Errorf("connecting to %s: the server was still loading its data after %v (connectTimeoutMs)", cfg.Host, limit)
		case cctx.Err() != nil:
			return fmt.Errorf("%s did not answer within %v (connectTimeoutMs)", cfg.Host, limit)
		}
		err = explain(err)
		if errors.Is(err, errClosed) || errors.Is(err, errProtocol) {
			err = fmt.Errorf("%w while the node connected: tls may be on or off where the port is not, or the server wants a client certificate", err)
		}
		return fmt.Errorf("connecting to %s: %w", cfg.Host, err)
	}
}

// close ends the connections. It does not wait long for a server that has
// gone silent.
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

// exec sends the commands of pipe, whose answers may have limit bytes
// together. Its error is one of the connection, or errTooLarge; without one
// the server has answered every command, and the errors it answered are with
// the commands.
func (r *runner) exec(ctx context.Context, pipe redis.Pipeliner, limit int64) error {
	r.guard.allow(limit)
	cmds := pipe.Cmds()
	_, err := during(ctx, func() (int, error) {
		_, err := pipe.Exec(ctx)
		return 0, err
	})
	switch {
	case ctx.Err() != nil && err != nil:
		return context.Cause(ctx)
	case r.guard.err() != nil:
		return r.guard.err()
	case err == nil:
		return nil
	case isAnswer(err) && slices.ContainsFunc(cmds, func(c redis.Cmder) bool { return c.Err() != nil }):
		return nil
	case isAnswer(err):
		// The client had to connect again and the server refused the login or
		// the database. No command was sent, and none of them says so.
		return fmt.Errorf("connecting again: %w", explain(err))
	}
	return explain(err)
}

// isAnswer tells whether err is the server's answer to a command, or that
// there is no such value, and not one of the connection.
func isAnswer(err error) bool {
	var answer redis.Error
	return errors.As(err, &answer) || errors.Is(err, redis.TxFailedErr)
}

// code is the first word of a server's error, such as WRONGTYPE; "" for
// other errors.
func code(err error) string {
	var answer redis.Error
	if !errors.As(err, &answer) || errors.Is(err, redis.Nil) {
		return ""
	}
	word, _, _ := strings.Cut(answer.Error(), " ")
	return word
}

var errClosed = errors.New("the server closed the connection")

// codeRE is a server's error code.
var codeRE = regexp.MustCompile(`^[A-Z][A-Z0-9_]{0,30}$`)

// explain is err in plain words. The text of a server's error is left out,
// since servers quote keys and the arguments of a command, which can be
// values: only its code is shown, or what the rill knows it to be.
func explain(err error) error {
	var cert *tls.CertificateVerificationError
	var host x509.HostnameError
	var rec tls.RecordHeaderError
	var nerr net.Error
	switch {
	case code(err) != "":
		var answer redis.Error
		errors.As(err, &answer)
		for _, h := range hints {
			if strings.HasPrefix(answer.Error(), h.start) {
				return errors.New(h.start + " (" + h.text + ")")
			}
		}
		if c := code(err); codeRE.MatchString(c) {
			return fmt.Errorf("the server answered the error %s; its text is not shown, since it may quote a value", c)
		}
		return errors.New("the server answered an error without a code")
	case errors.Is(err, errProtocol):
		return errProtocol
	case errors.Is(err, errTooLarge):
		return errTooLarge
	case errors.As(err, &host):
		return fmt.Errorf("the server's certificate is not for its address: %w", err)
	case errors.As(err, &cert):
		return fmt.Errorf("the server's certificate is not trusted: %w; for a certificate of a private authority add that authority's PEM as the credential's key ca", cert.Err)
	case errors.As(err, &rec):
		return errors.New("the server does not speak TLS on this port: use its TLS port, or leave tls out")
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF), errors.Is(err, syscall.ECONNRESET), errors.Is(err, syscall.EPIPE):
		return errClosed
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &nerr) && nerr.Timeout():
		return errors.New("the server did not answer in time")
	case errors.As(err, &nerr):
		return err
	}
	// The client's own errors can quote an answer, up to their end.
	text := err.Error()
	if i := strings.IndexAny(text, "'\"`"); i >= 0 {
		text = text[:i] + "…"
	}
	return errors.New(text)
}

const noCluster = "this is a node of a Redis cluster, which the rill does not support"

// hints say what mostly helps against an error of the server, by the start
// of its text.
var hints = []struct{ start, text string }{
	{"WRONGPASS", "the credential's username or password is wrong"},
	{"ERR invalid password", "the credential's password is wrong"},
	{"NOAUTH", "the server wants a login: give the node a credential with the key password"},
	{"NOPERM", "the user's ACL does not allow this command, key or channel"},
	{"LOADING", "the server has just started and is reading its data"},
	{"WRONGTYPE", "the key holds a value of another type than this mode works on"},
	{"READONLY", "this server is a read-only replica: use the primary's address"},
	{"OOM", "the server is at its maxmemory: give it more, or let it evict keys"},
	{"MOVED", noCluster},
	{"ASK", noCluster},
	{"CROSSSLOT", noCluster},
	{"CLUSTERDOWN", noCluster},
	{"ERR SELECT is not allowed in cluster mode", noCluster},
	{"ERR DB index", "the server has no database of that number: see its setting databases"},
	{"ERR unknown command", "the server is too old for the command, or does not allow it"},
	{"ERR wrong number of arguments", "the server may be too old: pop needs Redis 6.2 or later"},
	{"ERR syntax error", "the server may be too old: the filter type of scan needs Redis 6.0 or later"},
}
