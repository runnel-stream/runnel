package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"strconv"
	"time"

	"github.com/pkg/sftp"
	"golang.org/x/crypto/ssh"
)

var errLost = errors.New("the connection to the server was lost")

// remote is a logged-in SFTP session.
type remote struct {
	*sftp.Client
	conn *ssh.Client
	// ctx ends when the node is stopped or the connection is lost.
	ctx     context.Context
	unwatch func() bool
}

// connect logs in to the server of cfg. The connection is closed grace after
// ctx ends.
func connect(ctx context.Context, o options, cfg *config, sec secrets, grace time.Duration, log func(string, ...any)) (*remote, error) {
	addr := net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port))
	cctx, cancel := context.WithTimeout(ctx, cfg.connectTimeout())
	defer cancel()
	failed := func(err error) error {
		if ctx.Err() == nil && errors.Is(cctx.Err(), context.DeadlineExceeded) {
			return fmt.Errorf("connecting to %s took more than %v (connectTimeoutMs)", addr, cfg.connectTimeout())
		}
		return err
	}
	tcp, err := (&net.Dialer{}).DialContext(cctx, "tcp", addr)
	if err != nil {
		return nil, failed(fmt.Errorf("connecting: %w", err))
	}
	// The handshake knows no context: closing the connection ends it.
	connected := context.AfterFunc(cctx, func() { tcp.Close() })

	keys := &hostKeys{host: cfg.Host, port: cfg.Port, pins: cfg.pins, insecure: cfg.InsecureIgnoreHostKey,
		pinTo: cfg.pinTo, log: log}
	// The library's defaults still have SHA-1 key exchanges; these do not.
	algos := ssh.SupportedAlgorithms()
	sshConn, chans, reqs, err := ssh.NewClientConn(tcp, addr, &ssh.ClientConfig{
		Config:            ssh.Config{KeyExchanges: algos.KeyExchanges, Ciphers: algos.Ciphers, MACs: algos.MACs},
		User:              cfg.User,
		Auth:              sec.auth(),
		HostKeyCallback:   keys.check,
		HostKeyAlgorithms: keys.algorithms(),
	})
	if keys.refused != nil {
		tcp.Close()
		return nil, keys.refused
	}
	if err != nil {
		tcp.Close()
		return nil, failed(fmt.Errorf("logging in to %s as %s: %w", addr, cfg.User, err))
	}
	conn := ssh.NewClient(sshConn, chans, reqs)
	client, err := sftp.NewClient(conn, sftp.UseConcurrentWrites(true), sftp.UseFstat(true))
	if err != nil {
		conn.Close()
		return nil, failed(fmt.Errorf("starting SFTP on %s (is it turned on for this user?): %w", addr, err))
	}
	if !connected() {
		conn.Close()
		return nil, failed(context.Cause(cctx))
	}

	rctx, lost := context.WithCancelCause(ctx)
	r := &remote{Client: client, conn: conn, ctx: rctx}
	go func() {
		_ = conn.Wait()
		lost(errLost)
	}()
	go keepAlive(rctx, conn, o.keepAlive, o.keepAliveTimeout)
	r.unwatch = context.AfterFunc(ctx, func() {
		t := time.NewTimer(grace)
		defer t.Stop()
		select {
		case <-t.C:
		case <-r.closed():
		}
		conn.Close()
	})
	return r, nil
}

// closed is done once the connection has ended.
func (r *remote) closed() <-chan struct{} {
	c := make(chan struct{})
	go func() {
		_ = r.conn.Wait()
		close(c)
	}()
	return c
}

func (r *remote) close() {
	r.unwatch()
	_ = r.Client.Close()
	_ = r.conn.Close()
}

// keepAlive asks the server for an answer now and then: a server that is
// gone without a word would leave a read waiting forever, and a silent
// connection, while the input pauses, may be cut.
func keepAlive(ctx context.Context, conn *ssh.Client, every, timeout time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		answered := make(chan struct{})
		go func() {
			// Any answer will do; an error means the connection has ended.
			_, _, _ = conn.SendRequest("keepalive@openssh.com", true, nil)
			close(answered)
		}()
		late := time.NewTimer(timeout)
		select {
		case <-answered:
			late.Stop()
		case <-late.C:
			conn.Close()
			return
		}
	}
}

// auth is the ways to log in, in the order they are tried.
func (s secrets) auth() []ssh.AuthMethod {
	var m []ssh.AuthMethod
	if s.key != nil {
		m = append(m, ssh.PublicKeys(s.key))
	}
	if s.password != "" {
		// Some servers ask for the password as a question.
		m = append(m, ssh.Password(s.password), ssh.KeyboardInteractive(s.ask()))
	}
	return m
}

// ask answers a server's questions: one for the password, once.
func (s secrets) ask() ssh.KeyboardInteractiveChallenge {
	answered := false
	return func(_, _ string, questions []string, echos []bool) ([]string, error) {
		if len(questions) == 0 {
			return nil, nil
		}
		if answered || len(questions) != 1 || echos[0] {
			return nil, errors.New("the server asks for more than a password, which is not supported")
		}
		answered = true
		return []string{s.password}, nil
	}
}

// explain is err in plain words.
func explain(err error) error {
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return errors.New("no such file or directory")
	case errors.Is(err, fs.ErrPermission):
		return errors.New("permission denied")
	case errors.Is(err, sftp.ErrSSHFxConnectionLost), errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return errLost
	}
	return err
}

// input is a reader of r that stops waiting when ctx ends. The read goes on
// then, into buf, so r must not be used again.
type input struct {
	ctx context.Context
	r   io.Reader
	buf []byte
}

func (in *input) Read(p []byte) (int, error) {
	if in.ctx.Err() != nil {
		return 0, context.Cause(in.ctx)
	}
	if in.buf == nil {
		in.buf = make([]byte, 256<<10)
	}
	buf := in.buf[:min(len(p), len(in.buf))]
	type result struct {
		n   int
		err error
	}
	c := make(chan result, 1)
	go func() {
		n, err := in.r.Read(buf)
		c <- result{n, err}
	}()
	select {
	case <-in.ctx.Done():
		return 0, context.Cause(in.ctx)
	case r := <-c:
		return copy(p, buf[:r.n]), r.err
	}
}
