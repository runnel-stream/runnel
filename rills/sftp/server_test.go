package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"encoding/pem"
	"errors"
	"io"
	"maps"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pkg/sftp"
	"golang.org/x/crypto/ssh"

	"runnel.stream/runnel/rills/internal/rilltest"
)

// Sentinels: none of them may be in a log.
const (
	password   = `s3cr3t  p@ss/"w0rd'\%`
	passphrase = `pa55phrase "sentinel"`
)

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// server is an SSH server with SFTP over a temporary directory, which is
// the login directory.
type server struct {
	dir    string
	port   int
	host   ssh.Signer // the ed25519 host key
	logins atomic.Int32
	dials  atomic.Int32 // connections accepted
	frozen atomic.Bool  // answers nothing more

	mu    sync.Mutex
	conns []net.Conn
}

type serverOpts struct {
	userKey    ssh.PublicKey // accepted beside the password
	noPassword bool
	keyboard   bool // the password as a question only
	hostKeys   []ssh.Signer
	kex        []string
}

func newKey(t testing.TB) ssh.Signer {
	t.Helper()
	_, k, err := ed25519.GenerateKey(rand.Reader)
	must(t, err)
	s, err := ssh.NewSignerFromKey(k)
	must(t, err)
	return s
}

func newServer(t testing.TB, o serverOpts) *server {
	t.Helper()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	must(t, err)
	s := &server{dir: dir}
	c := &ssh.ServerConfig{}
	c.KeyExchanges = o.kex
	checkPassword := func(got string) (*ssh.Permissions, error) {
		s.logins.Add(1)
		if got == password {
			return nil, nil
		}
		return nil, errors.New("no")
	}
	if !o.noPassword && !o.keyboard {
		c.PasswordCallback = func(_ ssh.ConnMetadata, p []byte) (*ssh.Permissions, error) { return checkPassword(string(p)) }
	}
	if o.keyboard {
		c.KeyboardInteractiveCallback = func(_ ssh.ConnMetadata, ask ssh.KeyboardInteractiveChallenge) (*ssh.Permissions, error) {
			a, err := ask("", "", []string{"Password: "}, []bool{false})
			if err != nil {
				return nil, err
			}
			return checkPassword(a[0])
		}
	}
	if o.userKey != nil {
		c.PublicKeyCallback = func(_ ssh.ConnMetadata, k ssh.PublicKey) (*ssh.Permissions, error) {
			s.logins.Add(1)
			if bytes.Equal(k.Marshal(), o.userKey.Marshal()) {
				return nil, nil
			}
			return nil, errors.New("no")
		}
	}
	if o.hostKeys == nil {
		o.hostKeys = []ssh.Signer{newKey(t)}
	}
	s.host = o.hostKeys[0]
	for _, k := range o.hostKeys {
		c.AddHostKey(k)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	s.port = l.Addr().(*net.TCPAddr).Port
	t.Cleanup(func() { l.Close(); s.drop() })
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			s.dials.Add(1)
			s.mu.Lock()
			s.conns = append(s.conns, conn)
			s.mu.Unlock()
			go s.serve(conn, c)
		}
	}()
	return s
}

// drop cuts every connection.
func (s *server) drop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.conns {
		c.Close()
	}
}

func (s *server) serve(conn net.Conn, c *ssh.ServerConfig) {
	defer conn.Close()
	_, chans, reqs, err := ssh.NewServerConn(conn, c)
	if err != nil {
		return
	}
	go func() {
		for r := range reqs {
			if r.WantReply && !s.frozen.Load() {
				_ = r.Reply(false, nil)
			}
		}
	}()
	for nc := range chans {
		ch, creqs, err := nc.Accept()
		if err != nil {
			return
		}
		go func() {
			for r := range creqs {
				_ = r.Reply(r.Type == "subsystem", nil)
			}
		}()
		go func() {
			defer ch.Close()
			srv, err := sftp.NewServer(ch, sftp.WithServerWorkingDirectory(s.dir))
			if err == nil {
				_ = srv.Serve()
			}
		}()
	}
}

// put writes a file of the server.
func (s *server) put(t testing.TB, name, content string) {
	t.Helper()
	p := filepath.Join(s.dir, name)
	must(t, os.MkdirAll(filepath.Dir(p), 0o755))
	must(t, os.WriteFile(p, []byte(content), 0o644))
}

// get reads a file of the server; "<none>" when there is none.
func (s *server) get(t testing.TB, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(s.dir, name))
	if errors.Is(err, os.ErrNotExist) {
		return "<none>"
	}
	must(t, err)
	return string(b)
}

// temps are the temporary files anywhere on the server.
func (s *server) temps(t testing.TB) []string {
	t.Helper()
	var found []string
	must(t, filepath.WalkDir(s.dir, func(p string, _ os.DirEntry, err error) error {
		if strings.Contains(p, "runnel-tmp") {
			found = append(found, p)
		}
		return err
	}))
	return found
}

func (s *server) hostLine() string {
	return strings.TrimSpace(string(ssh.MarshalAuthorizedKey(s.host.PublicKey())))
}

// conn is the connection's part of the config. The host key is the
// credential's.
func (s *server) conn() string {
	return `"host":"127.0.0.1","port":` + strconv.Itoa(s.port) + `,"user":"partner","credential":"box",`
}

// creds makes the credential box with the given keys, for the test servers.
func creds(t testing.TB, files map[string]string) string {
	t.Helper()
	all := map[string]string{"hosts": "127.0.0.1"}
	maps.Copy(all, files)
	return rawCreds(t, all)
}

// rawCreds makes the credential box with the given keys and no others.
func rawCreds(t testing.TB, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	must(t, os.Mkdir(filepath.Join(dir, "box"), 0o755))
	for k, v := range files {
		must(t, os.WriteFile(filepath.Join(dir, "box", k), []byte(v), 0o600))
	}
	return dir
}

// withPassword makes the credential box with the password and s's key.
func (s *server) withPassword(t testing.TB) string {
	return s.creds(t, map[string]string{"password": password + "\n"})
}

// creds makes the credential box with the given keys and s's key.
func (s *server) creds(t testing.TB, files map[string]string) string {
	all := map[string]string{"knownHosts": s.hostLine()}
	maps.Copy(all, files)
	return creds(t, all)
}

func testOptions(t testing.TB, dir, cfg string) options {
	return options{configPath: rilltest.Config(t, cfg), credentialsDir: dir,
		keepAlive: time.Minute, keepAliveTimeout: time.Minute, stopGrace: 5 * time.Second}
}

// exec runs the rill and checks that its log holds no secret.
func exec(t testing.TB, dir, cfg, in string) (code int, out, log string) {
	t.Helper()
	var o, e bytes.Buffer
	code = run(context.Background(), testOptions(t, dir, cfg), strings.NewReader(in), &o, &e)
	noSecrets(t, e.String())
	return code, o.String(), e.String()
}

func noSecrets(t testing.TB, log string) {
	t.Helper()
	for _, s := range []string{password, strings.Join(strings.Fields(password), " "), passphrase, "s3cr3t", "pa55phrase"} {
		if strings.Contains(log, s) {
			t.Errorf("the log holds %q: %s", s, log)
		}
	}
}

func wantFail(t testing.TB, code int, out, log string, want ...string) {
	t.Helper()
	if code != 1 {
		t.Errorf("exit %d, output %q, want 1: %s", code, out, log)
	}
	wantLog(t, log, want...)
}

func wantLog(t testing.TB, log string, want ...string) {
	t.Helper()
	for _, w := range want {
		if !strings.Contains(log, w) {
			t.Errorf("the log has no %q: %s", w, log)
		}
	}
}

func opensshKey(t testing.TB, key any, phrase string) string {
	t.Helper()
	var b *pem.Block
	var err error
	if phrase == "" {
		b, err = ssh.MarshalPrivateKey(key, "test")
	} else {
		b, err = ssh.MarshalPrivateKeyWithPassphrase(key, "test", []byte(phrase))
	}
	must(t, err)
	return string(pem.EncodeToMemory(b))
}

func rsaKey(t testing.TB) (*rsa.PrivateKey, ssh.Signer) {
	t.Helper()
	k, err := rsa.GenerateKey(rand.Reader, 2048)
	must(t, err)
	s, err := ssh.NewSignerFromKey(k)
	must(t, err)
	return k, s
}

func ecdsaSigner(t testing.TB) ssh.Signer {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	must(t, err)
	s, err := ssh.NewSignerFromKey(k)
	must(t, err)
	return s
}

// eventually waits until f holds.
func eventually(t testing.TB, what string, f func() bool) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); !f(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("never happened: %s", what)
		}
	}
}

// slow runs the rill in the background with an input the test writes.
type slow struct {
	in   *io.PipeWriter
	out  rilltest.Buffer
	log  rilltest.Buffer
	stop context.CancelFunc
	code chan int
}

func start(t testing.TB, o options) *slow {
	pr, pw := io.Pipe()
	ctx, stop := context.WithCancel(context.Background())
	s := &slow{in: pw, stop: stop, code: make(chan int, 1)}
	go func() { s.code <- run(ctx, o, pr, &s.out, &s.log) }()
	t.Cleanup(func() { stop(); pw.Close() })
	return s
}

func (s *slow) wait(t testing.TB) int {
	t.Helper()
	select {
	case c := <-s.code:
		return c
	case <-time.After(15 * time.Second):
		t.Fatalf("still running: %s", s.log.String())
		return -1
	}
}
