package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/redis/go-redis/v9"

	"runnel.stream/runnel/rills/internal/rilltest"
)

// scripted is a server that answers each command as reply says; "" is +OK.
// It answers HELLO and PING itself.
func scripted(t *testing.T, reply func(w io.Writer, args []string) string) string {
	t.Helper()
	return scriptedConns(t, func(_ int, w io.Writer, args []string) string {
		switch args[0] {
		case "HELLO":
			return "-ERR unknown command\r\n"
		case "PING":
			return "+PONG\r\n"
		}
		return reply(w, args)
	})
}

// scriptedConns is scripted for all commands; reply gets the number of the
// connection too, from 1.
func scriptedConns(t *testing.T, reply func(conn int, w io.Writer, args []string) string) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	t.Cleanup(func() { l.Close() })
	go func() {
		for id := 1; ; id++ {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				br := bufio.NewReader(c)
				number := func() (int, error) {
					s, err := br.ReadString('\n')
					if err != nil {
						return 0, err
					}
					return strconv.Atoi(strings.TrimSpace(s[1:]))
				}
				for {
					n, err := number()
					if err != nil {
						return
					}
					args := make([]string, n)
					for i := range args {
						size, err := number()
						if err != nil {
							return
						}
						b := make([]byte, size+2)
						if _, err := io.ReadFull(br, b); err != nil {
							return
						}
						args[i] = string(b[:size])
					}
					args[0] = strings.ToUpper(args[0])
					out := reply(id, c, args)
					if out == "" {
						out = "+OK\r\n"
					}
					if _, err := io.WriteString(c, out); err != nil {
						return
					}
				}
			}()
		}
	}()
	return l.Addr().String()
}

// allocated is how many bytes do takes from the heap, freed or not.
func allocated(do func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	do()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// A server's answer is refused by the length it names, before there is room
// made for it.
func TestAnswerTooLarge(t *testing.T) {
	for name, c := range map[string]struct{ kind, answer string }{
		"string":     {"string", "$500000000\r\n"},
		"longest":    {"string", "$9223372036854775807\r\n"},
		"list":       {"list", "*400000000\r\n"},
		"item":       {"list", "*1\r\n$500000000\r\n"},
		"many items": {"list", "*2000000\r\n" + strings.Repeat("$8\r\nxxxxxxxx\r\n", 1_000_000)},
	} {
		t.Run(name, func(t *testing.T) {
			addr := scripted(t, func(_ io.Writer, args []string) string {
				switch args[0] {
				case "TYPE":
					return "+" + c.kind + "\r\n"
				case "PTTL":
					return ":-1\r\n"
				}
				return c.answer
			})
			n := allocated(func() {
				do(t, fmt.Sprintf(`{"mode":"get","host":%q,"key":"{{k}}"}`, addr), `{"k":"big"}`).
					fails(t, `the value of the key "big" is larger than 1048576 bytes (maxValueBytes)`)
			})
			if n > 100<<20 {
				t.Errorf("it took %d MB", n>>20)
			}
		})
	}
}

// Lengths are followed however the answer is cut into reads.
func TestGuardFollowsAnyCut(t *testing.T) {
	answer := "*3\r\n$5\r\n$9\r\n*\r\n$-1\r\n+$999\r\n:12\r\n$0\r\n\r\n-ERR *9999\r\n"
	for size := 1; size <= len(answer); size++ {
		g := &guard{}
		g.allow(int64(len(answer)))
		c := &guardedConn{Conn: pieceConn{strings.NewReader(answer), size}, g: g}
		if b, err := io.ReadAll(c); err != nil || string(b) != answer {
			t.Fatalf("reads of %d: %q, %v", size, b, err)
		}
		g.allow(int64(len(answer)))
		c = &guardedConn{Conn: pieceConn{strings.NewReader(answer + "$1000\r\n"), size}, g: g}
		if _, err := io.ReadAll(c); !errors.Is(err, errTooLarge) || g.err() == nil {
			t.Fatalf("reads of %d: %v, want too large", size, err)
		}
	}
}

type pieceConn struct {
	io.Reader
	size int
}

func (c pieceConn) Read(p []byte) (int, error)     { return c.Reader.Read(p[:min(len(p), c.size)]) }
func (pieceConn) Write(p []byte) (int, error)      { return len(p), nil }
func (pieceConn) Close() error                     { return nil }
func (pieceConn) LocalAddr() net.Addr              { return nil }
func (pieceConn) RemoteAddr() net.Addr             { return nil }
func (pieceConn) SetDeadline(time.Time) error      { return nil }
func (pieceConn) SetReadDeadline(time.Time) error  { return nil }
func (pieceConn) SetWriteDeadline(time.Time) error { return nil }

// heapPeak is by how much the heap grew at most while do ran.
func heapPeak(do func()) int64 {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	base := int64(m.HeapAlloc)
	var peak atomic.Int64
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			var m runtime.MemStats
			runtime.ReadMemStats(&m)
			peak.Store(max(peak.Load(), int64(m.HeapAlloc)-base))
			select {
			case <-stop:
				return
			case <-time.After(2 * time.Millisecond):
			}
		}
	}()
	do()
	close(stop)
	<-done
	return peak.Load()
}

// The input is not held, whatever its size.
func TestInputIsNotHeld(t *testing.T) {
	addr := scripted(t, func(io.Writer, []string) string { return ":1\r\n" })
	row := `{"k":"` + strings.Repeat("x", 1000) + `","list":[` + strings.Repeat("1,", 50_000) + "1]}\n" // 100 kB
	const rows = 400                                                                                    // 40 MB
	in, inW := io.Pipe()
	go func() {
		for range rows {
			_, _ = io.WriteString(inW, row)
		}
		inW.Close()
	}()
	var errb rilltest.Buffer
	peak := heapPeak(func() {
		cfg := fmt.Sprintf(`{"mode":"push","host":%q,"key":"{{k}}","batchSize":10000}`, addr)
		if code := start(context.Background(), t, cfg, "", in, io.Discard, &errb); code != 0 {
			t.Error(errb.String())
		}
	})
	if peak > 32<<20 {
		t.Errorf("the heap grew by %d MB", peak>>20)
	}
}

// A request whose answer is lost is not sent again: the server may have done
// it.
func TestNoSecondPush(t *testing.T) {
	var pushes atomic.Int32
	addr := scripted(t, func(w io.Writer, args []string) string {
		if args[0] == "RPUSH" {
			pushes.Add(1)
			w.(net.Conn).Close()
		}
		return ""
	})
	do(t, fmt.Sprintf(`{"mode":"push","host":%q,"key":"k"}`, addr), `{"a":1}`).fails(t, "lines 1 to 1, of which some may have been done: the server closed the connection")
	if n := pushes.Load(); n != 1 {
		t.Errorf("%d pushes", n)
	}
}

// What a server's error quotes can be a value.
func TestServerErrorsAreMasked(t *testing.T) {
	for answer, want := range map[string]string{
		"-ERR unknown command 'RPUSH', with args beginning with: 'k' '" + payload + "' ": "line 1: ERR unknown command (the server is too old",
		"-ERR bad value \"it's " + payload + "\" here":                                   "line 1: the server answered the error ERR; its text is not shown",
		"-ERR bad value '" + payload:                                                     "the server answered the error ERR",
		"-CUSTOM " + payload:                                                             "the server answered the error CUSTOM",
		"-" + payload + "-x":                                                             "an error without a code",
		"-NOPERM No permissions to access the '" + payload + "' key":                     "line 1: NOPERM (the user's ACL does not allow",
		"-MOVED 1 10.0.0.1:7000":                                                         "does not support",
		"-READONLY You can't write against a read only replica.":                         "use the primary's address",
	} {
		addr := scripted(t, func(io.Writer, []string) string { return answer + "\r\n" })
		do(t, fmt.Sprintf(`{"mode":"push","host":%q,"key":"k"}`, addr), `{"a":1}`).fails(t, want)
	}
}

func TestClusterIsRefused(t *testing.T) {
	addr := scripted(t, func(_ io.Writer, args []string) string {
		if args[0] == "INFO" {
			return "$30\r\n# Cluster\r\ncluster_enabled:1\r\n\r\n"
		}
		return ""
	})
	do(t, fmt.Sprintf(`{"mode":"scan","host":%q,"match":"*"}`, addr), "").fails(t, "a node of a Redis cluster")
}

// A server that has just started is waited for.
func TestServerIsLoading(t *testing.T) {
	m := miniredis.RunT(t)
	m.SetError("LOADING Redis is loading the dataset in memory")
	do(t, conf(m, modeDelete, `,"key":"k","connectTimeoutMs":300`), "").fails(t, "still loading its data")
	time.AfterFunc(300*time.Millisecond, func() { m.SetError("") })
	do(t, conf(m, modeDelete, `,"key":"k"`), "").gives(t, "")
}

// SCAN may name a key twice, and a key may go before it is read.
func TestScanRepeatsAndGoneKeys(t *testing.T) {
	addr := scripted(t, func(_ io.Writer, args []string) string {
		switch {
		case args[0] == "SCAN" && args[1] == "0":
			return "*2\r\n$1\r\n7\r\n*2\r\n$1\r\na\r\n$1\r\na\r\n"
		case args[0] == "SCAN":
			return "*2\r\n$1\r\n0\r\n*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n"
		case args[0] == "TYPE" && args[1] == "b":
			return "+none\r\n"
		case args[0] == "TYPE":
			return "+string\r\n"
		case args[0] == "PTTL":
			return ":-1\r\n"
		case args[0] == "GETRANGE" && args[1] == "a":
			return "$1\r\nv\r\n"
		case args[0] == "GETRANGE":
			return "$0\r\n\r\n"
		case args[0] == "EXISTS" && args[1] == "a":
			return ":1\r\n"
		case args[0] == "EXISTS":
			return ":0\r\n"
		}
		return ""
	})
	do(t, fmt.Sprintf(`{"mode":"scan","host":%q,"match":"*","maxKeys":3}`, addr), "").
		gives(t, `{"key":"a","type":"string","ttlMs":null,"value":"v"}`+"\n", "read 1 keys")
}

// Another client takes items between the look at them and the pop: what was
// popped counts, and an item that is no row goes back.
func TestPopWithOtherConsumers(t *testing.T) {
	m := miniredis.RunT(t)
	push(t, m, "q", "1", "2", "3", payload, "5")
	var once atomic.Bool
	m.Server().SetPreHook(func(_ *server.Peer, cmd string, _ ...string) bool {
		if strings.EqualFold(cmd, "LPOP") && once.CompareAndSwap(false, true) {
			_, _ = m.Lpop("q")
		}
		return false
	})
	r := do(t, conf(m, modePop, `,"key":"q","maxItems":9,"batchSize":3,"valueFormat":"json"`), "")
	r.fails(t, "which was put back, is not valid JSON", "2 items were taken")
	if want := `{"key":"q","value":2}` + "\n" + `{"key":"q","value":3}` + "\n"; r.out != want {
		t.Errorf("rows %s", r.out)
	}
	wantList(t, m, "q", payload, "5")
}

// A stop during the pop waits for its answer, so that the items get out.
func TestStopDuringThePop(t *testing.T) {
	m := miniredis.RunT(t)
	push(t, m, "q", "1", "2", "3")
	ctx, cancel := context.WithCancel(context.Background())
	m.Server().SetPreHook(func(_ *server.Peer, cmd string, _ ...string) bool {
		if strings.EqualFold(cmd, "LPOP") {
			cancel()
			time.Sleep(200 * time.Millisecond)
		}
		return false
	})
	var out, errb rilltest.Buffer
	code := start(ctx, t, conf(m, modePop, `,"key":"q","maxItems":9,"batchSize":2`), "", strings.NewReader(""), &out, &errb)
	if n := strings.Count(out.String(), "\n"); code != 0 || n != 2 {
		t.Errorf("exit %d, %d rows, want 2: %s", code, n, errb.String())
	}
	wantList(t, m, "q", "3")

	// But not for ever.
	push(t, m, "slow", "1")
	ctx, cancel = context.WithCancel(context.Background())
	m.Server().SetPreHook(func(_ *server.Peer, cmd string, _ ...string) bool {
		if strings.EqualFold(cmd, "LPOP") {
			cancel()
			time.Sleep(3 * time.Second)
		}
		return false
	})
	begin := time.Now()
	code = start(ctx, t, conf(m, modePop, `,"key":"slow","maxItems":9`), "", strings.NewReader(""), &out, &errb)
	if d := time.Since(begin); code != 0 || d > 2800*time.Millisecond {
		t.Errorf("exit %d after %v", code, d)
	}
}

// The client's own limits of the list's batches do not depend on the order.
func TestPopLargeItems(t *testing.T) {
	m := miniredis.RunT(t)
	var want int
	for i := range 30 {
		push(t, m, "q", strings.Repeat(string(rune('a'+i%26)), 1<<20))
		want++
	}
	r := do(t, conf(m, modePop, `,"key":"q","maxItems":100`), "")
	if n := strings.Count(r.out, "\n"); r.code != 0 || n != want {
		t.Errorf("exit %d, %d rows, want %d: %s", r.code, n, want, r.err)
	}
}

func TestCodeOfAnswers(t *testing.T) {
	if code(redis.Nil) != "" || code(io.EOF) != "" {
		t.Error("an error without a code has one")
	}
}
