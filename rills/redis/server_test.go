package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"

	"runnel.stream/runnel/rills/internal/rilltest"
)

// configs are a config for each mode, and one with hashes that expire,
// without its host.
var configs = map[string]string{
	"scan":        `"mode":"scan","match":"*"`,
	"scan keys":   `"mode":"scan","match":"*","values":false`,
	"get":         `"mode":"get","key":"{{k}}","batchSize":1`,
	"set":         `"mode":"set","key":"{{k}}","batchSize":1`,
	"hash":        `"mode":"set","key":"{{k}}","batchSize":1,"hashFields":true`,
	"hash expire": `"mode":"set","key":"{{k}}","batchSize":1,"hashFields":true,"ttlSeconds":9`,
	"delete":      `"mode":"delete","key":"{{k}}","batchSize":1`,
	"publish":     `"mode":"publish","channel":"{{k}}","batchSize":1`,
	"push":        `"mode":"push","key":"{{k}}","batchSize":1`,
	"pop":         `"mode":"pop","key":"q","maxItems":9,"batchSize":1`,
}

// answers is a small server with the keys a and b, and a list q of three.
func answers() func(args []string) string {
	left := 3
	multi := 0
	return func(args []string) string {
		if multi > 0 && args[0] != "EXEC" {
			multi++
			return "+QUEUED\r\n"
		}
		switch args[0] {
		case "HELLO":
			return "-ERR unknown command\r\n"
		case "PING":
			return "+PONG\r\n"
		case "INFO":
			return "$0\r\n\r\n"
		case "SCAN":
			if args[1] == "0" {
				return "*2\r\n$1\r\n7\r\n*1\r\n$1\r\na\r\n"
			}
			return "*2\r\n$1\r\n0\r\n*1\r\n$1\r\nb\r\n"
		case "TYPE":
			return "+string\r\n"
		case "PTTL":
			return ":-1\r\n"
		case "GETRANGE":
			return "$1\r\nv\r\n"
		case "EXISTS", "UNLINK", "PUBLISH", "RPUSH", "HSET":
			return ":1\r\n"
		case "LRANGE":
			if left == 0 {
				return "*0\r\n"
			}
			return "*1\r\n$1\r\nx\r\n"
		case "LPOP":
			left--
			return "*1\r\n$1\r\nx\r\n"
		case "MULTI":
			multi = 1
		case "EXEC":
			n := multi - 1
			multi = 0
			return "*" + strconv.Itoa(n) + "\r\n" + strings.Repeat(":1\r\n", n)
		}
		return ""
	}
}

// When a connection is made again and the server refuses the login or the
// database, the node fails: no command was done.
func TestReconnectRefused(t *testing.T) {
	const in = `{"k":"a"}` + "\n" + `{"k":"b"}` + "\n" + `{"k":"c"}` + "\n"
	for name, cfg := range configs {
		for refused, more := range map[string]string{"AUTH": `,"credential":"box","allowPlaintextAuth":true`, "SELECT": `,"db":2`} {
			t.Run(name+" "+refused, func(t *testing.T) {
				// Every request makes a connection of its own. The last of the
				// first good ones differs, so that each request is met.
				try := func(good int) result {
					reply := answers()
					addr := scriptedConns(t, func(conn int, _ io.Writer, args []string) string {
						if args[0] == refused && conn > good {
							return "-WRONGPASS " + payload + "\r\n"
						}
						if name == "hash expire" && args[0] == "TYPE" {
							return "+hash\r\n"
						}
						return reply(args)
					})
					o := testOptions(t, fmt.Sprintf(`{%s,"host":%q%s}`, cfg, addr, more),
						creds(t, map[string]string{"password": secret, "hosts": addr, "allowPlaintext": "true"}))
					o.idle = 1
					var out, errb rilltest.Buffer
					code := run(context.Background(), o, strings.NewReader(in), &out, &errb)
					return result{code, out.String(), errb.String()}
				}
				whole := try(1000)
				if whole.code != 0 || whole.out == "" {
					t.Fatalf("exit %d, rows %q, %s", whole.code, whole.out, whole.err)
				}
				good := 1
				for ; ; good++ {
					r := try(good)
					if r.code == 0 {
						if r.out != whole.out {
							t.Errorf("%d good connections: success with the rows %q, want %q", good, r.out, whole.out)
						}
						break
					}
					r.fails(t, "connecting again: WRONGPASS")
					if strings.Contains(r.err, payload) {
						t.Errorf("the log has the server's text: %s", r.err)
					}
				}
				if good < 3 {
					t.Errorf("only %d connections were made", good)
				}
			})
		}
	}
}

// A connection without TLS that the server closed is seen before it is used.
func TestServerClosesIdleConnection(t *testing.T) {
	var conns atomic.Int32
	closed := make(chan struct{}, 9)
	addr := scriptedConns(t, func(conn int, w io.Writer, args []string) string {
		conns.Store(int32(conn))
		if args[0] == "SET" {
			_, _ = io.WriteString(w, "+OK\r\n")
			w.(net.Conn).Close()
			closed <- struct{}{}
		}
		return answers()(args)
	})
	in, inW := io.Pipe()
	go func() {
		for range 3 {
			_, _ = io.WriteString(inW, `{"k":"a"}`+"\n")
			<-closed
			time.Sleep(50 * time.Millisecond)
		}
		inW.Close()
	}()
	var out, errb rilltest.Buffer
	code := start(context.Background(), t, fmt.Sprintf(`{"mode":"set","key":"{{k}}","host":%q}`, addr), "", in, &out, &errb)
	if code != 0 || strings.Count(out.String(), "\n") != 3 || conns.Load() < 3 {
		t.Errorf("exit %d, %d connections, %s", code, conns.Load(), errb.String())
	}
}

// A key of another type is not touched, and nor are the others of its batch.
func TestHashLeavesOtherTypes(t *testing.T) {
	m := miniredis.RunT(t)
	must(t, m.Set("b", "precious"))
	cfg := conf(m, modeSet, `,"key":"{{k}}","hashFields":true,"ttlSeconds":60`)
	in := `{"k":"a"}` + "\n" + `{"k":"b"}` + "\n"
	do(t, cfg, in).fails(t, `line 2: WRONGTYPE: the key "b"`, "no row of lines 1 to 2 was done")
	if d := m.TTL("b"); d != 0 || m.Exists("a") {
		t.Errorf("ttl %v, a is there: %v", d, m.Exists("a"))
	}

	// Another client puts a value there after the type was read.
	m.Del("b")
	var once atomic.Bool
	m.Server().SetPreHook(func(_ *server.Peer, cmd string, _ ...string) bool {
		if strings.EqualFold(cmd, "MULTI") && once.CompareAndSwap(false, true) {
			_ = m.Set("b", "precious")
		}
		return false
	})
	do(t, cfg, in).fails(t, `line 2: WRONGTYPE: the key "b"`)
	if d := m.TTL("b"); d != 0 || m.Exists("a") {
		t.Errorf("after a change: ttl %v, a is there: %v", d, m.Exists("a"))
	}

	// It starts over after a change that does no harm, but not for ever.
	m.Del("b")
	once.Store(false)
	m.Server().SetPreHook(func(_ *server.Peer, cmd string, _ ...string) bool {
		if strings.EqualFold(cmd, "MULTI") && once.CompareAndSwap(false, true) {
			m.HSet("b", "other", "1")
		}
		return false
	})
	do(t, cfg, in).gives(t, in)
	if m.TTL("a") != time.Minute || m.TTL("b") != time.Minute || m.HGet("b", "k") != "b" || m.HGet("b", "other") != "1" {
		t.Errorf("ttls %v and %v", m.TTL("a"), m.TTL("b"))
	}
	m.Server().SetPreHook(func(_ *server.Peer, cmd string, _ ...string) bool {
		if strings.EqualFold(cmd, "MULTI") {
			m.HSet("b", "other", "1")
		}
		return false
	})
	do(t, cfg, in).fails(t, "other clients changed their keys")
}

// answered is get of keys of a type whose value the server answers so.
func answered(t *testing.T, kind, answer, more, in string) result {
	t.Helper()
	addr := scripted(t, func(_ io.Writer, args []string) string {
		switch args[0] {
		case "TYPE":
			return "+" + kind + "\r\n"
		case "PTTL":
			return ":-1\r\n"
		case "EXISTS":
			return ":1\r\n"
		}
		return answer
	})
	return do(t, fmt.Sprintf(`{"mode":"get","host":%q,"key":"{{k}}"%s}`, addr, more), in)
}

// Answers that a client of version 2 must not get are refused before the
// client itself sees them.
func TestAnswerNotOfTheProtocol(t *testing.T) {
	for name, c := range map[string]struct{ kind, answer string }{
		"no length":             {"string", "$x\r\n"},
		"negative":              {"string", "$-2\r\n"},
		"zeros before a string": {"string", "$" + strings.Repeat("0", 23) + "500000000\r\nabc"},
		"zeros before an array": {"list", "*" + strings.Repeat("0", 23) + "9000000000000000000\r\n"},
		"attributes":            {"string", strings.Repeat("|0\r\n", 1_000_000)},
		"nested in one":         {"string", "|1\r\n" + strings.Repeat("*1\r\n", 1_000_000)},
		"nested arrays":         {"list", strings.Repeat("*1\r\n", 1_000_000)},
		"long error":            {"string", "!500000000\r\n"},
		"map":                   {"hash", "%1\r\n$1\r\na\r\n$1\r\nb\r\n"},
		"empty line":            {"string", "\r\n"},
	} {
		t.Run(name, func(t *testing.T) {
			n := allocated(func() {
				answered(t, c.kind, c.answer, "", `{"k":"a"}`).fails(t, "the server's answer is not one a Redis server gives")
			})
			if n > 100<<20 {
				t.Errorf("it took %d MB", n>>20)
			}
		})
	}
}

// Many small answers cannot announce more than one large one.
func TestManyArraysAnnounced(t *testing.T) {
	n := allocated(func() {
		r := answered(t, "list", "*1300000\r\n-E x\r\n", `,"batchSize":10000`, strings.Repeat(`{"k":"a"}`+"\n", 2000))
		if r.code != 1 {
			t.Errorf("exit %d", r.code)
		}
	})
	// Each time the batch is halved there may be one such array.
	if n > 500<<20 {
		t.Errorf("it took %d MB", n>>20)
	}
}

func TestPopSaysWhatMayBeLost(t *testing.T) {
	for name, more := range map[string]string{"stop": "", "timeout": `,"timeoutMs":300`} {
		t.Run(name, func(t *testing.T) {
			m := miniredis.RunT(t)
			push(t, m, "q", "1", "2", "3", "4", "5")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var pops atomic.Int32
			m.Server().SetPreHook(func(_ *server.Peer, cmd string, _ ...string) bool {
				if strings.EqualFold(cmd, "LPOP") && pops.Add(1) == 2 {
					if name == "stop" {
						cancel()
					}
					time.Sleep(1800 * time.Millisecond)
				}
				return false
			})
			var out, errb rilltest.Buffer
			code := start(ctx, t, conf(m, modePop, `,"key":"q","maxItems":9,"batchSize":2`+more), "", strings.NewReader(""), &out, &errb)
			if want := map[string]int{"stop": 0, "timeout": 1}[name]; code != want {
				t.Errorf("exit %d, want %d", code, want)
			}
			result{code, "", errb.String()}.logs(t, "; 2 items were taken from the list before and are no longer in it; up to 2 more items may have been taken from the list and lost")
		})
	}
	// Once they are written, nothing is in doubt.
	m := miniredis.RunT(t)
	push(t, m, "q", "1", payload)
	r := do(t, conf(m, modePop, `,"key":"q","maxItems":9,"valueFormat":"json"`), "")
	r.fails(t, "; 1 items were taken")
	if strings.Contains(r.err, "may have been") {
		t.Error(r.err)
	}
}

// A key goes before its value is read and is back before EXISTS.
func TestValueComesBack(t *testing.T) {
	m := miniredis.RunT(t)
	must(t, m.Set("k", "old"))
	must(t, m.Set("empty", ""))
	do(t, conf(m, modeGet, `,"key":"empty"`), `{}`).gives(t, `{"value":""}`+"\n")
	m.Server().SetPreHook(func(_ *server.Peer, cmd string, _ ...string) bool {
		switch strings.ToUpper(cmd) {
		case "GETRANGE":
			m.Del("k")
		case "EXISTS":
			_ = m.Set("k", "new")
		}
		return false
	})
	do(t, conf(m, modeGet, `,"key":"k"`), `{}`).gives(t, `{"value":"new"}`+"\n")
}

func TestFailureNamesTheBatch(t *testing.T) {
	m := miniredis.RunT(t)
	must(t, m.Set("b", "text"))
	do(t, conf(m, modePush, `,"key":"{{k}}"`), `{"k":"a"}`+"\n"+`{"k":"b"}`+"\n"+`{"k":"c"}`).
		fails(t, "line 2: WRONGTYPE", "the other rows of lines 1 to 3 may have been done")
	if r := do(t, conf(m, modePush, `,"key":"b"`), `{}`); strings.Contains(r.err, "other rows") {
		t.Error(r.err)
	}
}

func TestScanLongKeys(t *testing.T) {
	const keys = 1000
	name := func(i int) string { return fmt.Sprintf("%04d", i) + strings.Repeat("k", 20_000) }
	addr := scripted(t, func(_ io.Writer, args []string) string {
		switch args[0] {
		case "SCAN": // the cursor is the number of the next key
			at, _ := strconv.Atoi(args[1])
			count, _ := strconv.Atoi(args[slices.Index(args, "count")+1])
			end := min(at+count, keys)
			var b strings.Builder
			next := strconv.Itoa(end % keys)
			fmt.Fprintf(&b, "*2\r\n$%d\r\n%s\r\n*%d\r\n", len(next), next, end-at)
			for i := at; i < end; i++ {
				fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(name(i)), name(i))
			}
			return b.String()
		case "TYPE":
			return "+string\r\n"
		case "PTTL":
			return ":-1\r\n"
		}
		return "$0\r\n\r\n"
	})
	r := do(t, fmt.Sprintf(`{"mode":"scan","host":%q,"match":"*","values":false}`, addr), "")
	r.logs(t, "read 1000 keys")
	for i := range keys {
		if !strings.Contains(r.out, `"`+name(i)[:20]) {
			t.Fatalf("the key %d is missing", i)
		}
	}
}

// A server whose SCAN never comes to its end.
func TestScanWithoutEnd(t *testing.T) {
	addr := scripted(t, func(_ io.Writer, args []string) string {
		if args[0] == "SCAN" {
			return "*2\r\n$1\r\n7\r\n*0\r\n"
		}
		return "$0\r\n\r\n"
	})
	do(t, fmt.Sprintf(`{"mode":"scan","host":%q,"match":"*"}`, addr), "").fails(t, "the server gave no new key 1001 times in a row")
}

func TestScanLongTTL(t *testing.T) {
	addr := scripted(t, func(_ io.Writer, args []string) string {
		switch args[0] {
		case "SCAN":
			return "*2\r\n$1\r\n0\r\n*1\r\n$1\r\na\r\n"
		case "TYPE":
			return "+string\r\n"
		case "PTTL":
			return ":20000000000000\r\n"
		}
		return "$0\r\n\r\n"
	})
	do(t, fmt.Sprintf(`{"mode":"scan","host":%q,"match":"*","values":false}`, addr), "").
		gives(t, `{"key":"a","type":"string","ttlMs":20000000000000}`+"\n")
}

func TestScores(t *testing.T) {
	for score, want := range map[string]string{"1\n": `"1\n"`, " 1": `" 1"`, "true": `"true"`, "-inf": `"-inf"`, "01": `"01"`, "-1.5e+20": `-1.5e+20`, "3": `3`} {
		answered(t, "zset", fmt.Sprintf("*2\r\n$1\r\nm\r\n$%d\r\n%s\r\n", len(score), score), "", `{"k":"a"}`).
			gives(t, `{"k":"a","value":[{"member":"m","score":`+want+`}]}`+"\n")
	}
}

// A secret that a key is cut in is taken out whole.
func TestSecretAtTheCutOfAKey(t *testing.T) {
	m := miniredis.RunT(t)
	m.RequireAuth(secret)
	dir := creds(t, map[string]string{"password": secret, "hosts": m.Addr(), "allowPlaintext": "true"})
	for _, before := range []int{190, 194, 198} {
		key := strings.Repeat("x", before) + secret + strings.Repeat("y", 100)
		r := doWith(t, conf(m, modeGet, fmt.Sprintf(`,"key":%q,"onMissing":"fail","credential":"box","allowPlaintextAuth":true`, key)), dir, `{}`)
		r.fails(t, `there is no key "xxx`, "(onMissing: fail)")
		if strings.Contains(r.err, secret[:2]) || strings.ContainsAny(r.err, "\x01\x02") || strings.Contains(r.err, strings.Repeat("y", 50)) {
			t.Errorf("%d: %s", before, r.err)
		}
	}
}

func TestHostIsNormalised(t *testing.T) {
	c := config{Mode: modeDelete, Host: "Redis.Example.COM:06379", Key: "k"}
	must(t, c.check())
	if c.Host != "redis.example.com:6379" {
		t.Errorf("host %q", c.Host)
	}
	for _, h := range []string{"redis.\u212aube:1", "h\u00e9:1", "h\x00:1", "h:\u0661"} {
		if _, ok := hostAddr(h); ok {
			t.Errorf("%q is taken for a host", h)
		}
	}
	if got := slices.Sorted(func(yield func(string) bool) {
		for _, h := range []string{"[::1]:6379", "10.0.0.1:6379"} {
			if a, ok := hostAddr(h); ok && !yield(a) {
				return
			}
		}
	}); len(got) != 2 {
		t.Errorf("addresses %q", got)
	}
}
