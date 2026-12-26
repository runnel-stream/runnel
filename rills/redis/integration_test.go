//go:build redis_integration

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// TestRealRedis runs the rill on a real Redis or Valkey, 6.2 or later:
//
//	cd rills/redis && REDIS_TEST_HOST=127.0.0.1:6379 \
//	  go test -tags redis_integration -run TestRealRedis -count=1 -v .
//
// REDIS_TEST_HOST is host:port, without TLS. REDIS_TEST_PASSWORD_FILE,
// optional, is a file with the password of the default user. It makes keys
// named runnel-redistest-… in database 0, and deletes them at the end.
func TestRealRedis(t *testing.T) {
	host := os.Getenv("REDIS_TEST_HOST")
	if host == "" {
		t.Skip("REDIS_TEST_HOST is not set")
	}
	dir, with, password := "", "", ""
	if file := os.Getenv("REDIS_TEST_PASSWORD_FILE"); file != "" {
		b, err := os.ReadFile(file)
		if err != nil {
			t.Fatal("REDIS_TEST_PASSWORD_FILE cannot be read")
		}
		password = strings.TrimRight(string(b), "\r\n")
		dir = creds(t, map[string]string{"password": password, "hosts": host, "allowPlaintext": "true"})
		with = `,"credential":"box","allowPlaintextAuth":true`
	}
	client := redis.NewClient(&redis.Options{Addr: host, Password: password})
	t.Cleanup(func() { client.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	must(t, client.Ping(ctx).Err())

	name := fmt.Sprintf("runnel-redistest-%d", time.Now().UnixNano())
	keys := func() []string {
		var all []string
		it := client.Scan(ctx, 0, name+"*", 1000).Iterator()
		for it.Next(ctx) {
			all = append(all, it.Val())
		}
		must(t, it.Err())
		return all
	}
	t.Cleanup(func() {
		if all := keys(); len(all) > 0 {
			if err := client.Unlink(ctx, all...).Err(); err != nil {
				t.Errorf("the keys %s… were NOT deleted: %v", name, err)
			}
		}
	})
	config := func(mode, more string) string {
		return fmt.Sprintf(`{"mode":%q,"host":%q%s%s}`, mode, host, with, more)
	}
	rill := func(mode, more, in string) []string {
		t.Helper()
		r := doWith(t, config(mode, more), dir, in)
		t.Logf("%s: exit %d, stderr %s", mode, r.code, r.err)
		if r.code != 0 {
			t.Fatal("the rill failed")
		}
		if r.out == "" {
			return nil
		}
		return strings.Split(strings.TrimSuffix(r.out, "\n"), "\n")
	}

	const n = 5000
	var rows []string
	for i := range n {
		rows = append(rows, fmt.Sprintf(`{"id":%d,"text":"é <b>"}`, i))
	}
	in := strings.Join(rows, "\n") + "\n"
	same := func(what string, got []string) {
		t.Helper()
		if strings.Join(got, "\n")+"\n" != in {
			t.Errorf("%s: %d rows, not the %d rows in their order", what, len(got), n)
		}
	}
	key := fmt.Sprintf(`,"key":"%s:k:{{id}}"`, name)
	same("set", rill(modeSet, key+`,"ttlSeconds":600`, in))

	seen := map[string]bool{}
	for _, l := range rill(modeScan, fmt.Sprintf(`,"match":"%s:k:*","type":"string","valueFormat":"json"`, name), "go\n") {
		var row struct {
			Key, Type string
			TTLMs     *int64
			Value     struct {
				ID   int
				Text string
			}
		}
		must(t, json.Unmarshal([]byte(l), &row))
		if row.Key != fmt.Sprintf("%s:k:%d", name, row.Value.ID) || row.Type != "string" || row.TTLMs == nil || *row.TTLMs <= 0 || *row.TTLMs > 600_000 || row.Value.Text != "é <b>" {
			t.Fatalf("row %s", l)
		}
		seen[row.Key] = true
	}
	if len(seen) != n {
		t.Errorf("scan: %d keys, want %d", len(seen), n)
	}

	got := rill(modeGet, key+`,"valueFormat":"json","into":"found"`, in+`{"id":"none"}`+"\n")
	if len(got) != n+1 || got[n] != `{"id":"none","found":null}` {
		t.Fatalf("get: %d rows", len(got))
	}
	for i, l := range got[:n] {
		if want := strings.TrimSuffix(rows[i], "}") + `,"found":` + rows[i] + "}"; l != want {
			t.Fatalf("get: %s, want %s", l, want)
		}
	}

	t.Run("types", func(t *testing.T) {
		rill(modeSet, fmt.Sprintf(`,"key":"%s:t:hash","hashFields":true,"ttlSeconds":600`, name), `{"a":"x","b":[1]}`)
		must(t, client.SAdd(ctx, name+":t:set", "m").Err())
		must(t, client.ZAdd(ctx, name+":t:zset", redis.Z{Score: 1.5, Member: "m"}).Err())
		must(t, client.RPush(ctx, name+":t:list", "1", "2").Err())
		for kind, want := range map[string]string{"hash": `{"a":"x","b":"[1]"}`, "set": `["m"]`, "zset": `[{"member":"m","score":1.5}]`, "list": `["1","2"]`} {
			out := rill(modeGet, fmt.Sprintf(`,"key":"%s:t:{{k}}"`, name), fmt.Sprintf(`{"k":%q}`, kind))
			if want := fmt.Sprintf(`{"k":%q,"value":%s}`, kind, want); len(out) != 1 || out[0] != want {
				t.Errorf("%s, want %s", out, want)
			}
		}
		must(t, client.Set(ctx, name+":t:big", strings.Repeat("x", 3<<20), 0).Err())
		doWith(t, config(modeScan, fmt.Sprintf(`,"match":"%s:t:big"`, name)), dir, "").fails(t, "is larger than 1048576 bytes")
	})

	queue := fmt.Sprintf(`,"key":"%s:q"`, name)
	same("push", rill(modePush, queue, in))
	pops := append(rill(modePop, queue+`,"maxItems":1234,"valueFormat":"json"`, ""), rill(modePop, queue+`,"maxItems":1000000,"valueFormat":"json"`, "")...)
	for i, l := range pops {
		pops[i] = strings.TrimSuffix(strings.TrimPrefix(l, fmt.Sprintf(`{"key":"%s:q","value":`, name)), "}")
	}
	same("pop", pops)
	if out := rill(modePop, queue+`,"maxItems":10`, ""); out != nil {
		t.Errorf("pop of an empty list: %d rows", len(out))
	}

	sub := client.Subscribe(ctx, name+":c")
	defer sub.Close()
	_, err := sub.Receive(ctx) // it is subscribed
	must(t, err)
	messages := sub.Channel(redis.WithChannelSize(n))
	same("publish", rill(modePublish, fmt.Sprintf(`,"channel":"%s:c"`, name), in))
	for i := range n {
		select {
		case m := <-messages:
			if m.Payload != rows[i] {
				t.Fatalf("message %d: %s", i, m.Payload)
			}
		case <-ctx.Done():
			t.Fatalf("only %d messages came", i)
		}
	}

	same("delete", rill(modeDelete, key, in))
	for _, k := range keys() {
		if strings.HasPrefix(k, name+":k:") {
			t.Fatalf("the key %s is still there", k)
		}
	}
}
