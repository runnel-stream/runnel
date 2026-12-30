//go:build pubsubrill_integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"runnel.stream/runnel/rills/internal/rilltest"
)

// TestEmulator runs the rill on the Pub/Sub emulator:
//
//	RUNNEL_PUBSUB_TEST_EMULATOR=127.0.0.1:8085 \
//	  go test -tags pubsubrill_integration -run TestEmulator -count=1 -v ./rills/pubsub/
//
// RUNNEL_PUBSUB_TEST_EMULATOR is the emulator's host:port, without TLS and
// login. RUNNEL_PUBSUB_TEST_PROJECT, optional, is the project's ID, default
// runnel-test. The program reads neither: only this file does. The test makes
// topics and subscriptions named runnel-pubsubtest-… and deletes them at the
// end.
func TestEmulator(t *testing.T) {
	addr, project := os.Getenv("RUNNEL_PUBSUB_TEST_EMULATOR"), os.Getenv("RUNNEL_PUBSUB_TEST_PROJECT")
	if addr == "" {
		t.Skip("RUNNEL_PUBSUB_TEST_EMULATOR is not set")
	}
	if project == "" {
		project = "runnel-test"
	}
	base := "http://" + addr
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	ask := func(ctx context.Context, method, path string, in any) {
		t.Helper()
		b, err := json.Marshal(in)
		must(t, err)
		req, err := http.NewRequestWithContext(ctx, method, base+"/v1/projects/"+project+path, bytes.NewReader(b))
		must(t, err)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		must(t, err)
		defer resp.Body.Close()
		if b, _ := io.ReadAll(resp.Body); resp.StatusCode != http.StatusOK {
			t.Fatalf("%s %s: HTTP %d %s", method, path, resp.StatusCode, b)
		}
	}
	// place makes a topic and a subscription, both of the name it gives.
	place := func(t *testing.T, ordered bool) string {
		name := fmt.Sprintf("runnel-pubsubtest-%d", time.Now().UnixNano())
		ask(ctx, http.MethodPut, "/topics/"+name, map[string]any{})
		ask(ctx, http.MethodPut, "/subscriptions/"+name, map[string]any{
			"topic": "projects/" + project + "/topics/" + name, "ackDeadlineSeconds": 10, "enableMessageOrdering": ordered})
		t.Cleanup(func() {
			ask(context.Background(), http.MethodDelete, "/subscriptions/"+name, map[string]any{})
			ask(context.Background(), http.MethodDelete, "/topics/"+name, map[string]any{})
		})
		return name
	}
	rill := func(t *testing.T, l limits, cfg, in string) result {
		t.Helper()
		r := do(ctx, options{configPath: rilltest.Config(t, "{"+cfg+"}"), limits: l, endpoint: base, tokens: fixed("")}, strings.NewReader(in))
		t.Logf("exit %d, stderr %s", r.code, r.err)
		return r
	}
	pull := func(name, more string) string {
		return fmt.Sprintf(`"mode":"pull","project":%q,"subscription":%q%s`, project, name, more)
	}
	publish := func(name, more string) string {
		return fmt.Sprintf(`"mode":"publish","project":%q,"topic":%q%s`, project, name, more)
	}
	parse := func(t *testing.T, out string) (rows []row) {
		t.Helper()
		for s := range strings.Lines(out) {
			var m row
			must(t, json.Unmarshal([]byte(s), &m))
			rows = append(rows, m)
		}
		return rows
	}

	t.Run("all", func(t *testing.T) {
		name := place(t, false)
		const n = 2500
		var in strings.Builder
		for i := range n {
			fmt.Fprintf(&in, `{"id":%d,"text":"é <b>"}`+"\n", i)
		}
		rill(t, defaultLimits, publish(name, `,"attributes":{"id":"id"}`), in.String()).works(t)
		first := rill(t, defaultLimits, pull(name, `,"format":"json","maxMessages":1000`), "")
		first.works(t)
		rows := parse(t, first.out)
		if len(rows) != 1000 {
			t.Errorf("maxMessages 1000: %d rows", len(rows))
		}
		rest := rill(t, defaultLimits, pull(name, `,"format":"json"`), "")
		rest.works(t)
		rows = append(rows, parse(t, rest.out)...)
		seen := map[string]bool{}
		for _, m := range rows {
			d, _ := m.Data.(map[string]any)
			if fmt.Sprint(d["id"]) != m.Attributes["id"] || d["text"] != "é <b>" || m.MessageID == "" || m.PublishTime == "" {
				t.Fatalf("row %+v", m)
			}
			seen[m.Attributes["id"]] = true
		}
		if len(seen) != n {
			t.Errorf("%d rows, %d different, want %d", len(rows), len(seen), n)
		}
		// Past the subscription's own deadline: none comes again.
		time.Sleep(12 * time.Second)
		if r := rill(t, defaultLimits, pull(name, ""), ""); r.code != 0 || r.out != "" {
			t.Errorf("after all were acknowledged: exit %d, %d rows", r.code, len(parse(t, r.out)))
		}
	})
	t.Run("given back", func(t *testing.T) {
		name := place(t, false)
		rill(t, defaultLimits, publish(name, ""), "s3cret\n").works(t)
		rill(t, defaultLimits, pull(name, `,"format":"json"`), "").fails(t, "is not valid JSON", "gave 1 messages back")
		r := rill(t, defaultLimits, pull(name, ""), "")
		if ms := parse(t, r.out); len(ms) != 1 || ms[0].Data != "s3cret" {
			t.Errorf("after it was given back: %s", r.out)
		}
	})
	t.Run("kept", func(t *testing.T) {
		// 25 s of pulling, with a deadline of the subscription of 10 s.
		name := place(t, false)
		rill(t, defaultLimits, publish(name, ""), "a\nb\n").works(t)
		r := rill(t, defaultLimits, pull(name, `,"emptyPulls":5`), "")
		r.works(t)
		if n := len(parse(t, r.out)); n != 2 {
			t.Errorf("%d rows, want 2", n)
		}
	})
	t.Run("bytes and order", func(t *testing.T) {
		name := place(t, true)
		rill(t, defaultLimits, publish(name, `,"dataField":"b","dataFormat":"base64","orderingKeyField":"k"`),
			`{"b":"/wA=","k":"x"}`+"\n"+`{"b":"/wE=","k":"x"}`+"\n"+`{"b":"/wI=","k":"x"}`+"\n").works(t)
		var got []string
		for range 3 { // a pull may give the first of a key only
			r := rill(t, defaultLimits, pull(name, `,"format":"base64","emptyPulls":1`), "")
			r.works(t)
			for _, m := range parse(t, r.out) {
				if m.OrderingKey == nil || *m.OrderingKey != "x" {
					t.Errorf("row %+v", m)
				}
				got = append(got, fmt.Sprint(m.Data))
			}
		}
		if s := strings.Join(got, " "); s != "/wA= /wE= /wI=" {
			t.Errorf("got %s", s)
		}
	})
	t.Run("large", func(t *testing.T) {
		name := place(t, false)
		rill(t, defaultLimits, publish(name, ""), strings.Repeat("x", 9_000_000)+"\n").works(t)
		r := rill(t, defaultLimits, pull(name, `,"emptyPulls":1`), "")
		if ms := parse(t, r.out); len(ms) != 1 || len(fmt.Sprint(ms[0].Data)) != 9_000_000 {
			t.Errorf("%d rows", len(ms))
		}
	})
	t.Run("missing", func(t *testing.T) {
		rill(t, defaultLimits, pull("runnel-pubsubtest-none", ""), "").fails(t, "HTTP 404 NOT_FOUND")
		rill(t, defaultLimits, publish("runnel-pubsubtest-none", ""), "a\n").fails(t, "publishing line 1: HTTP 404 NOT_FOUND")
	})
}
